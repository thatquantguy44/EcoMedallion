"""Checked publication, diagnostic isolation and summaries without Power BI."""

import json

import pytest

from fred_pipeline import powerbi_delivery as delivery
from fred_pipeline import powerbi_reports as reports


def test_summary_escapes_text_and_marks_missing_exports_pending(tmp_path, monkeypatch):
    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path))
    result = {
        "report_id": "01-daily-desk-brief",
        "ready": False,
        "status": "fail",
        "tables": {},
        "note": "<script>alert(1)</script>",
    }
    root = delivery.write_audit({"01-daily-desk-brief": result}, "safe-suite", None)
    html = (root / "index.html").read_text()
    assert "<script>alert(1)</script>" not in html
    assert "&lt;script&gt;" in html
    data = json.loads((root / "summary.json").read_text())
    assert data["exports"]["01-daily-desk-brief"]["status"] == "pending"
    assert data["status"] != "passed"


def test_normal_suite_failure_never_starts_exports(tmp_path, monkeypatch):
    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path))
    results = {
        r: {"report_id": r, "ready": False, "status": "fail", "tables": {}}
        for r in reports.REPORTS
    }
    monkeypatch.setattr(delivery, "audit_reports", lambda *a, **kw: results)
    monkeypatch.setattr(
        delivery, "checked_export", lambda *a, **kw: pytest.fail("must not export")
    )
    result = delivery.run_suite(export_all=True)
    assert not result["ready"]
    assert all(v["status"] == "blocked" for v in result["exports"].values())


def test_diagnostic_suite_attempts_every_report_and_records_failure(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path))
    audit = {
        r: {"report_id": r, "ready": False, "status": "fail", "tables": {}}
        for r in reports.REPORTS
    }
    monkeypatch.setattr(delivery, "audit_reports", lambda *a, **kw: audit)
    calls = []

    def export(report_id, **kwargs):
        calls.append((report_id, kwargs["diagnostic"]))
        return {
            "report_id": report_id,
            "status": "diagnostic",
            "run_id": "artifact",
            "ready": False,
        }

    monkeypatch.setattr(delivery, "checked_export", export)
    result = delivery.run_suite(export_all=True, diagnostic=True)
    assert calls == [(r, True) for r in reports.REPORTS]
    assert result["status"] == "diagnostic"
    assert all(v["status"] == "diagnostic" for v in result["exports"].values())


def test_diagnostic_low_level_export_keeps_accepted_pointer(tmp_path, monkeypatch):
    def extract(output, *args, **kwargs):
        (output / "x.parquet").write_bytes(b"test")
        (output / "readiness.json").write_text(
            json.dumps({"ready": False, "status": "fail"})
        )
        return {"x": {"file": "x.parquet", "rows": 1, "columns": ["x"]}}

    monkeypatch.setattr(reports, "extract_snapshot", extract)
    scoped = tmp_path / "01-daily-desk-brief"
    scoped.mkdir()
    (scoped / "latest.json").write_text('{"directory":"previous"}')
    result = reports.run_report(
        "01-daily-desk-brief", [tmp_path], validation_policy={}, diagnostic=True
    )
    assert json.loads((scoped / "latest.json").read_text()) == {"directory": "previous"}
    assert not list((tmp_path / "diagnostics").rglob("latest.json"))
    target = tmp_path / "diagnostics/01-daily-desk-brief" / result["run_id"]
    assert (target / "manifest.json").exists()
    assert json.loads((target / "manifest.json").read_text())["diagnostic"] is True


def test_readiness_failure_is_preserved_without_provider_message(tmp_path, monkeypatch):
    def extract(*a, **kw):
        raise delivery.ReadinessFailure(
            {"ready": False, "tables": {"x": {"error_type": "UndefinedColumn"}}}
        )

    monkeypatch.setattr(reports, "extract_snapshot", extract)
    with pytest.raises(reports.PublicationError) as error:
        reports.run_report("01-daily-desk-brief", [tmp_path], validation_policy={})
    assert error.value.validation["tables"]["x"]["error_type"] == "UndefinedColumn"
    assert error.value.phase == "readiness"
    assert not (tmp_path / "01-daily-desk-brief/latest.json").exists()


@pytest.mark.parametrize("value", ["../escape", "/absolute", "bad/id", ""])
def test_unsafe_suite_ids_are_rejected(value, tmp_path, monkeypatch):
    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path))
    with pytest.raises(ValueError):
        delivery.summary_root(value)


def test_validation_and_extraction_share_one_readonly_snapshot(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    psycopg = pytest.importorskip("psycopg")
    from fred_pipeline import powerbi_readiness as ready
    from fred_pipeline.powerbi_reports import ExportSettings

    seen = []

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, query):
            assert "READ ONLY" in query

    connection = Connection()
    monkeypatch.setattr(psycopg, "connect", lambda dsn: connection)
    monkeypatch.setenv("TEST_DSN", "protected")
    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path / "summary"))

    def validate(source, report_id, *args):
        seen.append(("validate", id(source)))
        return {"report_id": report_id, "ready": True, "status": "pass", "tables": {}}

    monkeypatch.setattr(ready, "validate_connection", validate)

    def export(source, pa, parquet, output, name, batch_size):
        seen.append(("export", id(source)))
        (output / f"{name}.parquet").write_bytes(b"data")
        return {"file": f"{name}.parquet", "rows": 1, "columns": ["x"]}

    monkeypatch.setattr(reports, "export_table", export)
    result = delivery.checked_export(
        "03-credit-conditions",
        settings=ExportSettings((tmp_path / "out",), 1, "TEST_DSN"),
    )
    assert result["status"] == "published"
    assert seen[0][0] == "validate"
    assert {v for _, v in seen} == {id(connection)}
    assert len(seen) == 1 + len(reports.REPORTS["03-credit-conditions"])


def test_changed_data_blocks_export_even_after_green_preflight(tmp_path, monkeypatch):
    from fred_pipeline.powerbi_reports import ExportSettings

    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path / "summary"))
    valid = {
        "report_id": "03-credit-conditions",
        "ready": True,
        "status": "pass",
        "tables": {},
    }
    delivery.write_audit({"03-credit-conditions": valid}, "earlier-green", None)

    def changed(*args, **kwargs):
        raise delivery.ReadinessFailure({**valid, "ready": False, "status": "fail"})

    monkeypatch.setattr(reports, "extract_snapshot", changed)
    result = delivery.checked_export(
        "03-credit-conditions",
        suite_id="earlier-green",
        settings=ExportSettings((tmp_path / "out",)),
    )
    assert result["status"] == "failed"
    assert not (tmp_path / "out/03-credit-conditions/latest.json").exists()
    summary = json.loads((tmp_path / "summary/earlier-green/summary.json").read_text())
    assert summary["status"] == "failed"
    assert not summary["ready"]


def test_parallel_result_updates_do_not_regress_the_summary(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path))
    ids = list(reports.REPORTS)[:2]
    audit = {
        r: {"report_id": r, "ready": True, "status": "pass", "tables": {}} for r in ids
    }
    delivery.write_audit(audit, "parallel", None)
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(
            pool.map(
                lambda r: delivery.update_export(
                    "parallel", r, {"status": "published", "ready": True}
                ),
                ids,
            )
        )
    result = json.loads((tmp_path / "parallel/summary.json").read_text())
    assert result["status"] == "passed"
    assert all(r["status"] == "published" for r in result["exports"].values())
