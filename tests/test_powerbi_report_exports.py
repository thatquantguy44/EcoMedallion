"""Report contracts and all-required filesystem delivery."""

import json
from pathlib import Path
import re

import pytest

from fred_pipeline import powerbi_reports as reports


def test_report_registry_matches_all_guides():
    guides = sorted(Path("docs/powerbi/reports").glob("*.md"))
    assert set(reports.REPORTS) == {p.stem for p in guides}
    for guide in guides:
        tables = []
        for line in guide.read_text().splitlines():
            cells = line.split("|")
            if len(cells) < 5:
                continue
            names = re.findall(r"`([^`]+)`", cells[1])
            if not names or names[0].removesuffix(".parquet") not in reports.EXPORTS:
                continue
            name = names[0].removesuffix(".parquet")
            schema, table, fields = reports.EXPORTS[name]
            assert f"{schema}.{table}" in cells[2]
            assert re.findall(r"`([^`]+)`", cells[3]) == [
                field.split(":")[0] for field in fields.split()
            ]
            tables.append(name)
        assert tuple(tables) == reports.REPORTS[guide.stem]
        slug = guide.stem[3:].replace("-", "_")
        assert Path(f"scripts/powerbi_exports/export_{slug}.py").exists()


def config_file(tmp_path, monkeypatch):
    monkeypatch.setenv("POWERBI_TEST_A", str(tmp_path / "a"))
    monkeypatch.setenv("POWERBI_TEST_B", str(tmp_path / "b"))
    path = tmp_path / "exports.yml"
    path.write_text("""version: 1
destinations:
  primary: {path_env: POWERBI_TEST_A}
  mirror: {path_env: POWERBI_TEST_B}
defaults:
  destination_ids: [primary, mirror]
  batch_size: 3
  dsn_env: TEST_DSN
reports:
  01-daily-desk-brief:
    destination_ids: [mirror]
""")
    return path


def test_configuration_overrides_and_validation(tmp_path, monkeypatch):
    path = config_file(tmp_path, monkeypatch)
    settings = reports.load_settings("01-daily-desk-brief", path)
    assert settings.output_dirs == (tmp_path / "b",)
    assert settings.batch_size == 3
    selected = reports.load_settings(
        "02-funding-liquidity", path, destination_ids=["primary"]
    )
    assert selected.output_dirs == (tmp_path / "a",)
    with pytest.raises(ValueError, match="destination"):
        reports.load_settings("01-daily-desk-brief", path, destination_ids=["unknown"])
    with pytest.raises(ValueError):
        reports.load_settings("unknown", path)
    monkeypatch.delenv("POWERBI_TEST_B")
    with pytest.raises(ValueError, match="POWERBI_TEST_B"):
        reports.load_settings("01-daily-desk-brief", path)


@pytest.mark.parametrize(
    "dirs", [[], ["relative"], ["/same", "/same"], ["/same", "/same/nested"]]
)
def test_invalid_roots_fail(dirs):
    with pytest.raises(ValueError):
        reports.validate_roots([Path(p) for p in dirs])


def snapshot_factory(calls):
    def extract(output, report_id, batch_size, dsn_env, **kwargs):
        calls.append(report_id)
        if "validation_policy" in kwargs:
            (output / "readiness.json").write_text(
                json.dumps(
                    {
                        "report_id": report_id,
                        "ready": True,
                        "status": "pass",
                        "tables": {},
                    }
                )
            )
        (output / "test.parquet").write_bytes(b"snapshot bytes")
        return {"test": {"file": "test.parquet", "rows": 1, "columns": ["value"]}}

    return extract


@pytest.mark.parametrize("count", [1, 2, 5])
def test_extract_once_and_publish_identical_snapshots(tmp_path, monkeypatch, count):
    calls = []
    monkeypatch.setattr(reports, "extract_snapshot", snapshot_factory(calls))
    roots = [tmp_path / str(i) for i in range(count)]
    result = reports.run_report("01-daily-desk-brief", roots)
    assert calls == ["01-daily-desk-brief"]
    payloads = []
    for root in roots:
        scoped = root / "01-daily-desk-brief"
        pointer = json.loads((scoped / "latest.json").read_text())
        version = scoped / pointer["directory"]
        assert pointer["run_id"] == result["run_id"]
        payloads.append((version / "manifest.json").read_bytes())
        assert (version / "test.parquet").read_bytes() == b"snapshot bytes"
        assert not (scoped / ".export.lock").exists()
    assert len(set(payloads)) == 1


def test_copy_failure_preserves_all_pointers(tmp_path, monkeypatch):
    roots = [tmp_path / "a", tmp_path / "b"]
    monkeypatch.setattr(reports, "extract_snapshot", snapshot_factory([]))
    reports.run_report("01-daily-desk-brief", roots)
    pointers = [(r / "01-daily-desk-brief/latest.json").read_bytes() for r in roots]
    real_copy = reports.shutil.copytree

    def broken_copy(src, dst, **kwargs):
        if str(dst).startswith(str(roots[1])):
            raise OSError("unavailable mirror")
        return real_copy(src, dst, **kwargs)

    monkeypatch.setattr(reports.shutil, "copytree", broken_copy)
    with pytest.raises(reports.PublicationError) as failure:
        reports.run_report("01-daily-desk-brief", roots)
    assert not any(v == "published" for v in failure.value.states.values())
    for root, expected in zip(roots, pointers):
        assert (root / "01-daily-desk-brief/latest.json").read_bytes() == expected
        assert not list((root / "01-daily-desk-brief").glob(".*.partial"))


def test_pointer_failure_reports_partial_publication(tmp_path, monkeypatch):
    roots = [tmp_path / "a", tmp_path / "b"]
    monkeypatch.setattr(reports, "extract_snapshot", snapshot_factory([]))
    original = reports.os.replace

    def broken_replace(src, dst):
        if Path(dst) == roots[1] / "01-daily-desk-brief/latest.json":
            raise OSError("pointer unavailable")
        return original(src, dst)

    monkeypatch.setattr(reports.os, "replace", broken_replace)
    with pytest.raises(reports.PublicationError) as failure:
        reports.run_report("01-daily-desk-brief", roots)
    assert sorted(failure.value.states.values()) == ["published", "version_ready"]
    assert (roots[0] / "01-daily-desk-brief/latest.json").exists()
    assert not (roots[1] / "01-daily-desk-brief/latest.json").exists()


def test_contention_does_not_remove_another_process_lock(tmp_path, monkeypatch):
    scoped = tmp_path / "01-daily-desk-brief"
    scoped.mkdir()
    lock = scoped / ".export.lock"
    lock.write_text("other owner")
    monkeypatch.setattr(
        reports, "extract_snapshot", lambda *args: pytest.fail("must not extract")
    )
    with pytest.raises(reports.PublicationError):
        reports.run_report("01-daily-desk-brief", [tmp_path])
    assert lock.read_text() == "other owner"


def test_all_dagster_report_jobs_bind_and_publish(tmp_path, monkeypatch):
    pytest.importorskip("dagster")
    from fred_pipeline.job_runtime import JobRuntime
    from fred_pipeline.orchestration.definitions import JOBS

    path = config_file(tmp_path, monkeypatch)
    monkeypatch.setenv("FRED_POWERBI_EXPORT_CONFIG", str(path))
    from fred_pipeline import powerbi_delivery

    calls = []

    def checked(report_id, **kwargs):
        calls.append(report_id)
        return {
            "report_id": report_id,
            "status": "published",
            "ready": True,
            "run_id": "test-export",
            "suite_id": kwargs["suite_id"],
            "destinations": {"0": "published"},
        }

    monkeypatch.setattr(powerbi_delivery, "checked_export", checked)
    for report_id in reports.REPORTS:
        result = JOBS[reports.job_name(report_id)].execute_in_process(
            resources={"runtime": JobRuntime()}
        )
        assert result.success
        events = result.get_asset_materialization_events()
        assert len(events) == 1
        assert events[0].asset_key.path == ["powerbi", report_id]
    assert calls == list(reports.REPORTS)


def test_dagster_failure_does_not_materialize_or_expose_credentials(
    tmp_path, monkeypatch
):
    pytest.importorskip("dagster")
    from fred_pipeline.job_runtime import JobRuntime
    from fred_pipeline.orchestration.definitions import JOBS

    path = config_file(tmp_path, monkeypatch)
    monkeypatch.setenv("FRED_POWERBI_EXPORT_CONFIG", str(path))

    from fred_pipeline import powerbi_delivery

    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path / "validation"))

    def failed_extract(*args, **kwargs):
        raise RuntimeError("postgresql://secret-password@example/db")

    monkeypatch.setattr(powerbi_delivery, "run_report", failed_extract)
    result = JOBS[reports.job_name("01-daily-desk-brief")].execute_in_process(
        resources={"runtime": JobRuntime()},
        raise_on_error=False,
    )
    assert not result.success
    assert not result.get_asset_materialization_events()
    assert "secret-password" not in str(result.all_events)


class EmptySource:
    def __init__(self):
        self.statements = []
        self.queries = {}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, statement):
        self.statements.append(statement)

    def cursor(self, name):
        source = self

        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def execute(self, query):
                source.queries[name] = query.as_string()

            def fetchmany(self, size):
                return []

        return Cursor()


@pytest.mark.parametrize("report_id", reports.REPORTS)
def test_actual_parquet_delivery_for_every_report(tmp_path, monkeypatch, report_id):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    psycopg = pytest.importorskip("psycopg")
    connections = []

    def connect(dsn):
        assert dsn == "protected-test-value"
        source = EmptySource()
        connections.append(source)
        return source

    monkeypatch.setattr(psycopg, "connect", connect)
    monkeypatch.setenv("TEST_DSN", "protected-test-value")
    result = reports.run_report(
        report_id, [tmp_path / "primary", tmp_path / "mirror"], 2, "TEST_DSN"
    )
    assert len(connections) == 1
    assert connections[0].statements == [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    ]
    assert set(result["tables"]) == set(reports.REPORTS[report_id])
    for root in [tmp_path / "primary", tmp_path / "mirror"]:
        version = root / report_id / result["run_id"]
        for name in reports.REPORTS[report_id]:
            table = pq.read_table(version / f"{name}.parquet")
            assert table.num_rows == 0
            fields = reports.EXPORTS[name][2].split()
            assert table.column_names == [field.split(":")[0] for field in fields]
            types = {
                "date": pa.date32(),
                "bool": pa.bool_(),
                "int": pa.int64(),
                "float": pa.float64(),
                "str": pa.string(),
            }
            for field in fields:
                column, kind = field.split(":")
                assert table.schema.field(column).type == types[kind]
    if "DimFedwire" in reports.REPORTS[report_id]:
        assert (
            "WHERE calendar_name = 'FEDWIRE'"
            in connections[0].queries["powerbi_dimfedwire"]
        )


def test_failed_source_retains_previous_snapshot_and_cleans_locks(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(reports, "extract_snapshot", snapshot_factory([]))
    first = reports.run_report("01-daily-desk-brief", [tmp_path])

    def bad_source(*args):
        raise RuntimeError("secret source failure")

    monkeypatch.setattr(reports, "extract_snapshot", bad_source)
    with pytest.raises(reports.PublicationError) as failure:
        reports.run_report("01-daily-desk-brief", [tmp_path])
    assert "secret" not in str(failure.value)
    scoped = tmp_path / "01-daily-desk-brief"
    assert json.loads((scoped / "latest.json").read_text())["run_id"] == first["run_id"]
    assert not (scoped / ".export.lock").exists()


def test_corrupt_copy_does_not_publish(tmp_path, monkeypatch):
    monkeypatch.setattr(reports, "extract_snapshot", snapshot_factory([]))
    copy = reports.shutil.copytree

    def corrupt(src, dst):
        copy(src, dst)
        (dst / "test.parquet").write_bytes(b"corrupted")

    monkeypatch.setattr(reports.shutil, "copytree", corrupt)
    with pytest.raises(reports.PublicationError):
        reports.run_report("01-daily-desk-brief", [tmp_path])
    assert not (tmp_path / "01-daily-desk-brief/latest.json").exists()


@pytest.mark.parametrize(
    "config",
    [
        {"report_id": "02-funding-liquidity"},
        {"output_dirs": ["/tmp"]},
        {"batch_size": 0},
        {"dsn": "password"},
        {"destination_ids": ["primary", "primary"]},
    ],
)
def test_export_jobs_reject_unsafe_launch_fields(config):
    dagster = pytest.importorskip("dagster")
    from fred_pipeline.orchestration.definitions import JOBS

    with pytest.raises(
        (
            dagster.DagsterInvalidConfigError,
            dagster.DagsterConfigMappingFunctionError,
            ValueError,
        )
    ):
        JOBS[reports.job_name("01-daily-desk-brief")].execute_in_process(
            run_config=config
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"version": 2},
        {"unexpected": True},
        {"defaults": {"destination_ids": []}},
        {"defaults": {"batch_size": 0}},
        {"defaults": {"dsn_env": True}},
        {"reports": {"missing-report": {}}},
        {"destinations": {"bad name": {"path_env": "POWERBI_TEST_A"}}},
    ],
)
def test_invalid_configuration_is_rejected(tmp_path, monkeypatch, changes):
    import yaml

    path = config_file(tmp_path, monkeypatch)
    data = yaml.safe_load(path.read_text())
    data.update(changes)
    path.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError):
        reports.load_settings("01-daily-desk-brief", path)


def test_cli_explicit_roots_replace_configured_destinations(tmp_path, monkeypatch):
    monkeypatch.setenv("FRED_POWERBI_VALIDATION_DIR", str(tmp_path / "validation"))
    path = config_file(tmp_path, monkeypatch)
    monkeypatch.delenv("POWERBI_TEST_A")
    monkeypatch.delenv("POWERBI_TEST_B")
    calls = []
    monkeypatch.setattr(reports, "extract_snapshot", snapshot_factory(calls))
    monkeypatch.setattr(
        "sys.argv",
        [
            "export",
            "--config",
            str(path),
            "--output-dir",
            str(tmp_path / "explicit"),
            "--output-dir",
            str(tmp_path / "second"),
        ],
    )
    assert reports.main("01-daily-desk-brief") == 0
    assert calls == ["01-daily-desk-brief"]
    assert (tmp_path / "explicit/01-daily-desk-brief/latest.json").exists()
    assert (tmp_path / "second/01-daily-desk-brief/latest.json").exists()
    assert not (tmp_path / "a").exists()
