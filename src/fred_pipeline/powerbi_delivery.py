"""Checked report publication and inspectable HTML/JSON delivery evidence."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timezone
import html
import json
import os
from pathlib import Path
import re
import time
import uuid

from fred_pipeline.powerbi_readiness import (
    audit_reports,
    load_policy,
    report_result,
    table_error,
)
from fred_pipeline.powerbi_reports import (
    REPORTS,
    load_settings,
    run_report,
)


class ReadinessFailure(ValueError):
    def __init__(self, report: dict):
        self.report = report
        super().__init__("Report readiness failed; inspect validation summary")


def safe_id(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", value
    ):
        raise ValueError("Invalid validation/source run ID")
    return value


def new_suite_id() -> str:
    return (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex
    )


def summary_root(suite_id: str) -> Path:
    return Path(
        os.environ.get("FRED_POWERBI_VALIDATION_DIR", "data/powerbi_validation")
    ).resolve() / safe_id(suite_id)


def atomic_json(path: Path, value: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name("." + path.name + "-" + uuid.uuid4().hex)
    try:
        temp.write_text(json.dumps(value, indent=2, default=str) + "\n")
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


@contextmanager
def summary_lock(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    lock = root / ".summary.lock"
    deadline = time.monotonic() + 10
    while True:
        try:
            with lock.open("x") as handle:
                handle.write(str(os.getpid()))
            break
        except FileExistsError:
            if time.monotonic() >= deadline:
                raise TimeoutError("Validation summary is locked")
            time.sleep(0.025)
    try:
        yield
    finally:
        lock.unlink(missing_ok=True)


def render_html(data: dict) -> str:
    def esc(value):
        return html.escape(str(value), quote=True)

    rows = []
    details = []
    for name, result in data["reports"].items():
        export = data["exports"][name]
        active = export.get("validation") or result
        rows.append(
            f"<tr><td>{esc(name)}</td><td>{esc(active['status'])}</td><td>{esc(export['status'])}</td><td>{esc(export.get('run_id', '—'))}</td></tr>"
        )
        table_rows = []
        for alias, table in active.get("tables", {}).items():
            stats = table.get("stats") or {}
            issues = "; ".join(
                c["check"] + ": " + c.get("detail", "")
                for c in table.get("checks", [])
                if c["status"] != "pass"
            )
            values = [
                alias,
                table["status"],
                stats.get("rows", "unknown"),
                stats.get("duplicate_groups", "unknown"),
                stats.get("null_key_rows", "unknown"),
                stats.get("min_date", "—"),
                stats.get("max_date", "—"),
                stats.get("stale_groups", "unknown"),
                issues,
            ]
            table_rows.append(
                "<tr>" + "".join("<td>" + esc(v) + "</td>" for v in values) + "</tr>"
            )
        evidence = json.dumps(
            {"preflight": result, "export": export}, indent=2, default=str
        )
        details.append(
            f'<section><h2>{esc(name)}</h2><div class="scroll"><table><thead><tr><th>Table</th><th>Status</th><th>Rows</th><th>Duplicate groups</th><th>Null keys</th><th>First date</th><th>Latest date</th><th>Stale groups</th><th>Findings</th></tr></thead><tbody>{"".join(table_rows)}</tbody></table></div><details><summary>Full evidence and bounded key/freshness samples</summary><pre>{esc(evidence)}</pre></details></section>'
        )
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Report delivery validation</title><style>
body{{font:15px/1.5 system-ui,sans-serif;margin:30px auto;padding:0 20px;max-width:1500px;background:#f5f7fb;color:#182b43}}h1{{margin-bottom:4px}}section{{margin:24px 0;background:white;padding:18px;border-radius:8px}}table{{border-collapse:collapse;width:100%;background:white}}th,td{{text-align:left;border-bottom:1px solid #d7deea;padding:8px;vertical-align:top}}th{{background:#e7edf6}}pre{{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}}.scroll{{overflow:auto}}.status{{font-size:24px;font-weight:bold}}summary{{cursor:pointer;margin-top:12px}}code{{overflow-wrap:anywhere}}
</style><h1>Report delivery validation</h1><p class="status">{esc(data["status"])}</p><p>Readiness: {esc(data["ready"])}. Diagnostic: {esc(data.get("diagnostic", False))}. Generated: {esc(data["updated_at_utc"])}</p><p>Validation run: <code>{esc(data["suite_id"])}</code><br>Triggering Gold run: <code>{esc(data.get("source_gold_run_id") or "manual audit")}</code></p><p>Unknown, pending and failed checks never count as passing. Diagnostic snapshots do not advance accepted latest pointers. See <a href="summary.json">summary.json</a> for complete machine-readable evidence.</p><table><thead><tr><th>Report</th><th>Data readiness</th><th>Export outcome</th><th>Artifact run</th></tr></thead><tbody>{"".join(rows)}</tbody></table>{"".join(details)}</html>"""


def refresh_summary(root: Path) -> dict:
    with summary_lock(root):
        data = json.loads((root / "audit.json").read_text())
        exports = {}
        for report_id in data["reports"]:
            path = root / "exports" / f"{report_id}.json"
            exports[report_id] = (
                json.loads(path.read_text()) if path.exists() else {"status": "pending"}
            )
        states = {v["status"] for v in exports.values()}
        ready = all(
            (exports[name].get("validation") or value)["ready"]
            for name, value in data["reports"].items()
        )
        if data.get("diagnostic"):
            status = (
                "diagnostic_failed"
                if "failed" in states
                else ("diagnostic_in_progress" if "pending" in states else "diagnostic")
            )
        elif "failed" in states:
            status = "failed"
        elif not ready or "blocked" in states:
            status = "blocked"
        elif states == {"published"}:
            status = "passed"
        elif states == {"pending"}:
            status = "ready"
        else:
            status = "in_progress"
        data.update(
            ready=ready,
            exports=exports,
            status=status,
            updated_at_utc=datetime.now(timezone.utc).isoformat(),
        )
        atomic_json(root / "summary.json", data)
        target = root / "index.html"
        temp = root / (".index-" + uuid.uuid4().hex + ".html")
        try:
            temp.write_text(render_html(data), encoding="utf-8")
            os.replace(temp, target)
        finally:
            temp.unlink(missing_ok=True)
        return data


def write_audit(
    results: dict,
    suite_id: str,
    source_gold_run_id: str | None,
    *,
    diagnostic=False,
    policy=None,
) -> Path:
    if not results or set(results) - REPORTS.keys():
        raise ValueError("Invalid report selection")
    if source_gold_run_id:
        safe_id(source_gold_run_id)
    root = summary_root(suite_id)
    atomic_json(
        root / "audit.json",
        {
            "suite_id": suite_id,
            "source_gold_run_id": source_gold_run_id,
            "diagnostic": diagnostic,
            "policy": policy,
            "reports": results,
        },
    )
    refresh_summary(root)
    return root


def update_export(suite_id: str, report_id: str, outcome: dict) -> dict:
    if report_id not in REPORTS:
        raise ValueError("Unknown report")
    root = summary_root(suite_id)
    atomic_json(root / "exports" / f"{report_id}.json", outcome)
    return refresh_summary(root)


def checked_export(
    report_id: str,
    *,
    suite_id: str | None = None,
    source_gold_run_id: str | None = None,
    expected_fingerprint: str | None = None,
    diagnostic=False,
    settings=None,
    as_of: date | None = None,
    record=True,
) -> dict:
    suite_id = safe_id(suite_id) if suite_id else new_suite_id()
    if source_gold_run_id:
        safe_id(source_gold_run_id)
    validation = None
    try:
        settings = settings or load_settings(report_id)
        policy = load_policy()
        artifact = run_report(
            report_id,
            settings.output_dirs,
            settings.batch_size,
            settings.dsn_env,
            validation_policy=policy,
            diagnostic=diagnostic,
            as_of=as_of,
            expected_fingerprint=expected_fingerprint,
            source_gold_run_id=source_gold_run_id,
        )
        validation = artifact["validation"]
        result = {
            **artifact,
            "status": "diagnostic" if diagnostic else "published",
            "ready": validation["ready"],
        }
    except Exception as exc:
        validation = getattr(exc, "validation", None)
        result = {
            "report_id": report_id,
            "status": "failed",
            "ready": False,
            "run_id": getattr(exc, "run_id", None),
            "error_type": getattr(exc, "error_type", type(exc).__name__),
            "failure_phase": getattr(exc, "phase", "configuration"),
            "destinations": getattr(exc, "states", {}),
        }
    if validation is None:
        validation = report_result(
            report_id,
            {n: table_error(n, result["error_type"]) for n in REPORTS[report_id]},
            {},
            as_of or date.today(),
        )
    result["validation"] = validation
    result["source_gold_run_id"] = source_gold_run_id
    result["suite_id"] = suite_id
    if record:
        root = summary_root(suite_id)
        if not (root / "audit.json").exists():
            write_audit(
                {report_id: validation},
                suite_id,
                source_gold_run_id,
                diagnostic=diagnostic,
            )
        update_export(suite_id, report_id, result)
    return result


def run_suite(
    *,
    export_all=False,
    diagnostic=False,
    source_gold_run_id=None,
    expected_fingerprint=None,
    suite_id=None,
    as_of=None,
    progress=None,
) -> dict:
    if diagnostic and not export_all:
        raise ValueError("Diagnostic mode requires --export-all")
    suite_id = safe_id(suite_id) if suite_id else new_suite_id()
    try:
        policy = load_policy()
        audit = audit_reports(policy, as_of, expected_fingerprint)
    except Exception as exc:
        policy = None
        audit = {
            r: report_result(
                r,
                {n: table_error(n, type(exc).__name__) for n in REPORTS[r]},
                {},
                as_of or date.today(),
            )
            for r in REPORTS
        }
    root = write_audit(
        audit, suite_id, source_gold_run_id, diagnostic=diagnostic, policy=policy
    )
    ready = all(r["ready"] for r in audit.values())
    if export_all:
        for report_id in REPORTS:
            if progress:
                progress(report_id)
            if not ready and not diagnostic:
                result = {"report_id": report_id, "status": "blocked", "ready": False}
            else:
                result = checked_export(
                    report_id,
                    suite_id=suite_id,
                    source_gold_run_id=source_gold_run_id,
                    expected_fingerprint=expected_fingerprint,
                    diagnostic=diagnostic,
                    as_of=as_of,
                    record=False,
                )
            update_export(suite_id, report_id, result)
    return refresh_summary(root)


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description="Validate all ten report inputs and optionally export them"
    )
    parser.add_argument("--export-all", action="store_true")
    parser.add_argument("--diagnostic", action="store_true")
    parser.add_argument("--as-of", type=date.fromisoformat)
    args = parser.parse_args()
    import sys

    result = run_suite(
        export_all=args.export_all,
        diagnostic=args.diagnostic,
        as_of=args.as_of,
        progress=lambda report_id: print(
            f"Exporting {report_id}", file=sys.stderr, flush=True
        ),
    )
    print(
        json.dumps(
            {
                "status": result["status"],
                "ready": result["ready"],
                "suite_id": result["suite_id"],
                "summary": str(summary_root(result["suite_id"]) / "index.html"),
            },
            indent=2,
        )
    )
    return (
        2
        if args.diagnostic
        else (
            0
            if result["ready"] and result["status"] not in ("failed", "blocked")
            else 1
        )
    )
