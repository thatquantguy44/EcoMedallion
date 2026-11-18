"""Single-snapshot, all-required delivery of report-specific Parquet files.

Optional database/Arrow dependencies and protected configuration are resolved
only during execution. No Dagster dependency is required by this module.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
from tempfile import TemporaryDirectory
from typing import Sequence
import uuid

import yaml

from fred_pipeline.powerbi_parquet import EXPORTS as EXPORTS, export_table

REPORTS = {
    "01-daily-desk-brief": (
        "DimDate",
        "FactFundingTape",
        "FactFundingStress",
        "FactCredit",
        "FactCurveSpread",
        "FactRegime",
        "FactBenchmark",
    ),
    "02-funding-liquidity": (
        "DimDate",
        "FactFundingTape",
        "FactFundingStress",
        "FactBenchmark",
        "DimFedwire",
    ),
    "03-credit-conditions": ("DimDate", "FactCredit", "FactCurveSpread", "FactRegime"),
    "04-equity-collateral-volatility": (
        "DimDate",
        "FactEquityReturns",
        "FactEquityVol",
        "FactVolGap",
    ),
    "05-data-reliability": (
        "AuditRun",
        "SeriesRun",
        "SeriesStaleness",
        "FactFundingStress",
        "FactFundingTape",
        "FactCredit",
        "FactBenchmark",
    ),
    "06-prime-financing-basis": (
        "FactMoneyMarket",
        "FactBenchmark",
        "FactFundingTape",
        "DimDate",
    ),
    "07-etf-collateral-lookthrough": (
        "FactETFConstituents",
        "FactEquityReturns",
        "FactEquityVol",
        "DimDate",
    ),
    "08-prime-factor-residual": ("FactEquityFactors", "FactFactorImplied", "DimDate"),
    "09-prime-market-stress": (
        "FactRecessionProb",
        "FactRegime",
        "FactFundingStress",
        "FactCredit",
        "FactVolGap",
        "DimDate",
    ),
    "10-prime-signal-research": (
        "FactSeriesCorrelation",
        "FactCrossSeriesRevised",
        "FactCrossSeriesPIT",
        "DimDate",
    ),
}


def job_name(report_id: str) -> str:
    return f"powerbi_{report_id[3:].replace('-', '_')}_export_job"


@dataclass(frozen=True)
class ExportSettings:
    output_dirs: tuple[Path, ...]
    batch_size: int = 50_000
    dsn_env: str = "FRED_POSTGRES_SERVICE_DSN"


def validate_roots(roots: Sequence[Path]) -> tuple[Path, ...]:
    if not roots or any(not Path(root).is_absolute() for root in roots):
        raise ValueError("At least one absolute output directory is required")
    resolved = tuple(Path(root).resolve() for root in roots)
    for i, root in enumerate(resolved):
        for other in resolved[:i]:
            if root == other or root in other.parents or other in root.parents:
                raise ValueError(
                    "Output directories must be distinct and non-overlapping"
                )
    return resolved


def _mapping(value, allowed, label):
    if not isinstance(value, dict) or set(value) - set(allowed):
        raise ValueError(f"Invalid {label} configuration keys")
    return value


def _options(value):
    value = _mapping(
        value, ("destination_ids", "batch_size", "dsn_env"), "export options"
    )
    if "destination_ids" in value:
        ids = value["destination_ids"]
        if (
            not isinstance(ids, list)
            or not ids
            or any(not isinstance(v, str) for v in ids)
            or len(set(ids)) != len(ids)
        ):
            raise ValueError("destination_ids must be a nonempty list of unique names")
    if "batch_size" in value and (
        type(value["batch_size"]) is not int or value["batch_size"] < 1
    ):
        raise ValueError("batch_size must be positive")
    if "dsn_env" in value and (
        not isinstance(value["dsn_env"], str)
        or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value["dsn_env"])
    ):
        raise ValueError("dsn_env must name an environment variable")
    return value


def load_settings(
    report_id: str,
    config_path: Path | None = None,
    *,
    destination_ids: list[str] | None = None,
    output_dirs: Sequence[Path] | None = None,
    batch_size: int | None = None,
    dsn_env: str | None = None,
) -> ExportSettings:
    if report_id not in REPORTS:
        raise ValueError("Unknown report ID")
    path = config_path or Path(
        os.environ.get("FRED_POWERBI_EXPORT_CONFIG", "config/powerbi_exports.yml")
    )
    data = _mapping(
        yaml.safe_load(path.read_text()),
        ("version", "destinations", "defaults", "reports"),
        "root",
    )
    if type(data.get("version")) is not int or data["version"] != 1:
        raise ValueError("Unsupported export config version")
    destinations = data.get("destinations", {})
    if not isinstance(destinations, dict) or any(
        not isinstance(k, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", k)
        for k in destinations
    ):
        raise ValueError("Invalid destinations mapping")
    for value in destinations.values():
        value = _mapping(value, ("path_env",), "destination")
        if not isinstance(value.get("path_env"), str) or not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*", value["path_env"]
        ):
            raise ValueError(
                "Each destination requires a path_env environment variable name"
            )
    overrides = _mapping(data.get("reports", {}), REPORTS, "reports")
    defaults = _options(data.get("defaults", {}))
    for value in [defaults, *(_options(v) for v in overrides.values())]:
        if any(v not in destinations for v in value.get("destination_ids", [])):
            raise ValueError("Unknown configured destination")
    options = {**defaults, **overrides.get(report_id, {})}
    if destination_ids is not None:
        options["destination_ids"] = destination_ids
    if batch_size is not None:
        options["batch_size"] = batch_size
    if dsn_env is not None:
        options["dsn_env"] = dsn_env
    _options(options)
    if output_dirs is None:
        ids = options.get("destination_ids", [])
        if not ids or any(v not in destinations for v in ids):
            raise ValueError("Select at least one known destination")
        roots = []
        for name in ids:
            env = destinations[name]["path_env"]
            value = os.environ.get(env, "").strip()
            if not value:
                raise ValueError(f"Set {env} to an absolute output directory")
            roots.append(Path(value))
    else:
        roots = list(output_dirs)
    return ExportSettings(
        validate_roots(roots),
        options.get("batch_size", 50_000),
        options.get("dsn_env", "FRED_POSTGRES_SERVICE_DSN"),
    )


def extract_snapshot(
    output: Path,
    report_id: str,
    batch_size: int,
    dsn_env: str,
    *,
    validation_policy=None,
    diagnostic=False,
    as_of=None,
    expected_fingerprint=None,
) -> dict:
    import psycopg
    import pyarrow as pa
    import pyarrow.parquet as parquet

    dsn = os.environ.get(dsn_env)
    if not dsn:
        raise ValueError(f"Set {dsn_env} to a read-only PostgreSQL DSN")
    with psycopg.connect(dsn) as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        if validation_policy is not None:
            from fred_pipeline.powerbi_readiness import validate_connection
            from fred_pipeline.powerbi_delivery import ReadinessFailure

            validation = validate_connection(
                connection, report_id, validation_policy, as_of, expected_fingerprint
            )
            (output / "readiness.json").write_text(
                json.dumps(validation, indent=2) + "\n"
            )
            if not validation["ready"] and not diagnostic:
                raise ReadinessFailure(validation)
        return {
            name: export_table(connection, pa, parquet, output, name, batch_size)
            for name in REPORTS[report_id]
        }


def checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


class PublicationError(RuntimeError):
    """Safe destination states; original exceptions stay out of launch output."""

    def __init__(
        self,
        run_id: str,
        states: dict[str, str],
        phase: str,
        error_type: str,
        validation=None,
    ):
        self.validation = validation
        self.run_id = run_id
        self.states = states.copy()
        self.phase = phase
        self.error_type = error_type
        super().__init__(
            f"Export {run_id} failed during {phase} ({error_type}); destination states: {self.states}"
        )


def run_report(
    report_id: str,
    output_dirs: Sequence[Path],
    batch_size: int = 50_000,
    dsn_env: str = "FRED_POSTGRES_SERVICE_DSN",
    *,
    validation_policy=None,
    diagnostic=False,
    as_of=None,
    expected_fingerprint=None,
    source_gold_run_id=None,
) -> dict:
    if report_id not in REPORTS:
        raise ValueError("Unknown report ID")
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be positive")
    if diagnostic and validation_policy is None:
        raise ValueError("Diagnostic delivery requires validation")
    roots = validate_roots(output_dirs)
    if diagnostic:
        roots = tuple(root / "diagnostics" for root in roots)
    run_id = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex
    )
    states = {str(i): "pending" for i in range(len(roots))}
    scoped = [root / report_id for root in roots]
    partials = [root / f".{run_id}.partial" for root in scoped]
    pointer_temps = [root / f".latest-{run_id}.json" for root in scoped]
    phase = "locking"
    validation_data = None
    try:
        with ExitStack() as locks, TemporaryDirectory(prefix="powerbi-export-") as temp:
            # Exclusive creation works on Windows and POSIX; no automatic stale
            # lock deletion can steal ownership from a live process.
            for root in sorted(scoped):
                root.mkdir(parents=True, exist_ok=True)
                lock = root / ".export.lock"
                with lock.open("x") as handle:
                    # Register cleanup immediately after acquiring ownership.
                    locks.callback(lock.unlink, missing_ok=True)
                    handle.write(
                        json.dumps({"pid": os.getpid(), "run_id": run_id}) + "\n"
                    )
            spool = Path(temp)
            phase = "extraction"
            if validation_policy is None:
                tables = extract_snapshot(spool, report_id, batch_size, dsn_env)
            else:
                tables = extract_snapshot(
                    spool,
                    report_id,
                    batch_size,
                    dsn_env,
                    validation_policy=validation_policy,
                    diagnostic=diagnostic,
                    as_of=as_of,
                    expected_fingerprint=expected_fingerprint,
                )
                validation_data = json.loads((spool / "readiness.json").read_text())
            for table in tables.values():
                table["sha256"] = checksum(spool / table["file"])
            manifest = {
                "contract_version": 1,
                "diagnostic": diagnostic,
                "source_gold_run_id": source_gold_run_id,
                "validation": validation_data,
                "report_id": report_id,
                "report_guide": f"docs/powerbi/reports/{report_id}.md",
                "run_id": run_id,
                "exported_at_utc": datetime.now(timezone.utc).isoformat(),
                "source": "PostgreSQL read-only repeatable-read snapshot",
                "tables": tables,
            }
            (spool / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
            expected = {p.name: checksum(p) for p in spool.iterdir()}
            phase = "copy_validation"
            for i, staging in enumerate(partials):
                shutil.copytree(spool, staging)
                if {p.name: checksum(p) for p in staging.iterdir()} != expected:
                    raise ValueError("Destination checksum mismatch")
                states[str(i)] = "staged"
            # Stage all destinations before advancing any pointer.
            phase = "version_promotion"
            for i, (root, staging) in enumerate(zip(scoped, partials)):
                staging.rename(root / run_id)
                states[str(i)] = "version_ready"
            phase = "pointer_publication"
            for i, (root, pointer) in enumerate(zip(scoped, pointer_temps)):
                if diagnostic:
                    states[str(i)] = "diagnostic"
                    continue
                pointer.write_text(
                    json.dumps({"run_id": run_id, "directory": run_id}) + "\n"
                )
                os.replace(pointer, root / "latest.json")
                states[str(i)] = "published"
            return {
                "report_id": report_id,
                "validation": validation_data,
                "run_id": run_id,
                "destinations": states,
                "tables": tables,
            }
    except Exception as exc:
        validation_data = getattr(exc, "report", validation_data)
        phase = "readiness" if hasattr(exc, "report") else phase
        raise PublicationError(
            run_id, states, phase, type(exc).__name__, validation_data
        ) from None
    finally:
        for path in partials:
            shutil.rmtree(path, ignore_errors=True)
        for path in pointer_temps:
            with suppress(OSError):
                path.unlink(missing_ok=True)


def main(report_id: str) -> int:
    parser = argparse.ArgumentParser(description=f"Export Power BI report {report_id}")
    parser.add_argument("--config", type=Path)
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--output-dir",
        type=Path,
        action="append",
        help="Repeat for each destination root; replaces configured destinations",
    )
    group.add_argument(
        "--destination",
        action="append",
        help="Configured destination ID; repeat to select several",
    )
    parser.add_argument("--batch-size", type=int)
    parser.add_argument("--dsn-env")
    parser.add_argument("--diagnostic", action="store_true")
    args = parser.parse_args()
    try:
        settings = load_settings(
            report_id,
            args.config,
            destination_ids=args.destination,
            output_dirs=args.output_dir,
            batch_size=args.batch_size,
            dsn_env=args.dsn_env,
        )
        from fred_pipeline.powerbi_delivery import checked_export

        result = checked_export(
            report_id, settings=settings, diagnostic=args.diagnostic
        )
    except yaml.YAMLError:
        print("Power BI export failed: invalid YAML configuration", file=sys.stderr)
        return 1
    except (ValueError, OSError, PublicationError) as exc:
        print(f"Power BI export failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 2 if args.diagnostic else (0 if result["status"] == "published" else 1)
