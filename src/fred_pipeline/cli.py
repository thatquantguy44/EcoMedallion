"""Command-line interface for local runs, validation, and dry runs.

Examples
--------
Validate all manifests (no network, no Spark)::

    python -m fred_pipeline validate --manifests manifests

Dry-run the pipeline against the real FRED API but without Spark writes,
printing the audit summary as JSON::

    FRED_API_KEY=... python -m fred_pipeline run --env dev --dry-run

Run fully locally, persisting to a SQLite file::

    FRED_API_KEY=... python -m fred_pipeline run --local --db-path fred_local.db

Generate a new manifest from a FRED category / release / search::

    FRED_API_KEY=... python -m fred_pipeline discover --name rates_extra \\
        --category-id 22 --frequencies d --out manifests/rates_extra.yml

Reconcile manifests against live FRED metadata (drift + lifecycle), and check
staleness across every source (FRED, Tiingo, BLS, EIA, ...)::

    FRED_API_KEY=... python -m fred_pipeline reconcile --local --fail-on-drift
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import sys
from contextlib import ExitStack
from fred_pipeline.performance import current_performance, performance_run, span
from pathlib import Path
from typing import Any

from fred_pipeline.config import Environment, PipelineConfig
from fred_pipeline.benchmark_as_of import benchmark_as_of_date
from fred_pipeline.manifest import all_series, load_manifests
from fred_pipeline.pipeline import FredPipeline


def _cmd_discover(args: argparse.Namespace) -> int:
    import os

    from fred_pipeline.discovery import (
        build_manifest_dict,
        discover_specs,
        manifest_to_yaml,
    )
    from fred_pipeline.fred_client import FredClient

    sources = [bool(args.category_id), bool(args.release_id), bool(args.search)]
    if sum(sources) != 1:
        print(
            "ERROR: pass exactly one of --category-id / --release-id / --search",
            file=sys.stderr,
        )
        return 2

    config = PipelineConfig.resolve(
        environment=Environment(args.env), config_file=args.config
    )
    if not config.fred_api_key:
        print(
            "ERROR: no FRED API key found (config file / FRED_API_KEY / secret).",
            file=sys.stderr,
        )
        return 2

    client = FredClient(
        api_key=config.fred_api_key,
        base_url=config.fred_base_url,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=config.rate_limit_per_minute,
    )

    if args.category_id:
        metas = client.get_category_series(args.category_id, max_results=args.max)
        default_desc = f"Series discovered from FRED category {args.category_id}."
    elif args.release_id:
        metas = client.get_release_series(args.release_id, max_results=args.max)
        default_desc = f"Series discovered from FRED release {args.release_id}."
    else:
        metas = client.search_series(args.search, max_results=args.max)
        default_desc = f"Series discovered from FRED search {args.search!r}."

    exclude_ids: set[str] = set()
    if not args.include_existing and os.path.isdir(args.manifests):
        try:
            existing = load_manifests(args.manifests)
            exclude_ids = {s.series_id for s in all_series(existing, active_only=False)}
        except (OSError, ValueError):
            exclude_ids = set()

    frequencies = (
        [f.strip() for f in args.frequencies.split(",")] if args.frequencies else None
    )
    specs, skipped = discover_specs(
        metas,
        category=args.name,
        frequencies=frequencies,
        exclude_discontinued=not args.include_discontinued,
        min_popularity=args.min_popularity,
        exclude_ids=exclude_ids,
    )

    manifest = build_manifest_dict(
        args.name, specs, description=args.description or default_desc
    )
    yaml_text = manifest_to_yaml(manifest)

    print(
        f"Discovered {len(metas)} series; kept {len(specs)}, skipped {len(skipped)} "
        f"(dupes/discontinued/filtered/existing)."
    )
    if args.dry_run or not args.out:
        print("\n--- manifest (dry run, not written) ---\n")
        print(yaml_text)
    else:
        with open(args.out, "w", encoding="utf-8") as fh:
            fh.write(yaml_text)
        print(f"Wrote {len(specs)} series to {args.out}")
        # Prove the written file loads cleanly alongside the rest.
        load_manifests(args.out)
        print("Validated: generated manifest loads successfully.")
    return 0


def _cmd_discover_ecb(args: argparse.Namespace) -> int:
    import os

    from fred_pipeline.catalogs.ecb_discovery import (
        ECBMetadataClient,
        build_ecb_manifest_dict,
        dataflows_to_rows,
        ecb_manifest_to_yaml,
        estimate_candidate_count,
        filter_dataflows,
        generate_ecb_candidate_specs,
        parse_dimension_filters,
    )
    from fred_pipeline.pipeline import _rate_limit_for_source

    modes = [
        bool(args.list_flows),
        bool(args.inspect),
        bool(args.flow and not args.inspect),
    ]
    if sum(modes) != 1:
        print(
            "ERROR: pass exactly one ECB discovery mode: --list-flows, "
            "--flow FLOW --inspect, or --flow FLOW for candidate generation",
            file=sys.stderr,
        )
        return 2

    config = PipelineConfig.resolve(
        environment=Environment(args.env), config_file=args.config
    )
    client = ECBMetadataClient(
        base_url=config.ecb_base_url,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "ecb"),
    )
    flows = client.list_dataflows()

    if args.list_flows:
        visible = filter_dataflows(
            flows,
            search=args.search,
            max_results=args.max,
        )

        if args.json:
            print(json.dumps(dataflows_to_rows(visible), indent=2))
            return 0

        print(f"Found {len(visible)} ECB dataflow(s).")
        if not visible:
            return 0
        print(f"{'Flow':12s} {'Agency':8s} {'Version':8s} Name")
        print(f"{'-' * 12} {'-' * 8} {'-' * 8} {'-' * 60}")
        for flow in visible:
            name = flow.name or flow.description or ""
            print(f"{flow.flow_id:12s} {flow.agency_id:8s} {flow.version:8s} {name}")
        return 0

    matches = [flow for flow in flows if flow.flow_id.upper() == args.flow.upper()]
    flow = matches[0] if matches else None
    agency_id = args.agency or (flow.agency_id if flow else "ECB")
    version = args.version or (flow.version if flow else "1.0")
    structure = client.get_dataflow_structure(
        args.flow,
        agency_id=agency_id,
        version=version,
    )

    if args.inspect:
        if args.json:
            print(
                json.dumps(structure.to_dict(sample_size=args.sample_codes), indent=2)
            )
            return 0
        print(
            f"Flow: {structure.flow_id} ({structure.agency_id} "
            f"{structure.version}) - {structure.name}"
        )
        print(
            f"Structure: {structure.structure_agency_id}:"
            f"{structure.structure_id} ({structure.structure_version})"
        )
        print(f"{'Pos':>3s} {'Dimension':24s} {'Codelist':24s} {'Codes':>7s} Sample")
        print(f"{'-' * 3} {'-' * 24} {'-' * 24} {'-' * 7} {'-' * 40}")
        for dim in structure.dimensions:
            sample = ", ".join(code.code_id for code in dim.codes[: args.sample_codes])
            print(
                f"{dim.position:3d} {dim.dimension_id:24s} "
                f"{dim.codelist_id:24s} {len(dim.codes):7d} {sample}"
            )
        return 0

    dimension_filters = parse_dimension_filters(args.dimension)
    frequencies = (
        [freq.strip() for freq in args.frequency.split(",")] if args.frequency else None
    )
    estimate = estimate_candidate_count(
        structure,
        dimension_filters=dimension_filters,
        frequencies=frequencies,
        include_code=args.include_code,
        exclude_code=args.exclude_code,
    )
    exclude_ids: set[str] = set()
    if not args.include_existing and os.path.isdir(args.manifests):
        try:
            existing = load_manifests(args.manifests)
            exclude_ids = {s.series_id for s in all_series(existing, active_only=False)}
        except (OSError, ValueError):
            exclude_ids = set()
    specs, skipped = generate_ecb_candidate_specs(
        structure,
        dimension_filters=dimension_filters,
        frequencies=frequencies,
        include_code=args.include_code,
        exclude_code=args.exclude_code,
        category=args.category,
        max_results=args.max,
        max_cartesian=args.max_cartesian,
        force=args.force,
        exclude_ids=exclude_ids,
    )
    print(
        f"ECB {structure.flow_id}: estimated {estimate} candidate combination(s); "
        f"kept {len(specs)}, skipped {len(skipped)}."
    )
    if not specs:
        print(
            "No candidates matched -- nothing to write. Sample skip reasons:",
            file=sys.stderr,
        )
        for row in skipped[:10]:
            print(f"  {row}", file=sys.stderr)
        return 1

    manifest_name = args.name or f"ecb_{structure.flow_id.lower()}_candidates"
    description = (
        args.description
        or f"Inactive ECB candidate series generated from {structure.flow_id} metadata."
    )
    manifest = build_ecb_manifest_dict(manifest_name, specs, description=description)
    yaml_text = ecb_manifest_to_yaml(manifest)
    if args.dry_run or not args.out:
        print("\n--- manifest (dry run, not written) ---\n")
        print(yaml_text)
    else:
        with open(args.out, "w", encoding="utf-8") as fh:
            fh.write(yaml_text)
        print(f"Wrote {len(specs)} inactive ECB candidate series to {args.out}")
        load_manifests(args.out)
        print("Validated: generated manifest loads successfully.")
    return 0


def _cmd_discover_bls(args: argparse.Namespace) -> int:
    import os

    from fred_pipeline.catalogs.bls_discovery import (
        BLSDiscoveryError,
        BLSFlatFileClient,
        bls_manifest_to_yaml,
        build_bls_manifest_dict,
        filter_series_rows,
        filter_surveys,
        generate_bls_candidate_specs,
        inspect_series_catalog,
        parse_column_filters,
        surveys_to_rows,
    )
    from fred_pipeline.pipeline import _rate_limit_for_source

    modes = [
        bool(args.list_surveys),
        bool(args.inspect),
        bool(args.survey and not args.inspect),
    ]
    if sum(modes) != 1:
        print(
            "ERROR: pass exactly one BLS discovery mode: --list-surveys, "
            "--survey SURVEY --inspect, or --survey SURVEY for candidate generation",
            file=sys.stderr,
        )
        return 2
    if modes[2] and not args.frequency:
        print(
            "ERROR: --frequency is required for candidate generation (BLS flat "
            "files don't self-describe it) -- confirm it from the survey's own "
            "documentation, e.g. --frequency m",
            file=sys.stderr,
        )
        return 2

    config = PipelineConfig.resolve(
        environment=Environment(args.env), config_file=args.config
    )
    client = BLSFlatFileClient(
        user_agent=config.bls_user_agent,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "bls"),
    )

    if args.list_surveys:
        try:
            surveys = filter_surveys(
                client.list_surveys(), search=args.search, max_results=args.max
            )
        except BLSDiscoveryError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2

        if args.json:
            print(json.dumps(surveys_to_rows(surveys), indent=2))
            return 0
        print(f"Found {len(surveys)} BLS survey(s).")
        if not surveys:
            return 0
        print(f"{'Survey':10s} Name")
        print(f"{'-' * 10} {'-' * 60}")
        for survey in surveys:
            print(f"{survey.abbreviation:10s} {survey.name}")
        return 0

    try:
        rows = client.fetch_series_catalog(args.survey)
    except BLSDiscoveryError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.inspect:
        summary = inspect_series_catalog(rows, sample_size=args.sample_values)
        if args.json:
            print(json.dumps(summary, indent=2))
            return 0
        print(
            f"Survey: {args.survey.upper()} - {summary['row_count']} series in catalog"
        )
        print(f"{'Column':24s} {'Distinct (sample)':>17s}  Sample values")
        print(f"{'-' * 24} {'-' * 17}  {'-' * 40}")
        for col in summary["columns"]:
            sample = ", ".join(col["sample_values"])
            print(
                f"{col['column']:24s} {col['distinct_count_in_sample']:17d}  {sample}"
            )
        return 0

    column_filters = parse_column_filters(args.column)
    filtered = filter_series_rows(
        rows, column_filters=column_filters, search=args.search
    )

    exclude_ids: set[str] = set()
    if not args.include_existing and os.path.isdir(args.manifests):
        try:
            existing = load_manifests(args.manifests)
            exclude_ids = {s.series_id for s in all_series(existing, active_only=False)}
        except (OSError, ValueError):
            exclude_ids = set()

    try:
        specs, skipped = generate_bls_candidate_specs(
            args.survey,
            filtered,
            frequency=args.frequency,
            category=args.category,
            max_results=args.max,
            exclude_ids=exclude_ids,
        )
    except BLSDiscoveryError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    manifest_name = args.name or f"bls_{args.survey.lower()}_candidates"
    description = (
        args.description
        or f"Inactive BLS candidate series generated from the {args.survey.upper()} "
        "survey catalog."
    )
    manifest = build_bls_manifest_dict(manifest_name, specs, description=description)
    yaml_text = bls_manifest_to_yaml(manifest)

    print(
        f"BLS {args.survey.upper()}: {len(rows)} series in catalog, "
        f"{len(filtered)} after filters; kept {len(specs)}, skipped {len(skipped)}."
    )
    if args.dry_run or not args.out:
        print("\n--- manifest (dry run, not written) ---\n")
        print(yaml_text)
    else:
        with open(args.out, "w", encoding="utf-8") as fh:
            fh.write(yaml_text)
        print(f"Wrote {len(specs)} inactive BLS candidate series to {args.out}")
        load_manifests(args.out)
        print("Validated: generated manifest loads successfully.")
    return 0


def _parse_series(value):
    """Parse a --series comma list into a list of ids, or None for 'all'."""
    if not value:
        return None
    ids = [s.strip() for s in value.split(",") if s.strip()]
    return ids or None


def _open_warehouse(config, args):
    """Resolve a warehouse using the factory with config + CLI overrides.

    Precedence: CLI flags (--local, --db-path) > warehouse.yml config > defaults.
    """
    from fred_pipeline.io.warehouse_factory import (
        WarehouseConfig,
        WarehouseFactory,
        load_warehouse_config,
    )

    # Load warehouse config from file
    warehouse_config = load_warehouse_config(environment=config.environment.value)

    # CLI overrides: --local flag or --db-path specifies explicit backend
    if getattr(args, "local", False):
        # Force local backend with optional db_path override
        warehouse_config = WarehouseConfig(
            primary_backend="local",
            backends={"local": {"db_path": getattr(args, "db_path", "fred.db")}},
        )

    factory = WarehouseFactory(config, warehouse_config)
    return factory.build(force_dry_run=False)


def _cmd_backfill(args: argparse.Namespace) -> int:
    import datetime as _dt

    from fred_pipeline.backfill import ALL_TABLES, run_backfill

    try:
        from_date = _dt.date.fromisoformat(args.from_date)
        to_date = _dt.date.fromisoformat(args.to_date)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if from_date > to_date:
        print("ERROR: --from must be <= --to", file=sys.stderr)
        return 2

    tables = None
    if args.tables:
        tables = tuple(t.strip() for t in args.tables.split(",") if t.strip())
        unknown = set(tables) - set(ALL_TABLES)
        if unknown:
            print(
                f"ERROR: unknown table(s): {sorted(unknown)}. "
                f"Valid: {list(ALL_TABLES)}",
                file=sys.stderr,
            )
            return 2

    print(
        f"Backfilling {args.step} snapshots from {from_date} to {to_date} "
        f"(source: {args.db_path}, output: {args.backfill_db})"
    )
    result = run_backfill(
        db_path=args.db_path,
        backfill_db_path=args.backfill_db,
        from_date=from_date,
        to_date=to_date,
        step=args.step,
        tables=tables,
        resume=not args.no_resume,
    )
    print(json.dumps(result, indent=2))
    if result["snapshots_failed"]:
        return 1
    return 0


def _cmd_replay(args: argparse.Namespace) -> int:
    from fred_pipeline.io.warehouse_factory import WarehouseInitError
    from fred_pipeline.replay import replay_from_bronze

    config = PipelineConfig.resolve(
        environment=Environment(args.env), config_file=args.config
    )
    manifests = load_manifests(args.manifests)
    series = _parse_series(args.series)
    try:
        warehouse = _open_warehouse(config, args)
    except WarehouseInitError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    if warehouse is None:
        # replay reads Bronze from the warehouse and rewrites Silver/Gold, so
        # there is nothing it can do in-memory.
        print(
            "ERROR: replay needs a durable warehouse backend; got in-memory only.",
            file=sys.stderr,
        )
        return 2
    try:
        result = replay_from_bronze(
            config,
            manifests,
            warehouse,
            series_ids=series,
            rebuild_gold=not args.no_gold,
        )
    finally:
        warehouse.close()
    print(json.dumps(result, indent=2))
    return 0


def _cmd_reconcile(args: argparse.Namespace) -> int:
    from fred_pipeline.fred_client import FredClient
    from fred_pipeline.reconcile import persist_report, reconcile, reconcile_staleness

    config = PipelineConfig.resolve(
        environment=Environment(args.env), config_file=args.config
    )
    if not config.fred_api_key:
        print(
            "ERROR: no FRED API key found (config file / FRED_API_KEY / secret).",
            file=sys.stderr,
        )
        return 2

    client = FredClient(
        api_key=config.fred_api_key,
        base_url=config.fred_base_url,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=config.rate_limit_per_minute,
    )
    manifests = load_manifests(args.manifests)
    series_ids = _parse_series(args.series)

    # FRED-only: diffs manifests against FRED's live /series metadata catalog,
    # so it can only cover FRED-sourced series (a Tiingo/BLS id isn't in FRED).
    report = reconcile(manifests, client, series_ids=series_ids)

    print("Reconciliation summary (FRED metadata drift):", json.dumps(report.summary()))
    for sev in ("error", "warning", "info"):
        for d in report.by_severity(sev):
            print(
                f"  [{sev:7s}] {d.series_id:12s} {d.kind}: "
                f"{d.manifest_value!r} (manifest) vs {d.fred_value!r} (FRED)"
            )
    if report.stale:
        print(
            f"  [stale-fred] {len(report.stale)} FRED series past expected "
            f"update: {', '.join(report.stale)}"
        )

    # Build a warehouse for reading regardless of --no-persist: the all-source
    # staleness check below needs it to read already-ingested Silver data.
    warehouse = None
    if args.local:
        from fred_pipeline.local_store import LocalWarehouse

        warehouse = LocalWarehouse(config, db_path=args.db_path)
    else:
        from fred_pipeline.spark_io import get_spark
        from fred_pipeline.warehouse import SparkWarehouse

        try:
            warehouse = SparkWarehouse(config, get_spark())
        except Exception:  # noqa: BLE001 - Spark may be unavailable locally.
            print(
                "(no Spark available; skipping all-source staleness check "
                "and persistence)",
                file=sys.stderr,
            )

    staleness_rows: list[dict] = []
    if warehouse is not None:
        try:
            # All sources (FRED, Tiingo, BLS, EIA, ...): compares each series'
            # manifest cadence against the latest observation already
            # ingested into Silver -- no live upstream API call needed.
            staleness_rows = reconcile_staleness(
                manifests, warehouse, series_ids=series_ids
            )
            stale_by_source: dict[str, list[str]] = {}
            no_data: list[str] = []
            for row in staleness_rows:
                if not row["has_data"]:
                    no_data.append(row["series_id"])
                elif row["is_stale"]:
                    stale_by_source.setdefault(row["source"], []).append(
                        row["series_id"]
                    )
            print(
                f"All-source staleness check: {len(staleness_rows)} series "
                f"across {len({r['source'] for r in staleness_rows})} source(s)."
            )
            for source, ids in sorted(stale_by_source.items()):
                print(
                    f"  [stale] {source}: {len(ids)} series past expected "
                    f"update: {', '.join(ids)}"
                )
            if no_data:
                print(
                    f"  [no-data] {len(no_data)} series have no ingested "
                    f"observations yet: {', '.join(no_data)}"
                )

            if not args.no_persist:
                counts = persist_report(config, report, warehouse)
                print(
                    f"Persisted {counts['lifecycle_rows']} lifecycle + "
                    f"{counts['drift_rows']} drift rows."
                )
                n_stale = warehouse.write_staleness(staleness_rows)
                print(f"Persisted {n_stale} all-source staleness rows.")
        finally:
            warehouse.close()

    if args.fail_on_drift and report.has_errors:
        print("FAIL: error-level drift detected.", file=sys.stderr)
        return 1
    return 0


def _cmd_validate(args: argparse.Namespace) -> int:
    manifests = load_manifests(args.manifests)
    specs = all_series(manifests, active_only=False)
    active = [s for s in specs if s.active]
    print(
        f"OK: {len(manifests)} manifest file(s), {len(specs)} series "
        f"({len(active)} active)."
    )
    for man in manifests:
        print(f"  - {man.name}: {len(man.series)} series ({man.source_path})")

    from fred_pipeline.governance.licensing import (
        check_commercial_use,
        check_redistribution_review,
        load_data_licensing_config,
    )

    licensing = load_data_licensing_config()
    active_sources = sorted({s.source for s in active})
    print(f"Active sources: {', '.join(active_sources) or '(none)'}")
    if args.commercial:
        violations = check_commercial_use(active, licensing)
        if violations:
            print("ERROR: commercial-use licensing check failed:", file=sys.stderr)
            for v in violations:
                print(
                    f"  - {v.source} ({v.series_count} active series): {v.reason}",
                    file=sys.stderr,
                )
            return 2
        print("Commercial-use licensing check: all active sources cleared.")

    if args.licensing_review:
        # Separate question from --commercial: not "may we sell it" but
        # "is our belief that we may redistribute it actually established".
        findings = check_redistribution_review(active, licensing)
        if findings:
            print(
                "ERROR: redistribution-review check failed -- these sources "
                "permit redistribution on unverified authority:",
                file=sys.stderr,
            )
            for v in findings:
                print(
                    f"  - {v.source} ({v.series_count} active series): {v.reason}",
                    file=sys.stderr,
                )
            print(
                "  Read each terms_url, then set review_status: verified and "
                "reviewed_by: <name> in config/data_licensing.yml.",
                file=sys.stderr,
            )
            return 2
        print("Redistribution-review check: all redistributed sources verified.")
    return 0


@performance_run
def _cmd_run(args: argparse.Namespace) -> int:
    performance = current_performance()
    if performance is not None:
        performance.metadata.update(
            {
                "entrypoint": "cli",
                "ecb_assets_requested": getattr(args, "ecb_assets", False),
            }
        )
        if getattr(args, "performance_dir", None):
            performance.output_dir = Path(args.performance_dir)
        if getattr(args, "performance_detail", False):
            performance.detailed = True
    from fred_pipeline.config import _ENV_OVERRIDES
    from fred_pipeline.network import NetworkPreflightError
    from fred_pipeline.pipeline import missing_source_keys

    with span("startup.config", kind="stage"):
        config = PipelineConfig.resolve(
            environment=Environment(args.env),
            config_file=args.config,
            extract_workers=args.extract_workers,
            rate_limit_per_minute=args.rate_limit_per_minute,
            source_extract_workers=args.source_workers,
            source_rate_limits=args.source_rate_limits,
        )

    # Require only the API keys the *active* sources actually need — a
    # BLS/EIA-only run shouldn't demand a FRED key (and BLS runs keyless).
    wanted = set(_parse_series(args.series) or [])
    include_sources = {s.lower() for s in (_parse_series(args.source) or [])}
    exclude_sources = {s.lower() for s in (_parse_series(args.exclude_source) or [])}
    active = all_series(load_manifests(args.manifests), active_only=True)
    if wanted:
        active = [s for s in active if s.series_id in wanted]
    if include_sources:
        active = [s for s in active if s.source.lower() in include_sources]
    if exclude_sources:
        active = [s for s in active if s.source.lower() not in exclude_sources]
    sources = sorted({s.source for s in active})
    missing = missing_source_keys(config, sources)
    if missing:
        for src, attr in sorted(missing.items()):
            env = _ENV_OVERRIDES.get(attr, attr.upper())
            print(
                f"ERROR: source '{src}' requires an API key. Set {env}, put "
                f"{attr} in the config file, or configure a secret scope.",
                file=sys.stderr,
            )
        return 2

    spark = None
    warehouse = None
    selected_backend = None
    warehouse_config = None
    persist = not args.dry_run

    if args.dry_run:
        # In-memory only: extract + DQ, no writes
        warehouse = None
    else:
        # Use warehouse factory with config + CLI overrides
        from fred_pipeline.io.warehouse_factory import (
            WarehouseConfig,
            WarehouseFactory,
            WarehouseInitError,
            load_warehouse_config,
        )

        warehouse_config = load_warehouse_config(environment=config.environment.value)

        # CLI overrides: --local with optional --db-path
        if args.local:
            warehouse_config = WarehouseConfig(
                primary_backend="local",
                backends={"local": {"db_path": getattr(args, "db_path", "fred.db")}},
                ecb_assets_authoritative_backend="local",
            )

        factory = WarehouseFactory(config, warehouse_config)
        try:
            with span("startup.warehouse", kind="stage"):
                warehouse = factory.build(force_dry_run=False)
            selected_backend = factory.selected_backend_name
        except WarehouseInitError as exc:
            # Fatal on purpose: continuing would extract against live APIs and
            # persist nothing. Fail before the first request, not after 2,895.
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2

        if warehouse is not None:
            print(f"Using warehouse: {warehouse.__class__.__name__}")
        else:
            print("No warehouse backend available; running in-memory only")

        # Spark is now initialized internally by the factory if needed
        spark = None  # Not used directly; warehouse manages its own Spark if needed

    pipeline = FredPipeline(
        config, spark=spark, warehouse=warehouse, persist_audit=persist
    )
    pipeline._defer_run_alerts = True
    run = None
    ecb_assets_result: dict[str, object]
    network_stack = ExitStack()
    try:
        from fred_pipeline.governance.email_network import alert_smtp_targets

        if config.network.mode != "env" or alert_smtp_targets(config.environment.value):
            include_ecb = (
                not args.dry_run
                and getattr(args, "ecb_assets", False)
                and warehouse_config is not None
                and warehouse_config.ecb_assets_authoritative_backend != "disabled"
                and selected_backend
                == warehouse_config.ecb_assets_authoritative_backend
                and hasattr(warehouse, "conn")
                and hasattr(warehouse, "_insert")
            )
            network_stack.enter_context(
                pipeline._run_network(
                    active,
                    include_calendar=not args.dry_run and not args.no_gold,
                    refresh_fomc=args.refresh_fomc_calendar,
                    include_ecb=include_ecb,
                )
            )
        run = pipeline.run_from_manifest(
            args.manifests,
            triggered_by="cli-local" if args.local else "cli",
            build_gold_layer=not args.dry_run and not args.no_gold,
            series=_parse_series(args.series),
            sources=_parse_series(args.source),
            exclude_sources=_parse_series(args.exclude_source),
            force_full=args.full,
            skip_not_due=args.skip_not_due,
            refresh_fomc_calendar=args.refresh_fomc_calendar,
        )
        tracker = getattr(pipeline, "_stage_tracker", None)
        context = (
            tracker.stage("ecb_assets")
            if tracker is not None
            else span("ecb_assets", kind="stage")
        )
        with context as ecb_stage:
            if args.dry_run:
                ecb_assets_result = {
                    "status": "skipped",
                    "reason": "dry-run has no durable warehouse",
                }
            elif not getattr(args, "ecb_assets", False):
                ecb_assets_result = {
                    "status": "skipped",
                    "reason": "not requested; run ecb-assets poll separately or use --ecb-assets",
                }
            elif warehouse_config is None:
                ecb_assets_result = {
                    "status": "skipped",
                    "reason": "warehouse configuration was not resolved",
                }
            elif warehouse_config.ecb_assets_authoritative_backend == "disabled":
                ecb_assets_result = {
                    "status": "skipped",
                    "reason": "disabled by ecb_assets_authoritative_backend",
                }
            elif selected_backend != warehouse_config.ecb_assets_authoritative_backend:
                ecb_assets_result = {
                    "status": "skipped",
                    "reason": (
                        "selected warehouse backend "
                        f"{selected_backend!r} is not the authoritative ECB assets "
                        "backend "
                        f"{warehouse_config.ecb_assets_authoritative_backend!r}; "
                        "run the dedicated ECB poller against that destination"
                    ),
                }
            elif not (hasattr(warehouse, "conn") and hasattr(warehouse, "_insert")):
                ecb_assets_result = {
                    "status": "skipped",
                    "reason": (
                        f"{warehouse.__class__.__name__} has no ECB eligible-assets "
                        "writer; SQLite and PostgreSQL are currently supported"
                    ),
                }
            else:
                alert_attempted = False
                alert_result = None

                def notify_poll(results, _status, error):
                    nonlocal alert_attempted, alert_result
                    alert_attempted = True
                    defer_delivery = callable(
                        getattr(pipeline, "finish_run_reporting", None)
                    )

                    def deliver_ecb_health():
                        nonlocal alert_result
                        alert_result = _send_ecb_assets_health_alert(
                            config,
                            warehouse,
                            action="poll",
                            results=results,
                            error=error,
                            http_client=getattr(pipeline, "_alert_sessions", None),
                            smtp_routes=getattr(pipeline, "_smtp_routes", None),
                        )
                        from fred_pipeline.governance.email_delivery import (
                            DeliveryResult,
                        )

                        if defer_delivery and isinstance(alert_result, DeliveryResult):
                            from dataclasses import asdict

                            ecb_assets_result["alert_delivery"] = asdict(alert_result)
                        return alert_result

                    if defer_delivery:
                        pipeline._pending_ecb_alert = deliver_ecb_health
                    else:
                        alert_result = deliver_ecb_health()
                    return alert_result

                try:
                    if config.network.mode == "env":
                        releases = _poll_ecb_assets_for_run(
                            config,
                            warehouse,
                            selected_backend=selected_backend,
                            authoritative_backend=warehouse_config.ecb_assets_authoritative_backend,
                            notify=notify_poll,
                        )
                    else:
                        if pipeline._ecb_sessions is None:
                            raise NetworkPreflightError(
                                "ECB MID route was unavailable at startup"
                            )
                        releases = _poll_ecb_assets_for_run(
                            config,
                            warehouse,
                            session=pipeline._ecb_sessions,
                            selected_backend=selected_backend,
                            authoritative_backend=warehouse_config.ecb_assets_authoritative_backend,
                            notify=notify_poll,
                        )
                    ecb_assets_result = {
                        "status": "succeeded",
                        "releases": releases,
                    }
                    if not alert_attempted:
                        notify_poll(releases, {}, "")
                except Exception as exc:  # noqa: BLE001 - reflected in run exit/status
                    ecb_assets_result = {
                        "status": "failed",
                        "error": str(exc),
                    }
                    if not alert_attempted:
                        notify_poll([], {}, str(exc))
                from fred_pipeline.governance.email_delivery import DeliveryResult

                if isinstance(alert_result, DeliveryResult):
                    from dataclasses import asdict

                    ecb_assets_result["alert_delivery"] = asdict(alert_result)
            if tracker is not None:
                from fred_pipeline.governance.stages import StageStatus

                state = ecb_assets_result["status"]
                ecb_stage.status = (
                    StageStatus.FAILED
                    if state == "failed"
                    else StageStatus.SKIPPED
                    if state == "skipped"
                    else StageStatus.SUCCEEDED
                )
                ecb_stage.detail["releases"] = len(
                    ecb_assets_result.get("releases", [])
                )
                if state == "skipped":
                    ecb_stage.detail["reason"] = ecb_assets_result.get("reason", "")
                else:
                    tracker.required_stages.add("ecb_assets")
                    if state == "failed":
                        ecb_stage.error_type = "ECBPollFailure"
                        ecb_stage.error_message = str(
                            ecb_assets_result.get("error", "")
                        )[:2000]
                    elif not ecb_assets_result.get("releases"):
                        ecb_stage.detail["unchanged"] = True
            if performance is not None:
                releases = ecb_assets_result.get("releases", [])
                performance.metadata["ecb_assets_workload"] = {
                    "mode": "skipped"
                    if ecb_assets_result["status"] == "skipped"
                    else "poll",
                    "releases": len(releases),
                    "accepted": sum(
                        row.get("status") == "accepted" for row in releases
                    ),
                }
    except NetworkPreflightError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        try:
            report_run = run or getattr(pipeline, "_last_run", None)
            finish_reporting = getattr(pipeline, "finish_run_reporting", None)
            if report_run is not None and callable(finish_reporting):
                finish_reporting(report_run)
        finally:
            try:
                network_stack.close()
            finally:
                if warehouse is not None:
                    warehouse.close()

    output = run.to_row()
    performance_report = getattr(pipeline, "_last_performance_report", None)
    if performance_report:
        output["performance"] = {
            key: performance_report[key]
            for key in (
                "processing_seconds",
                "baseline",
                "dropped_events",
                "telemetry_errors",
            )
        }

    from fred_pipeline.governance.email_delivery import DeliveryResult

    run_alert = getattr(pipeline, "_last_alert_result", None)
    if isinstance(run_alert, DeliveryResult):
        from dataclasses import asdict

        output["alert_delivery"] = asdict(run_alert)
    output["ecb_assets"] = ecb_assets_result
    print(json.dumps(output, default=str, indent=2))
    if args.local and not args.dry_run:
        print(
            f"\nSaved to {args.db_path}. Inspect with e.g.:\n"
            f"  sqlite3 {args.db_path} "
            f"'SELECT series_id, observation_date, value "
            f"FROM gold_fred_latest_observation LIMIT 10;'"
        )
    pipeline_succeeded = run.status.value in ("succeeded", "partial")
    ecb_succeeded = ecb_assets_result["status"] != "failed"
    return 0 if pipeline_succeeded and ecb_succeeded else 1


def _poll_ecb_assets_for_run(
    config: PipelineConfig,
    warehouse,
    *,
    selected_backend: str,
    authoritative_backend: str,
    session: Any = None,
    notify: Any = None,
) -> list[dict]:
    """Poll signed MID releases after the observation pipeline has persisted."""
    from fred_pipeline.ecb_execution import execute_ecb_poll

    report = execute_ecb_poll(
        config,
        warehouse=warehouse,
        selected_backend=selected_backend,
        authoritative_backend=authoritative_backend,
        session=session,
        notify=notify,
    )
    return list(report.releases)


def _send_ecb_assets_health_alert(
    config: PipelineConfig,
    warehouse,
    *,
    action: str,
    results: list[dict] | None = None,
    error: str = "",
    http_client: Any = None,
    smtp_routes: Any = None,
) -> Any:
    """Send the ECB-specific health alert without affecting ingestion."""
    from fred_pipeline.ecb_eligible_assets import ECBEligibleAssetRepository
    from fred_pipeline.governance.ecb_alerting import send_ecb_assets_alert_result

    status: dict[str, object] = {}
    health_error = error
    try:
        status = ECBEligibleAssetRepository(warehouse).status()
    except Exception as exc:  # noqa: BLE001 - alerting must not fail the run
        if not health_error:
            health_error = f"could not read ECB health status: {exc}"
    return send_ecb_assets_alert_result(
        action=action,
        results=results or [],
        status=status,
        error=health_error,
        environment=config.environment.value,
        http_client=http_client,
        smtp_routes=smtp_routes,
    )


def _cmd_gold(args: argparse.Namespace) -> int:
    config = PipelineConfig.resolve(
        environment=Environment(args.env), config_file=args.config
    )
    cutoff = benchmark_as_of_date(args.benchmark_as_of)
    warehouse = None
    if args.local:
        from fred_pipeline.local_store import LocalWarehouse

        warehouse = LocalWarehouse(config, db_path=args.db_path)
        print(f"Using local SQLite backend: {args.db_path}")
    else:
        from fred_pipeline.spark_io import get_spark
        from fred_pipeline.warehouse import SparkWarehouse

        warehouse = SparkWarehouse(config, get_spark())
        if args.full:
            print("--full is a no-op on this backend (always fully rebuilds)")
    try:
        # spec003 Phase 3: only LocalWarehouse.build_gold() accepts `full` --
        # other backends' Warehouse implementations always fully rebuild, so
        # there's nothing to thread it through to.
        result = (
            warehouse.build_gold(full=args.full, benchmark_as_of=cutoff)
            if args.local
            else warehouse.build_gold(benchmark_as_of=cutoff)
        )
    finally:
        warehouse.close()
    print(json.dumps(result, indent=2))
    return 0


def _quota_limited(run) -> bool:
    for series_run in run.series_runs:
        message = (series_run.error_message or "").lower()
        if "http 429" in message or "hourly request allocation" in message:
            return True
        if "rate limit" in message or "quota" in message:
            return True
    return False


def _cmd_price_constituents(args: argparse.Namespace) -> int:
    from fred_pipeline.config import _ENV_OVERRIDES
    from fred_pipeline.constituent_pricing import (
        plan_tiingo_constituent_pricing,
        specs_for_tiingo_candidates,
    )
    from fred_pipeline.local_store import LocalWarehouse
    from fred_pipeline.pipeline import missing_source_keys

    config = PipelineConfig.resolve(
        environment=Environment(args.env),
        config_file=args.config,
        source_extract_workers=f"tiingo={args.workers}",
        source_rate_limits=f"tiingo={args.rate_limit_per_minute}",
    )

    as_of = None
    if args.as_of_date:
        try:
            as_of = _dt.date.fromisoformat(args.as_of_date)
        except ValueError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2

    warehouse = LocalWarehouse(config, db_path=args.db_path)
    try:
        constituent_rows = warehouse.query(
            """
            SELECT constituent AS ticker, weight_rank, weight_pct
            FROM gold_index_constituents
            WHERE index_etf = ? AND is_latest_snapshot = 1
            ORDER BY weight_rank, constituent
            """,
            (args.index_etf.upper(),),
        )
        latest_price_rows = warehouse.query(
            """
            SELECT
                substr(series_id, 1, instr(series_id, ':') - 1) AS ticker,
                MAX(observation_date) AS latest_price_date
            FROM silver_fred_observation
            WHERE source = 'tiingo' AND series_id LIKE '%:adjClose'
            GROUP BY ticker
            """
        )
        plan = plan_tiingo_constituent_pricing(
            constituent_rows,
            latest_price_rows,
            index_etf=args.index_etf,
            as_of_date=as_of,
            stale_days=args.stale_days,
            limit=args.max_symbols,
        )

        summary = {
            "index_etf": plan.index_etf,
            "as_of_date": plan.as_of_date,
            "stale_days": plan.stale_days,
            "total_constituents": plan.total_constituents,
            "already_fresh": plan.already_fresh,
            "skipped_unpriceable": list(plan.skipped_unpriceable),
            "candidates_total": len(plan.candidates),
            "batch_size": len(plan.batch),
            "batch": [c.__dict__ for c in plan.batch],
        }
        print(json.dumps(summary, indent=2))

        if args.dry_run or not plan.batch:
            return 0

        missing = missing_source_keys(config, ["tiingo"])
        if missing:
            attr = missing["tiingo"]
            env = _ENV_OVERRIDES.get(attr, attr.upper())
            print(
                f"ERROR: source 'tiingo' requires an API key. Set {env}, put "
                f"{attr} in the config file, or configure a secret scope.",
                file=sys.stderr,
            )
            return 2

        pipeline = FredPipeline(
            config, warehouse=warehouse, persist_audit=not args.no_audit
        )
        succeeded = 0
        failed = 0
        stopped_for_quota = False
        run_rows = []
        for spec in specs_for_tiingo_candidates(plan.batch):
            run = pipeline.run(
                [spec],
                manifest_path=f"dynamic:{plan.index_etf}:tiingo_constituents",
                triggered_by="cli-local-constituent-pricing",
                build_gold_layer=False,
            )
            run_rows.append(run.to_row())
            succeeded += run.series_succeeded
            failed += run.series_failed
            if _quota_limited(run):
                stopped_for_quota = True
                print(
                    f"Stopping after {spec.series_id}: Tiingo quota/rate limit hit.",
                    file=sys.stderr,
                )
                break

        result = {
            "series_attempted": succeeded + failed,
            "series_succeeded": succeeded,
            "series_failed": failed,
            "stopped_for_quota": stopped_for_quota,
            "runs": run_rows,
        }
        if args.rebuild_gold and succeeded:
            result["gold"] = warehouse.build_gold()
        print(json.dumps(result, default=str, indent=2))
        if failed and not succeeded:
            return 1
        return 0
    finally:
        warehouse.close()


def _cmd_ecb_assets(args: argparse.Namespace) -> int:
    """Run the dedicated spec011 ECB eligible-assets workflow."""
    from fred_pipeline.ecb_eligible_assets import (
        ECBEligibleAssetRepository,
        ECBEligibleAssetsPipeline,
        ECBMIDClient,
    )
    from fred_pipeline.io.warehouse_factory import (
        WarehouseConfig,
        WarehouseFactory,
        WarehouseInitError,
        load_warehouse_config,
    )

    config = PipelineConfig.resolve(
        environment=Environment(args.env), config_file=args.config
    )
    if args.action == "alert-drill":
        from fred_pipeline.governance.alerting_config import load_alerting_config
        from fred_pipeline.governance.ecb_alert_drill import run_ecb_alert_drill

        try:
            with ExitStack() as stack:
                alert_session = None
                smtp_routes = None
                if args.live_alert_delivery:
                    from fred_pipeline.governance.email_network import (
                        plan_alert_http,
                        plan_alert_smtp,
                    )

                    smtp_routes = plan_alert_smtp(config.environment.value)
                    if config.network.mode != "env":
                        alert_session = plan_alert_http(
                            config.network, config.environment.value
                        )
                        stack.callback(alert_session.close)
                report = run_ecb_alert_drill(
                    load_alerting_config(),
                    output_dir=args.output or "alerts/ecb-alert-drill",
                    live_delivery=args.live_alert_delivery,
                    environment=args.env,
                    http_client=alert_session,
                    smtp_routes=smtp_routes,
                )
        except (OSError, RuntimeError, ValueError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        print(json.dumps(report, default=str, indent=2))
        return 0
    if args.action == "inventory":
        from fred_pipeline.ecb_archive_inventory import (
            ECBArchiveInventoryClient,
            ECBArchiveInventoryError,
        )
        from fred_pipeline.ecb_asset_schema_registry import (
            ECBHistoricalSchemaError,
            load_schema_registry,
            validate_inventory_report,
        )

        if args.max_archive_mb <= 0:
            print("ERROR: --max-archive-mb must be greater than zero", file=sys.stderr)
            return 2
        inventory_client = ECBArchiveInventoryClient(
            timeout=config.request_timeout_seconds,
            max_retries=config.max_retries,
            max_archive_bytes=int(args.max_archive_mb * 1024 * 1024),
            rate_limit_per_minute=min(config.rate_limit_per_minute, 60),
        )
        try:
            report = inventory_client.inventory(
                from_year=args.from_year,
                to_year=args.to_year,
                deep=args.deep,
                include_snapshots=not args.summary_only,
            )
        except ECBArchiveInventoryError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
        try:
            registry = load_schema_registry(args.schema_registry)
            report["schema_registry_validation"] = validate_inventory_report(
                report, registry
            )
        except ECBHistoricalSchemaError as exc:
            report["schema_registry_validation"] = {
                "status": "failed",
                "registry_path": args.schema_registry,
                "error": str(exc),
            }
        rendered = json.dumps(report, default=str, indent=2)
        if args.output:
            output_path = Path(args.output)
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text(rendered + "\n", encoding="utf-8")
            print(
                json.dumps(
                    {
                        "output": str(output_path),
                        "summary": report["summary"],
                    },
                    indent=2,
                )
            )
        else:
            print(rendered)
        unhealthy = (
            report["summary"]["failed_year_count"]
            or report["summary"]["partial_year_count"]
            or report["schema_registry_validation"]["status"] != "valid"
        )
        return 1 if unhealthy else 0

    warehouse_config = load_warehouse_config(environment=config.environment.value)
    if args.local:
        warehouse_config = WarehouseConfig(
            primary_backend="local",
            backends={"local": {"db_path": args.db_path}},
            ecb_assets_authoritative_backend="local",
        )
    authoritative_backend = warehouse_config.ecb_assets_authoritative_backend
    if args.action in {"poll", "ingest-release", "backfill-promote"}:
        if authoritative_backend == "disabled":
            print(
                "ERROR: ECB eligible-assets writes are disabled by "
                "ecb_assets_authoritative_backend",
                file=sys.stderr,
            )
            return 2
    try:
        factory = WarehouseFactory(config, warehouse_config)
        warehouse = factory.build()
    except WarehouseInitError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    if warehouse is None:
        print("ERROR: ecb-assets requires a durable warehouse", file=sys.stderr)
        return 2
    if (
        args.action in {"poll", "ingest-release", "backfill-promote"}
        and factory.selected_backend_name != authoritative_backend
    ):
        warehouse.close()
        print(
            "ERROR: refusing ECB eligible-assets write: selected backend "
            f"{factory.selected_backend_name!r} is not the configured "
            f"authoritative backend {authoritative_backend!r}",
            file=sys.stderr,
        )
        return 2
    if args.action in {"poll", "ingest-release"} and not (
        hasattr(warehouse, "conn") and hasattr(warehouse, "_insert")
    ):
        warehouse.close()
        print(
            "ERROR: the configured authoritative backend "
            f"{authoritative_backend!r} has no forward ECB eligible-assets "
            "writer; local and postgres are currently supported",
            file=sys.stderr,
        )
        return 2

    if args.action == "backfill-promote":
        from fred_pipeline.ecb_archive_promotion import (
            ECBArchivePromotionError,
            ECBHistoricalPromoter,
        )
        from fred_pipeline.ecb_archive_delta import (
            ECBDeltaPromoter,
            ECBDeltaWriteError,
        )

        if not args.backfill_run_id:
            print("ERROR: backfill-promote requires --backfill-run-id", file=sys.stderr)
            warehouse.close()
            return 2
        try:
            promoter = (
                ECBDeltaPromoter(warehouse.spark, warehouse.config)
                if hasattr(warehouse, "spark")
                else ECBHistoricalPromoter(warehouse)
            )
            result = promoter.promote(
                args.backfill_run_id,
                acknowledge_quarantines=args.acknowledge_quarantines,
            )
            print(json.dumps(result, default=str, indent=2))
            return 0
        except (ECBArchivePromotionError, ECBDeltaWriteError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        finally:
            warehouse.close()

    if args.action == "backfill-stage":
        from fred_pipeline.ecb_archive_backfill import (
            ECBArchiveBackfillError,
            ECBArchiveSnapshotSource,
            ECBHistoricalStagingRebuilder,
        )
        from fred_pipeline.ecb_archive_inventory import (
            ECBArchiveInventoryClient,
            ECBArchiveInventoryError,
        )
        from fred_pipeline.ecb_asset_schema_registry import ECBHistoricalSchemaError
        from fred_pipeline.ecb_archive_delta import (
            ECBDeltaHistoricalStagingRebuilder,
            ECBDeltaWriteError,
        )

        today_utc = _dt.datetime.now(_dt.timezone.utc).date()
        to_year = args.to_year or today_utc.year
        requested_to = (
            today_utc - _dt.timedelta(days=1)
            if to_year == today_utc.year
            else _dt.date(to_year, 12, 31)
        )
        run_id = args.backfill_run_id or f"ecb-history-{args.from_year}-{to_year}"
        try:
            if args.max_archive_mb <= 0:
                raise ECBArchiveBackfillError(
                    "--max-archive-mb must be greater than zero"
                )
            archive_client = ECBArchiveInventoryClient(
                timeout=config.request_timeout_seconds,
                max_retries=config.max_retries,
                max_archive_bytes=int(args.max_archive_mb * 1024 * 1024),
                rate_limit_per_minute=min(config.rate_limit_per_minute, 60),
            )
            source = ECBArchiveSnapshotSource(
                archive_client,
                archive_dir=args.archive_dir,
            )
            rebuilder = (
                ECBDeltaHistoricalStagingRebuilder(
                    warehouse,
                    registry_path=args.schema_registry,
                )
                if hasattr(warehouse, "spark")
                else ECBHistoricalStagingRebuilder(
                    warehouse,
                    registry_path=args.schema_registry,
                )
            )
            result = rebuilder.rebuild(
                source.iter_snapshots(from_year=args.from_year, to_year=to_year),
                run_id=run_id,
                from_date=_dt.date(args.from_year, 1, 1),
                to_date=requested_to,
                restart=args.restart,
            )
            print(json.dumps(result, default=str, indent=2))
            return 0
        except (
            ECBArchiveBackfillError,
            ECBArchiveInventoryError,
            ECBHistoricalSchemaError,
            ECBDeltaWriteError,
            OSError,
        ) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        finally:
            warehouse.close()

    network_stack = ExitStack()
    alert_session = None
    smtp_routes = None
    poll_alert_attempted = False

    def notify_poll(results, _status, error):
        nonlocal poll_alert_attempted
        poll_alert_attempted = True
        return _send_ecb_assets_health_alert(
            config,
            warehouse,
            action="poll",
            results=results,
            error=error,
            http_client=alert_session,
            smtp_routes=smtp_routes,
        )

    try:
        session = None
        if args.action in {"poll", "ingest-release", "verify"}:
            from fred_pipeline.governance.email_network import plan_alert_smtp

            smtp_routes = plan_alert_smtp(config.environment.value)
        if (
            args.action in {"poll", "ingest-release", "verify"}
            and config.network.mode != "env"
        ):
            from fred_pipeline.governance.email_network import plan_alert_http

            alert_session = plan_alert_http(config.network, config.environment.value)
            network_stack.callback(alert_session.close)
        if args.action == "poll" and config.network.mode != "env":
            from fred_pipeline.network import RunSessions, select_route

            route = select_route(
                config.network,
                f"{config.ecb_mid_base_url.rstrip('/')}/rss/mid.xml",
                label="ECB MID",
                headers={"Accept": "application/xml, application/rss+xml, */*"},
            )
            session = RunSessions(route)
            network_stack.callback(session.close)
        client = ECBMIDClient(
            base_url=config.ecb_mid_base_url,
            timeout=config.request_timeout_seconds,
            max_retries=config.max_retries,
            rate_limit_per_minute=min(config.rate_limit_per_minute, 60),
            session=session,
        )
        pipeline = (
            ECBEligibleAssetsPipeline(warehouse, client=client)
            if args.action != "poll"
            else None
        )
        repository = ECBEligibleAssetRepository(warehouse)
        if args.action == "poll":
            from fred_pipeline.ecb_execution import execute_ecb_poll

            report = execute_ecb_poll(
                config,
                warehouse=warehouse,
                selected_backend=factory.selected_backend_name,
                authoritative_backend=authoritative_backend,
                allow_gap=args.allow_gap,
                client=client,
                notify=notify_poll,
            )
            result: object = list(report.releases)
        elif args.action == "ingest-release":
            if not args.release_url:
                print("ERROR: ingest-release requires --release-url", file=sys.stderr)
                return 2
            result = pipeline.ingest_release(
                args.release_url, allow_gap=args.allow_gap
            ).to_dict()
        elif args.action == "verify":
            if not args.release_id:
                print("ERROR: verify requires --release-id", file=sys.stderr)
                return 2
            result = pipeline.verify(args.release_id)
        elif args.action == "as-of":
            if not args.as_of:
                print("ERROR: as-of requires --as-of TIMESTAMP", file=sys.stderr)
                return 2
            rows = repository.as_of(args.as_of)
            if args.asset_key:
                key = args.asset_key.strip().upper()
                rows = [row for row in rows if row["asset_key"] == key]
            result = rows[: args.limit] if args.limit else rows
        else:
            result = repository.status()
        print(json.dumps(result, default=str, indent=2))
        if args.action in {"poll", "ingest-release", "verify"} and not (
            args.action == "poll" and poll_alert_attempted
        ):
            if isinstance(result, list):
                alert_rows: list[dict[str, Any]] = [
                    row for row in result if isinstance(row, dict)
                ]
            elif isinstance(result, dict):
                alert_rows = [result]
            else:
                alert_rows = []
            _send_ecb_assets_health_alert(
                config,
                warehouse,
                action=args.action,
                results=alert_rows,
                http_client=alert_session,
                smtp_routes=smtp_routes,
            )
        return 0
    except Exception as exc:  # noqa: BLE001 - CLI reports source/quarantine errors
        if args.action in {"poll", "ingest-release", "verify"} and not (
            args.action == "poll" and poll_alert_attempted
        ):
            _send_ecb_assets_health_alert(
                config,
                warehouse,
                action=args.action,
                error=str(exc),
                http_client=alert_session,
                smtp_routes=smtp_routes,
            )
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        try:
            network_stack.close()
        finally:
            warehouse.close()


def _cmd_alerts(args: argparse.Namespace) -> int:
    import os

    from fred_pipeline.governance.alerting_config import (
        AlertingConfig,
        AlertingConfigError,
        _validate_emails,
        load_alerting_config,
    )
    from fred_pipeline.governance.email_network import (
        GRAPH_URL,
        IDENTITY_URL,
        plan_profile_http,
    )
    from fred_pipeline.governance.email_oauth import (
        check_cached_account,
        delegated_token,
    )
    from fred_pipeline.governance.email_transport import (
        EmailMessageSpec,
        EmailSendError,
        SmtpEmailTransport,
    )
    from fred_pipeline.network import (
        NetworkConfigError,
        NetworkPreflightError,
        RunSessions,
        select_route,
    )

    try:
        config = load_alerting_config(args.alerting_file)
        if args.profile not in config.profiles:
            raise AlertingConfigError("--profile must name a configured profile")
        profile = config.profiles[args.profile]
        transport = profile.transport
        delegated = (
            transport.kind == "microsoft_graph" and transport.auth == "delegated"
        ) or (
            transport.kind in {"smtp", "outlook_smtp", "outlook_com_smtp"}
            and transport.smtp_auth == "oauth2"
        )
        if args.action == "auth" and not delegated:
            raise AlertingConfigError("alerts auth requires a delegated OAuth profile")
        if args.action != "test" and (args.send or args.to):
            raise AlertingConfigError("--send and --to are only valid with alerts test")
        recipients = _validate_emails(args.to, where="--to") if args.to else ()
        if args.action == "test" and len(recipients) != 1:
            raise AlertingConfigError("alerts test requires one explicit --to address")
        pipeline_config = PipelineConfig.resolve(
            environment=Environment(args.env), config_file=args.config
        )
    except (AlertingConfigError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    if args.action == "test" and not args.send:
        print(
            json.dumps(
                {
                    "status": "previewed",
                    "profile": args.profile,
                    "to": recipients[0],
                    "transport": transport.kind,
                }
            )
        )
        return 0
    if not config.enabled:
        print(
            "ERROR: alerting is disabled; enable it before connecting or sending",
            file=sys.stderr,
        )
        return 1
    try:
        with ExitStack() as stack:
            session = None
            if args.action == "auth":
                if pipeline_config.network.mode != "env":
                    route = select_route(
                        pipeline_config.network,
                        IDENTITY_URL,
                        label="Microsoft identity",
                    )
                    session = RunSessions(route)
                    stack.callback(session.close)
                delegated_token(
                    transport,
                    profile.from_address,
                    http_client=session,
                    interactive=True,
                )
                print(f"Authorized profile {args.profile!r} for {profile.from_address}")
                return 0
            if (
                transport.kind in {"smtp", "outlook_smtp", "outlook_com_smtp"}
                and transport.smtp_auth == "password"
                and not transport.resolve_secret()
            ):
                raise EmailSendError(
                    f"SMTP password environment variable {transport.password_env!r} is empty"
                )
            if (
                transport.kind == "microsoft_graph"
                and not delegated
                and not transport.resolve_secret()
            ):
                raise EmailSendError(
                    f"Graph secret environment variable {transport.client_secret_env!r} is empty"
                )
            if delegated:
                path = os.environ.get(transport.token_cache_path_env, "")
                if not path or not Path(path).is_file():
                    raise EmailSendError("OAuth cache is unavailable; run alerts auth")
                check_cached_account(transport, profile.from_address)
            smtp_routes = {}
            if (
                transport.kind in {"smtp", "outlook_smtp", "outlook_com_smtp"}
                and transport.network is not None
            ):
                from fred_pipeline.governance.smtp_network import plan_smtp_route

                smtp_routes[transport] = plan_smtp_route(transport)
            if pipeline_config.network.mode != "env":
                session = plan_profile_http(pipeline_config.network, transport)
                stack.callback(session.close)
            elif args.action == "check" and (
                transport.kind == "microsoft_graph" or delegated
            ):
                import requests

                targets = [IDENTITY_URL] + (
                    [GRAPH_URL] if transport.kind == "microsoft_graph" else []
                )
                for url in targets:
                    try:
                        response = requests.head(
                            url,
                            timeout=transport.timeout_seconds,
                            allow_redirects=False,
                        )
                        try:
                            if response.status_code == 407:
                                raise EmailSendError(
                                    "HTTP proxy requires authentication"
                                )
                        finally:
                            response.close()
                    except requests.RequestException as exc:
                        raise EmailSendError(
                            f"HTTP readiness check failed ({type(exc).__name__})"
                        ) from None
            if args.action == "check":
                if (
                    transport.kind in {"smtp", "outlook_smtp", "outlook_com_smtp"}
                    and transport.network is None
                ):
                    SmtpEmailTransport(
                        transport, http_client=session
                    ).check_connection()
                print(json.dumps({"status": "ready", "profile": args.profile}))
                return 0
            message = EmailMessageSpec(
                subject="[FRED] Test alert",
                text_body="Test alert from FRED pipeline.",
                html_body="<p>Test alert from FRED pipeline.</p>",
                to=recipients,
                from_address=profile.from_address,
                from_name=profile.from_name,
            )
            single = AlertingConfig(
                enabled=True,
                from_address=profile.from_address,
                from_name=profile.from_name,
                transport=transport,
            )
            from dataclasses import asdict, replace
            from fred_pipeline.governance.email_delivery import (
                deliver_message,
                new_delivery,
            )

            initial = replace(new_delivery(config), profile_id=args.profile)
            result = deliver_message(
                message,
                single,
                "",
                http_client=session,
                smtp_routes=smtp_routes,
                result=initial,
            )
            print(json.dumps({**asdict(result), "to": recipients[0]}))
            if not result.handled:
                return 1
        return 0
    except (EmailSendError, NetworkPreflightError, NetworkConfigError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2 if isinstance(exc, NetworkConfigError) else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="fred_pipeline", description=__doc__)
    parser.add_argument(
        "-v", "--verbose", action="store_true", help="enable debug logging"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    alerts = sub.add_parser("alerts", help="check, authorize, or test email alerts")
    alerts.add_argument("action", choices=["auth", "check", "test"])
    alerts.add_argument("--profile", required=True)
    alerts.add_argument("--alerting-file", default=None)
    alerts.add_argument("--config", default=None)
    alerts.add_argument("--env", choices=[e.value for e in Environment], default="dev")
    alerts.add_argument("--to", default=None, help="explicit test recipient")
    alerts.add_argument("--send", action="store_true", help="send the test message")
    alerts.set_defaults(func=_cmd_alerts)

    v = sub.add_parser("validate", help="validate manifests only")
    v.add_argument("--manifests", default="manifests")
    v.add_argument(
        "--commercial",
        action="store_true",
        help="fail if any active source's license doesn't clear commercial "
        "use (see config/data_licensing.yml)",
    )
    v.add_argument(
        "--licensing-review",
        action="store_true",
        help="fail if any active source permits redistribution but nobody has "
        "verified its terms (review_status != verified). Run this before "
        "publishing anything derived from the data outside the org.",
    )
    v.set_defaults(func=_cmd_validate)

    r = sub.add_parser("run", help="run the pipeline")
    r.add_argument(
        "--performance-dir",
        default=None,
        help="run JSON/HTML and span journal directory (default: FRED_PERFORMANCE_DIR or data/performance)",
    )
    r.add_argument(
        "--performance-detail",
        action="store_true",
        help="retain individual HTTP attempts and queue/wait spans as well as aggregates",
    )
    r.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    r.add_argument("--manifests", default="manifests")
    r.add_argument(
        "--config",
        default=None,
        help="path to a YAML config file "
        "(default: $FRED_CONFIG_FILE or config/config.yaml)",
    )
    r.add_argument(
        "--dry-run",
        action="store_true",
        help="extract + validate in memory, no writes (no Spark, no local db)",
    )
    r.add_argument(
        "--local",
        action="store_true",
        help="persist to a local SQLite file instead of Databricks/Delta",
    )
    r.add_argument(
        "--db-path",
        default="fred_local.db",
        help="SQLite file path for --local runs (default: fred_local.db)",
    )
    r.add_argument(
        "--series",
        default=None,
        help="comma-separated series ids to run (default: all active)",
    )
    r.add_argument(
        "--full",
        action="store_true",
        help="force a full re-pull, ignoring the restate watermark",
    )
    r.add_argument(
        "--skip-not-due",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "skip extracting a series if it isn't due yet per its "
            "expected_update_frequency (spec007; default on since "
            "2026-09-14 -- real timing showed ~59%% wall-clock savings on "
            "a sample, concentrated in monthly/quarterly/annual series). "
            "Pass --no-skip-not-due to attempt every series regardless of "
            "due-date. --full always bypasses this."
        ),
    )
    r.add_argument(
        "--refresh-fomc-calendar",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "before Gold, fetch the Fed's FOMC calendar and add newly "
            "published meetings to config/fomc.yml (default on; spec008). "
            "Use --no-refresh-fomc-calendar to skip the fetch. Any failure is "
            "logged and the calendar already on disk is used unchanged; "
            "additions are written to the file but NOT committed. The "
            "calendar health check itself always runs and needs no flag."
        ),
    )
    r.add_argument(
        "--no-gold",
        action="store_true",
        help="skip the Gold refresh after extracting/writing Silver",
    )
    r.add_argument(
        "--ecb-assets",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "also poll signed ECB eligible-assets releases after the macro "
            "pipeline (opt-in; skipped for --dry-run). By default run "
            "ecb-assets poll as an independent job"
        ),
    )
    r.add_argument(
        "--source",
        default=None,
        help="comma-separated source names to include, e.g. fred,stooq",
    )
    r.add_argument(
        "--exclude-source",
        default=None,
        help="comma-separated source names to skip, e.g. tiingo",
    )
    r.add_argument(
        "--extract-workers",
        type=int,
        default=None,
        help="override concurrent extraction workers for this run",
    )
    r.add_argument(
        "--rate-limit-per-minute",
        type=int,
        default=None,
        help="override FRED aggregate request rate for this run",
    )
    r.add_argument(
        "--source-workers",
        default=None,
        help="per-source worker overrides, e.g. fred=16,tiingo=1",
    )
    r.add_argument(
        "--source-rate-limits",
        default=None,
        help="per-source request-rate overrides, e.g. fred=60,tiingo=5",
    )
    r.set_defaults(func=_cmd_run)

    g = sub.add_parser(
        "gold",
        help="rebuild Gold from already persisted Bronze/Silver data",
    )
    g.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    g.add_argument(
        "--config",
        default=None,
        help="path to a YAML config file "
        "(default: $FRED_CONFIG_FILE or config/config.yaml)",
    )
    g.add_argument("--local", action="store_true", help="use a local SQLite backend")
    g.add_argument("--db-path", default="fred_local.db")
    g.add_argument(
        "--full",
        action="store_true",
        help="force a full rebuild of every incremental-capable Gold table, "
        "ignoring per-entity checkpoints (spec003 Phase 3); mirrors `run "
        "--full`. Local backend only -- a no-op elsewhere, since other "
        "backends always fully rebuild.",
    )
    g.add_argument(
        "--benchmark-as-of",
        type=_dt.date.fromisoformat,
        default=None,
        help="benchmark board cutoff date YYYY-MM-DD (default: today in New York)",
    )
    g.set_defaults(func=_cmd_gold)

    pc = sub.add_parser(
        "price-constituents",
        help=(
            "derive Tiingo pricing batches from latest ETF constituents "
            "and pull only missing/stale tickers"
        ),
    )
    pc.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    pc.add_argument(
        "--config",
        default=None,
        help="path to a YAML config file "
        "(default: $FRED_CONFIG_FILE or config/config.yaml)",
    )
    pc.add_argument("--db-path", default="fred_local.db")
    pc.add_argument("--index-etf", default="IVV")
    pc.add_argument("--as-of-date", default=None, help="YYYY-MM-DD; default today")
    pc.add_argument("--stale-days", type=int, default=7)
    pc.add_argument("--max-symbols", type=int, default=25)
    pc.add_argument("--workers", type=int, default=1)
    pc.add_argument("--rate-limit-per-minute", type=int, default=5)
    pc.add_argument("--dry-run", action="store_true")
    pc.add_argument(
        "--rebuild-gold",
        action="store_true",
        help="rebuild Gold after successful constituent price pulls",
    )
    pc.add_argument(
        "--no-audit",
        action="store_true",
        help="skip audit persistence for the per-symbol dynamic runs",
    )
    pc.set_defaults(func=_cmd_price_constituents)

    d = sub.add_parser(
        "discover",
        help="generate a manifest from a FRED category / release / search",
    )
    d.add_argument(
        "--name",
        required=True,
        help="manifest name + category label for the generated series",
    )
    src = d.add_mutually_exclusive_group(required=True)
    src.add_argument("--category-id", type=int, help="FRED category id")
    src.add_argument("--release-id", type=int, help="FRED release id")
    src.add_argument("--search", help="full-text search string")
    d.add_argument(
        "--out",
        default=None,
        help="output YAML path (omit or use --dry-run to print instead)",
    )
    d.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    d.add_argument("--config", default=None, help="YAML config path for the API key")
    d.add_argument(
        "--manifests",
        default="manifests",
        help="existing manifests dir to dedupe against (default: manifests)",
    )
    d.add_argument(
        "--frequencies",
        default=None,
        help="comma-separated frequency filter, e.g. 'd,m,q'",
    )
    d.add_argument(
        "--max", type=int, default=100, help="max series to keep (default: 100)"
    )
    d.add_argument(
        "--min-popularity",
        type=float,
        default=0.0,
        help="drop series below this FRED popularity (0-100)",
    )
    d.add_argument(
        "--include-discontinued",
        action="store_true",
        help="keep series whose title is marked DISCONTINUED",
    )
    d.add_argument(
        "--include-existing",
        action="store_true",
        help="do not dedupe against series already in --manifests",
    )
    d.add_argument("--description", default=None, help="manifest description")
    d.add_argument("--dry-run", action="store_true", help="print instead of writing")
    d.set_defaults(func=_cmd_discover)

    de = sub.add_parser(
        "discover-ecb",
        help="inspect ECB SDMX metadata and generate candidate manifests",
    )
    de.add_argument("--list-flows", action="store_true", help="list ECB dataflows")
    de.add_argument(
        "--flow",
        default=None,
        help="ECB dataflow id to inspect or expand, e.g. EXR",
    )
    de.add_argument(
        "--agency",
        default=None,
        help="override dataflow agency id; defaults to the listed ECB agency",
    )
    de.add_argument(
        "--version",
        default=None,
        help="override dataflow version; defaults to the listed ECB version",
    )
    de.add_argument(
        "--inspect",
        action="store_true",
        help="inspect one --flow's ordered dimensions and code lists",
    )
    de.add_argument(
        "--search",
        default=None,
        help="case-insensitive filter on flow id/name/description",
    )
    de.add_argument(
        "--max",
        type=int,
        default=100,
        help="maximum dataflows or generated candidates to print/write",
    )
    de.add_argument(
        "--sample-codes",
        type=int,
        default=8,
        help="codes to show per dimension when inspecting a flow",
    )
    de.add_argument(
        "--dimension",
        action="append",
        default=[],
        help="dimension filter KEY=VALUE[,VALUE]; repeatable",
    )
    de.add_argument(
        "--frequency",
        default=None,
        help="manifest frequency filter, e.g. d,m,q,a",
    )
    de.add_argument(
        "--include-code",
        action="append",
        default=[],
        help="keep only codes whose id/name contains this text; repeatable",
    )
    de.add_argument(
        "--exclude-code",
        action="append",
        default=[],
        help="drop codes whose id/name contains this text; repeatable",
    )
    de.add_argument(
        "--max-cartesian",
        type=int,
        default=10000,
        help="refuse candidate expansion above this count unless --force is set",
    )
    de.add_argument(
        "--force",
        action="store_true",
        help="allow candidate expansion above --max-cartesian",
    )
    de.add_argument(
        "--include-existing",
        action="store_true",
        help="do not dedupe against series already in --manifests",
    )
    de.add_argument(
        "--manifests",
        default="manifests",
        help="manifest directory used for duplicate exclusion",
    )
    de.add_argument("--name", default=None, help="generated manifest name")
    de.add_argument("--category", default=None, help="generated manifest category")
    de.add_argument(
        "--description", default=None, help="generated manifest description"
    )
    de.add_argument("--dry-run", action="store_true", help="print instead of writing")
    de.add_argument("--out", default=None, help="path for generated manifest YAML")
    de.add_argument(
        "--json", action="store_true", help="print machine-readable metadata"
    )
    de.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    de.add_argument(
        "--config",
        default=None,
        help="YAML config path for ECB_BASE_URL/proxy overrides",
    )
    de.set_defaults(func=_cmd_discover_ecb)

    db_ = sub.add_parser(
        "discover-bls",
        help="inspect BLS survey flat-file catalogs and generate candidate manifests",
    )
    db_.add_argument("--list-surveys", action="store_true", help="list BLS surveys")
    db_.add_argument(
        "--survey",
        default=None,
        help="BLS survey abbreviation to inspect or expand, e.g. CU, CE, LN",
    )
    db_.add_argument(
        "--inspect",
        action="store_true",
        help="inspect one --survey's flat-file columns and value samples",
    )
    db_.add_argument(
        "--search",
        default=None,
        help="case-insensitive filter on survey name, or on series id/title",
    )
    db_.add_argument(
        "--max",
        type=int,
        default=100,
        help="maximum surveys or generated candidates to print/write",
    )
    db_.add_argument(
        "--sample-values",
        type=int,
        default=8,
        help="distinct sample values to show per column when inspecting",
    )
    db_.add_argument(
        "--column",
        action="append",
        default=[],
        help="flat-file column filter COLUMN=VALUE[,VALUE]; repeatable",
    )
    db_.add_argument(
        "--frequency",
        default=None,
        help=(
            "manifest frequency for generated candidates (d/w/m/q/sa/a) -- "
            "required; BLS flat files don't self-describe this the way ECB's "
            "SDMX FREQ dimension does"
        ),
    )
    db_.add_argument(
        "--include-existing",
        action="store_true",
        help="do not dedupe against series already in --manifests",
    )
    db_.add_argument(
        "--manifests",
        default="manifests",
        help="manifest directory used for duplicate exclusion",
    )
    db_.add_argument("--name", default=None, help="generated manifest name")
    db_.add_argument("--category", default=None, help="generated manifest category")
    db_.add_argument(
        "--description", default=None, help="generated manifest description"
    )
    db_.add_argument("--dry-run", action="store_true", help="print instead of writing")
    db_.add_argument("--out", default=None, help="path for generated manifest YAML")
    db_.add_argument(
        "--json", action="store_true", help="print machine-readable metadata"
    )
    db_.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    db_.add_argument(
        "--config",
        default=None,
        help="YAML config path for BLS_USER_AGENT overrides",
    )
    db_.set_defaults(func=_cmd_discover_bls)

    rc = sub.add_parser(
        "reconcile",
        help="FRED metadata drift/lifecycle + all-source staleness check",
    )
    rc.add_argument("--manifests", default="manifests")
    rc.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    rc.add_argument("--config", default=None, help="YAML config path for the API key")
    rc.add_argument(
        "--series",
        default=None,
        help="comma-separated series ids to reconcile (default: all)",
    )
    rc.add_argument(
        "--local",
        action="store_true",
        help="persist lifecycle/drift to a local SQLite file",
    )
    rc.add_argument("--db-path", default="fred_local.db")
    rc.add_argument(
        "--no-persist",
        action="store_true",
        help="report only; do not write to any backend",
    )
    rc.add_argument(
        "--fail-on-drift",
        action="store_true",
        help="exit non-zero if any error-level drift is found (for CI)",
    )
    rc.set_defaults(func=_cmd_reconcile)

    bf = sub.add_parser(
        "backfill",
        help="generate point-in-time Gold snapshots over a date range",
    )
    bf.add_argument(
        "--db-path",
        default="fred_local.db",
        help="SQLite source database containing Silver data (default: fred_local.db)",
    )
    bf.add_argument(
        "--backfill-db",
        default="fred_backfill.db",
        help="SQLite output database for pit_* tables (default: fred_backfill.db)",
    )
    bf.add_argument(
        "--from",
        dest="from_date",
        required=True,
        metavar="DATE",
        help="start date for snapshots (YYYY-MM-DD)",
    )
    bf.add_argument(
        "--to",
        dest="to_date",
        required=True,
        metavar="DATE",
        help="end date for snapshots (YYYY-MM-DD)",
    )
    bf.add_argument(
        "--step",
        default="monthly",
        choices=["monthly", "weekly", "daily"],
        help="snapshot cadence: monthly (month-end), weekly (Sunday), daily "
        "(default: monthly)",
    )
    bf.add_argument(
        "--tables",
        default=None,
        help=(
            "comma-separated subset of tables to build "
            "(default: all). Valid names: feature_transforms, ml_feature_matrix, "
            "macro_factor_scores, macro_factor_loadings, macro_anomaly_scores, "
            "macro_regime_daily, recession_probability_daily"
        ),
    )
    bf.add_argument(
        "--no-resume",
        action="store_true",
        help="recompute already-finished snapshot dates instead of skipping them",
    )
    bf.set_defaults(func=_cmd_backfill)

    rp = sub.add_parser(
        "replay",
        help="rebuild Silver/Gold from archived Bronze payloads (no FRED calls)",
    )
    rp.add_argument("--manifests", default="manifests")
    rp.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    rp.add_argument("--config", default=None)
    rp.add_argument(
        "--series",
        default=None,
        help="comma-separated series ids to replay (default: all)",
    )
    rp.add_argument("--local", action="store_true", help="use a local SQLite backend")
    rp.add_argument("--db-path", default="fred_local.db")
    rp.add_argument(
        "--no-gold",
        action="store_true",
        help="rebuild Silver only, skip the Gold refresh",
    )
    rp.set_defaults(func=_cmd_replay)

    ea = sub.add_parser(
        "ecb-assets",
        help="ingest/query the point-in-time ECB eligible marketable-assets list",
    )
    ea.add_argument(
        "action",
        choices=[
            "poll",
            "ingest-release",
            "verify",
            "status",
            "as-of",
            "inventory",
            "alert-drill",
            "backfill-stage",
            "backfill-promote",
        ],
    )
    ea.add_argument("--env", default="dev", choices=[e.value for e in Environment])
    ea.add_argument("--config", default=None)
    ea.add_argument("--local", action="store_true", help="use SQLite")
    ea.add_argument("--db-path", default="fred_local.db")
    ea.add_argument("--release-url", default=None)
    ea.add_argument("--release-id", default=None)
    ea.add_argument("--as-of", default=None, help="ISO-8601 UTC cutoff")
    ea.add_argument("--asset-key", default=None, help="optional ISIN:/OTHER: key")
    ea.add_argument("--limit", type=int, default=100)
    ea.add_argument(
        "--from-year",
        type=int,
        default=2010,
        help="first annual archive to inventory (default: 2010)",
    )
    ea.add_argument(
        "--to-year",
        type=int,
        default=None,
        help="last annual archive to inventory (default: current year)",
    )
    ea.add_argument(
        "--deep",
        action="store_true",
        help="fully decompress every snapshot to count records",
    )
    ea.add_argument(
        "--summary-only",
        action="store_true",
        help="omit per-snapshot rows while retaining schema and gap summaries",
    )
    ea.add_argument(
        "--output",
        default=None,
        help="inventory JSON path, or alert-drill root output directory",
    )
    ea.add_argument(
        "--live-alert-delivery",
        action="store_true",
        help="for alert-drill only: send four real messages through the "
        "configured SMTP/Graph transport",
    )
    ea.add_argument(
        "--max-archive-mb",
        type=float,
        default=1024.0,
        help="compressed size safety limit for one annual ZIP (default: 1024)",
    )
    ea.add_argument(
        "--schema-registry",
        default="config/ecb_eligible_asset_schemas.yml",
        help="reviewed historical schema registry used to validate inventory output",
    )
    ea.add_argument(
        "--archive-dir",
        default=None,
        help="optional cache for annual ZIPs/current-year daily files",
    )
    ea.add_argument(
        "--backfill-run-id",
        default=None,
        help="stable staging run id used for resume (default: derived from years)",
    )
    ea.add_argument(
        "--acknowledge-quarantines",
        type=int,
        default=None,
        help="exact quarantined-release count explicitly accepted for promotion",
    )
    ea.add_argument(
        "--restart",
        action="store_true",
        help="delete and rebuild only the selected staging run",
    )
    ea.add_argument(
        "--allow-gap",
        action="store_true",
        help="accept a full snapshot when its daily update cannot reconcile; "
        "marks coverage gapped and derives the net diff",
    )
    ea.set_defaults(func=_cmd_ecb_assets)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    return args.func(args)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
