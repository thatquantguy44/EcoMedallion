"""Load with ``dagster dev -m fred_pipeline.orchestration.definitions``.

Adding a job means adding its validated config, runtime method and registry row.
Import is intentionally inert: resources resolve protected settings at execution.
"""

from dataclasses import dataclass

from dagster import (
    AssetKey,
    AssetMaterialization,
    AssetObservation,
    ConfigMapping,
    Definitions,
    Failure,
    RetryPolicy,
    ScheduleDefinition,
    DefaultScheduleStatus,
    graph,
    op,
    resource,
    Output,
)

from fred_pipeline.orchestration.config import (
    MacroPipelineConfig,
    ECBEligibleAssetsConfig,
    ECBHealthConfig,
    WarehouseHealthConfig,
    GoldRebuildConfig,
    MetadataReconciliationConfig,
    FOMCRefreshConfig,
    PowerBIExportConfig,
    PowerBIReadinessConfig,
)

from fred_pipeline.orchestration.powerbi_automation import build_sensors
from fred_pipeline.orchestration.macro_automation import build_macro_sensors, MARKER
from fred_pipeline.powerbi_reports import REPORTS, job_name


@resource
def runtime_resource(_context):
    from fred_pipeline.job_runtime import JobRuntime

    return JobRuntime()


@dataclass(frozen=True)
class JobSpec:
    name: str
    config: type
    handler: str
    description: str
    pool: str | None = None
    report_id: str | None = None


JOB_SPECS = (
    JobSpec(
        "macro_pipeline_job",
        MacroPipelineConfig,
        "macro_pipeline",
        "Macro Bronze/Silver/Gold pipeline; refresh FOMC before Gold by default. ECB runs independently.",
        "warehouse_writer",
    ),
    JobSpec(
        "ecb_eligible_assets_job",
        ECBEligibleAssetsConfig,
        "ecb_eligible_assets",
        "Discover missed ECB releases and verify/ingest oldest-first; quarantine failures before advancing.",
        "ecb_writer",
    ),
    JobSpec(
        "ecb_eligible_assets_health_job",
        ECBHealthConfig,
        "ecb_eligible_assets_health",
        "Read-only ECB accepted-state and publication health.",
    ),
    JobSpec(
        "warehouse_health_job",
        WarehouseHealthConfig,
        "warehouse_health",
        "Read-only all-source freshness, capture, DQ and Gold evidence.",
    ),
    JobSpec(
        "gold_rebuild_job",
        GoldRebuildConfig,
        "gold_rebuild",
        "Rebuild Gold from stored inputs with offline FOMC validation.",
        "warehouse_writer",
    ),
    JobSpec(
        "metadata_reconciliation_job",
        MetadataReconciliationConfig,
        "metadata_reconciliation",
        "FRED catalog drift and all-source stored staleness.",
        "warehouse_writer",
    ),
    JobSpec(
        "fomc_refresh_job",
        FOMCRefreshConfig,
        "fomc_refresh",
        "Add newly published FOMC meetings and validate calendar runway.",
        "warehouse_writer",
    ),
)


JOB_SPECS += (
    JobSpec(
        "powerbi_readiness_job",
        PowerBIReadinessConfig,
        "powerbi_readiness",
        "Validate all ten report datasets before automatic publication.",
        "powerbi_export",
    ),
)

JOB_SPECS += tuple(
    JobSpec(
        job_name(report_id),
        PowerBIExportConfig,
        "powerbi_export",
        f"Export typed Parquet for {report_id} to every configured destination.",
        "powerbi_export",
        report_id,
    )
    for report_id in REPORTS
)


def build_job(spec: JobSpec):
    schema = spec.config.to_config_schema()
    op_name = spec.name.removesuffix("_job") if spec.report_id else spec.handler

    @op(
        name=op_name,
        config_schema=schema,
        required_resource_keys={"runtime"},
        pool=spec.pool,
        retry_policy=RetryPolicy(max_retries=0),
    )
    def execute(context):
        try:
            config = spec.config(**context.op_config)
            if (
                hasattr(config, "validation_run_id")
                and config.validation_run_id is None
            ):
                config = config.model_copy(update={"validation_run_id": context.run_id})
            if getattr(config, "source_gold_run_id", None):
                from fred_pipeline.orchestration.powerbi_automation import gold_evidence

                evidence = gold_evidence(
                    context.instance,
                    context.instance.get_run_by_id(config.source_gold_run_id),
                )
                if (
                    not evidence
                    or evidence["warehouse_fingerprint"] != config.source_fingerprint
                ):
                    raise ValueError("Source Gold evidence is missing or mismatched")
            handler = getattr(context.resources.runtime, spec.handler)
            report = (
                handler(config, spec.report_id) if spec.report_id else handler(config)
            )
        except Exception:
            # Provider exceptions can contain DSNs, tokens or signed URLs.
            raise Failure(
                description=f"{spec.name} failed during workload execution; inspect protected worker logs.",
                allow_retries=False,
            ) from None
        metadata = {
            "verdict": report.verdict,
            "report": report.details,
            "dagster_run_id": context.run_id,
        }
        key = AssetKey(report.asset_key or ("operations", spec.handler))
        for materialization in report.materializations:
            yield AssetMaterialization(asset_key=key, metadata=materialization)
        if not report.materializations:
            yield AssetObservation(asset_key=key, metadata=metadata)
        if report.verdict != "success":
            raise Failure(
                description=f"{spec.name} domain verdict: {report.verdict}",
                metadata=metadata,
                allow_retries=False,
            )
        yield Output(report.details, metadata=metadata)

    @graph(name=spec.name)
    def workload():
        execute()

    def map_config(cfg):
        validated = spec.config(**cfg).model_dump(exclude_none=True)
        return {"ops": {op_name: {"config": validated}}}

    return workload.to_job(
        resource_defs={"runtime": runtime_resource},
        description=spec.description,
        config=ConfigMapping(config_schema=schema, config_fn=map_config),
        tags={"dagster/max_retries": "0"},
    )


JOBS = {spec.name: build_job(spec) for spec in JOB_SPECS}
macro_pipeline_job = JOBS["macro_pipeline_job"]
ecb_eligible_assets_job = JOBS["ecb_eligible_assets_job"]
ecb_eligible_assets_health_job = JOBS["ecb_eligible_assets_health_job"]
warehouse_health_job = JOBS["warehouse_health_job"]
gold_rebuild_job = JOBS["gold_rebuild_job"]
metadata_reconciliation_job = JOBS["metadata_reconciliation_job"]
fomc_refresh_job = JOBS["fomc_refresh_job"]

# Production activation and missed-tick recovery remain deployment gates.
ecb_schedules = [
    ScheduleDefinition(
        name=f"ecb_assets_{hour:02d}{minute:02d}",
        job=ecb_eligible_assets_job,
        cron_schedule=f"{minute} {hour} * * 1-5",
        execution_timezone="Europe/Berlin",
        default_status=DefaultScheduleStatus.STOPPED,
    )
    for hour, minute in ((17, 45), (18, 25), (21, 20))
]


# Defaults are stopped and reference the development PostgreSQL warehouse.
# A deployment can import build_definitions and select its own non-secret settings.
def build_definitions(
    *,
    cron="0 7 * * *",
    timezone="America/New_York",
    environment="dev",
    backend="postgres",
    series=None,
):
    from fred_pipeline.orchestration.macro_automation import FUNDING_SERIES

    chosen_series = list(FUNDING_SERIES if series is None else series)
    schedule = ScheduleDefinition(
        name="macro_daily",
        job=macro_pipeline_job,
        cron_schedule=cron,
        execution_timezone=timezone,
        run_config={
            "environment": environment,
            "backend": backend,
            "full": False,
            "skip_not_due": True,
            "build_gold": True,
            "refresh_fomc_calendar": True,
            "dry_run": False,
        },
        default_status=DefaultScheduleStatus.STOPPED,
        tags={MARKER: "true"},
    )
    return Definitions(
        jobs=list(JOBS.values()),
        schedules=[*ecb_schedules, schedule],
        sensors=[
            *build_sensors(JOBS),
            *build_macro_sensors(
                JOBS, environment=environment, backend=backend, series=chosen_series
            ),
        ],
    )


defs = build_definitions()
macro_daily_schedule = next(s for s in defs.schedules if s.name == "macro_daily")
