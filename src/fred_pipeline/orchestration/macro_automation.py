"""Stopped-by-default daily macro follow-ups for the development warehouse."""

from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunRequest,
    SkipReason,
    run_status_sensor,
)

MARKER = "macro/macro-scheduled"
FOLLOWUP = "macro/macro-followup"
FUNDING_SERIES = [
    "SOFR",
    "EFFR",
    "WRESBAL",
    "RRPONTSYD",
    "IORB",
    "TGCRRATE",
    "WALCL",
    "WTREGEN",
    "OBFR",
]


def _request(run, stage, environment="dev", backend="postgres", series=FUNDING_SERIES):
    if stage == "reconcile":
        return RunRequest(
            run_key=f"reconcile-{run.run_id}",
            run_config={
                "environment": environment,
                "backend": backend,
                "series": series,
                "persist": True,
                "fail_on_warning": False,
            },
            tags={FOLLOWUP: "reconcile", "macro/macro-run": run.run_id},
        )
    return RunRequest(
        run_key=f"health-{run.run_id}",
        run_config={
            "environment": environment,
            "backend": backend,
            "series": series,
            "required_gold_relations": [
                "gold_fred_latest_observation",
                "gold_funding_tape_daily",
                "gold_market_calendar",
                "gold_funding_stress_daily",
            ],
        },
        tags={FOLLOWUP: "health", "macro/source-run": run.run_id},
    )


def build_macro_sensors(
    jobs, environment="dev", backend="postgres", series=FUNDING_SERIES
):
    @run_status_sensor(
        run_status=DagsterRunStatus.SUCCESS,
        name="macro_success_to_reconciliation",
        monitored_jobs=[jobs["macro_pipeline_job"]],
        request_job=jobs["metadata_reconciliation_job"],
        default_status=DefaultSensorStatus.STOPPED,
    )
    def macro_success_to_reconciliation(context):
        run = context.dagster_run
        if run.tags.get(MARKER) != "true":
            return SkipReason("Only scheduled macro runs start follow-up")
        return _request(run, "reconcile", environment, backend, series)

    @run_status_sensor(
        run_status=DagsterRunStatus.FAILURE,
        name="macro_failure_to_health",
        monitored_jobs=[jobs["macro_pipeline_job"]],
        request_job=jobs["warehouse_health_job"],
        default_status=DefaultSensorStatus.STOPPED,
    )
    def macro_failure_to_health(context):
        run = context.dagster_run
        if run.tags.get(MARKER) != "true":
            return SkipReason("Only scheduled macro runs start follow-up")
        return _request(run, "health", environment, backend, series)

    sensors = [macro_success_to_reconciliation, macro_failure_to_health]
    for status, name in (
        (DagsterRunStatus.SUCCESS, "reconciliation_success_to_health"),
        (DagsterRunStatus.FAILURE, "reconciliation_failure_to_health"),
    ):

        def make_sensor(run_status, sensor_name):
            @run_status_sensor(
                run_status=run_status,
                name=sensor_name,
                monitored_jobs=[jobs["metadata_reconciliation_job"]],
                request_job=jobs["warehouse_health_job"],
                default_status=DefaultSensorStatus.STOPPED,
            )
            def sensor(context):
                run = context.dagster_run
                if run.tags.get(FOLLOWUP) != "reconcile":
                    return SkipReason(
                        "Only scheduled reconciliation runs start follow-up"
                    )
                return _request(run, "health", environment, backend, series)

            return sensor

        sensors.append(make_sensor(status, name))
    return sensors
