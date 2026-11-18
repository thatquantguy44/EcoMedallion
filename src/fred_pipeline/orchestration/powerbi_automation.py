"""Deterministic source-verified Gold → readiness → report run requests."""

import re

from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunRequest,
    SkipReason,
    run_status_sensor,
)
from fred_pipeline.powerbi_reports import REPORTS, job_name

sensors = []


def success_report(instance, run):
    if run is None or run.status != DagsterRunStatus.SUCCESS:
        return None
    for record in reversed(instance.all_logs(run.run_id)):
        event = record.dagster_event
        if event and event.event_type_value == "STEP_OUTPUT":
            value = event.event_specific_data.metadata.get("report")
            if value is not None and isinstance(getattr(value, "data", None), dict):
                return value.data
    return None


def gold_evidence(instance, run):
    if run is None or run.job_name not in ("macro_pipeline_job", "gold_rebuild_job"):
        return None
    data = success_report(instance, run)
    if (
        not data
        or data.get("backend") != "postgres"
        or data.get("gold_ready") is not True
    ):
        return None
    if not re.fullmatch(r"[a-f0-9]{64}", data.get("warehouse_fingerprint") or ""):
        return None
    if run.job_name == "macro_pipeline_job" and (
        run.run_config.get("dry_run", False)
        or not run.run_config.get("build_gold", True)
        or data.get("stages", {}).get("gold") != "succeeded"
    ):
        return None
    return data


def gold_requests(instance, run):
    evidence = gold_evidence(instance, run)
    if not evidence:
        return []
    return [
        RunRequest(
            run_key="gold-" + run.run_id,
            job_name="powerbi_readiness_job",
            run_config={
                "source_gold_run_id": run.run_id,
                "source_fingerprint": evidence["warehouse_fingerprint"],
            },
            tags={"powerbi/source_gold_run_id": run.run_id},
        )
    ]


def readiness_requests(instance, run):
    if run is None or run.job_name != "powerbi_readiness_job":
        return []
    data = success_report(instance, run)
    if (
        not data
        or data.get("ready") is not True
        or set(data.get("ready_reports", [])) != set(REPORTS)
    ):
        return []
    source_id = data.get("source_gold_run_id")
    if not source_id:
        return []
    source = gold_evidence(instance, instance.get_run_by_id(source_id))
    if not source or source["warehouse_fingerprint"] != data.get(
        "warehouse_fingerprint"
    ):
        return []
    if data.get("suite_id") != run.run_id:
        return []
    return [
        RunRequest(
            job_name=job_name(report_id),
            run_key=run.run_id + "-" + report_id,
            run_config={
                "source_gold_run_id": source_id,
                "source_fingerprint": source["warehouse_fingerprint"],
                "validation_run_id": data["suite_id"],
            },
            tags={
                "powerbi/source_gold_run_id": source_id,
                "powerbi/validation_run_id": data["suite_id"],
            },
        )
        for report_id in REPORTS
    ]


def build_sensors(jobs):
    global gold_to_powerbi_readiness, readiness_to_powerbi_exports, sensors

    @run_status_sensor(
        run_status=DagsterRunStatus.SUCCESS,
        name="gold_to_powerbi_readiness",
        monitored_jobs=[jobs["macro_pipeline_job"], jobs["gold_rebuild_job"]],
        request_job=jobs["powerbi_readiness_job"],
        default_status=DefaultSensorStatus.STOPPED,
    )
    def gold_to_powerbi_readiness(context):
        requests = gold_requests(context.instance, context.dagster_run)
        yield from requests or [
            SkipReason("No verified successful PostgreSQL Gold output")
        ]

    @run_status_sensor(
        run_status=DagsterRunStatus.SUCCESS,
        name="readiness_to_powerbi_exports",
        monitored_jobs=[jobs["powerbi_readiness_job"]],
        request_jobs=[jobs[job_name(r)] for r in REPORTS],
        default_status=DefaultSensorStatus.STOPPED,
    )
    def readiness_to_powerbi_exports(context):
        requests = readiness_requests(context.instance, context.dagster_run)
        yield from requests or [
            SkipReason("Readiness or source Gold lineage is incomplete")
        ]

    sensors = [gold_to_powerbi_readiness, readiness_to_powerbi_exports]
    return sensors
