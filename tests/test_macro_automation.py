"""The scheduled macro run has one idempotent, isolated follow-up chain."""

import pytest

dagster = pytest.importorskip("dagster")
from fred_pipeline.orchestration.definitions import JOBS, build_definitions  # noqa: E402
from fred_pipeline.orchestration.macro_automation import (  # noqa: E402
    MARKER,
    FOLLOWUP,
    build_macro_sensors,
)


def test_followups_match_only_scheduled_runs_and_use_bound_config():
    from fred_pipeline.job_execution import JobReport

    class Runtime:
        def macro_pipeline(self, config):
            return JobReport("success", {})

        def metadata_reconciliation(self, config):
            return JobReport("success", {})

    sensors = {s.name: s for s in build_macro_sensors(JOBS)}
    assert all(
        s.default_status == dagster.DefaultSensorStatus.STOPPED
        for s in sensors.values()
    )
    with dagster.DagsterInstance.ephemeral() as instance:
        macro = JOBS["macro_pipeline_job"].execute_in_process(
            instance=instance, tags={MARKER: "true"}, resources={"runtime": Runtime()}
        )

        def context(sensor, result):
            return dagster.build_run_status_sensor_context(
                sensor.name,
                result.get_run_success_event(),
                instance,
                result.dagster_run,
            )

        sensor = sensors["macro_success_to_reconciliation"]
        reconcile = sensor(context(sensor, macro))
        assert reconcile.run_key == f"reconcile-{macro.run_id}"
        assert reconcile.run_config["persist"] is True
        assert reconcile.tags[FOLLOWUP] == "reconcile"
        dagster.validate_run_config(
            JOBS["metadata_reconciliation_job"], reconcile.run_config
        )
        recon = JOBS["metadata_reconciliation_job"].execute_in_process(
            instance=instance,
            run_config=reconcile.run_config,
            tags=reconcile.tags,
            resources={"runtime": Runtime()},
        )
        sensor = sensors["reconciliation_success_to_health"]
        health = sensor(context(sensor, recon))
        assert health.run_key == f"health-{recon.run_id}"
        assert set(health.run_config["required_gold_relations"]) == {
            "gold_fred_latest_observation",
            "gold_funding_tape_daily",
            "gold_market_calendar",
            "gold_funding_stress_daily",
        }
        dagster.validate_run_config(JOBS["warehouse_health_job"], health.run_config)
        manual = JOBS["macro_pipeline_job"].execute_in_process(
            instance=instance, resources={"runtime": Runtime()}
        )
        sensor = sensors["macro_success_to_reconciliation"]
        assert isinstance(sensor(context(sensor, manual)), dagster.SkipReason)


def test_custom_deployment_keeps_stopped_schedules_and_uses_local_configuration():
    defs = build_definitions(
        cron="30 9 * * 1-5", timezone="Europe/London", series=["SOFR"]
    )
    dagster.Definitions.validate_loadable(defs)
    schedule = next(s for s in defs.schedules if s.name == "macro_daily")
    assert schedule.cron_schedule == "30 9 * * 1-5"
    assert schedule.execution_timezone == "Europe/London"
    assert schedule.default_status == dagster.DefaultScheduleStatus.STOPPED


def test_failed_macro_and_reconciliation_still_request_health():
    from fred_pipeline.job_execution import JobReport

    class Failed:
        def macro_pipeline(self, config):
            return JobReport("failed", {})

        def metadata_reconciliation(self, config):
            return JobReport("failed", {})

    sensors = {s.name: s for s in build_macro_sensors(JOBS)}
    with dagster.DagsterInstance.ephemeral() as instance:
        for job, sensor_name, tags in (
            ("macro_pipeline_job", "macro_failure_to_health", {MARKER: "true"}),
            (
                "metadata_reconciliation_job",
                "reconciliation_failure_to_health",
                {FOLLOWUP: "reconcile"},
            ),
        ):
            run = JOBS[job].execute_in_process(
                instance=instance,
                tags=tags,
                resources={"runtime": Failed()},
                raise_on_error=False,
            )
            assert not run.success
            sensor = sensors[sensor_name]
            event = next(
                e for e in run.all_events if e.event_type_value == "PIPELINE_FAILURE"
            )
            context = dagster.build_run_status_sensor_context(
                sensor.name, event, instance, run.dagster_run
            )
            request = sensor(context)
            assert request.run_key == f"health-{run.run_id}"
            dagster.validate_run_config(
                JOBS["warehouse_health_job"], request.run_config
            )
