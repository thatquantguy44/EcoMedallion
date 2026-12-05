"""Gold/readiness automation uses real Dagster run evidence and stable run keys."""

# Optional Dagster must be skipped before importing its definitions.
# ruff: noqa: E402
import pytest

dagster = pytest.importorskip("dagster")
from fred_pipeline.job_execution import JobReport
from fred_pipeline.orchestration.definitions import JOBS, defs
from fred_pipeline.orchestration import powerbi_automation as auto
from fred_pipeline.powerbi_reports import REPORTS, job_name

FP = "a" * 64


class Runtime:
    def __init__(self, **changes):
        self.changes = changes

    def macro_pipeline(self, config):
        details = {
            "backend": "postgres",
            "gold_ready": True,
            "warehouse_fingerprint": FP,
            "stages": {"gold": "succeeded"},
            **self.changes,
        }
        return JobReport("success", details)

    def powerbi_readiness(self, config):
        return JobReport(
            "success",
            {
                "ready": True,
                "suite_id": config.validation_run_id,
                "source_gold_run_id": config.source_gold_run_id,
                "warehouse_fingerprint": config.source_fingerprint,
                "ready_reports": list(REPORTS),
            },
        )


def context(sensor, result, instance):
    return dagster.build_run_status_sensor_context(
        sensor.name, result.get_run_success_event(), instance, result.dagster_run
    )


def test_successful_gold_requests_one_readiness_then_ten_bound_exports():
    dagster.Definitions.validate_loadable(defs)
    with dagster.DagsterInstance.ephemeral() as instance:
        source = JOBS["macro_pipeline_job"].execute_in_process(
            instance=instance, resources={"runtime": Runtime()}
        )
        c = context(auto.gold_to_powerbi_readiness, source, instance)
        first = list(auto.gold_to_powerbi_readiness(c))
        again = list(auto.gold_to_powerbi_readiness(c))
        assert len(first) == 1 and isinstance(first[0], dagster.RunRequest)
        assert first[0].run_key == again[0].run_key
        assert first[0].run_config["source_gold_run_id"] == source.run_id
        ready = JOBS["powerbi_readiness_job"].execute_in_process(
            instance=instance,
            run_config=first[0].run_config,
            resources={"runtime": Runtime()},
        )
        requests = list(
            auto.readiness_to_powerbi_exports(
                context(auto.readiness_to_powerbi_exports, ready, instance)
            )
        )
        assert {r.job_name for r in requests} == {job_name(r) for r in REPORTS}
        for request in requests:
            dagster.validate_run_config(JOBS[request.job_name], request.run_config)
        assert len({r.run_key for r in requests}) == 10
        assert all(
            r.run_config["source_gold_run_id"] == source.run_id for r in requests
        )
        assert all(r.run_config["validation_run_id"] == ready.run_id for r in requests)
        assert all(r.run_config["source_fingerprint"] == FP for r in requests)
        assert [r.run_key for r in requests] == [
            r.run_key
            for r in auto.readiness_to_powerbi_exports(
                context(auto.readiness_to_powerbi_exports, ready, instance)
            )
        ]


@pytest.mark.parametrize(
    "change,config",
    [
        ({"gold_ready": False}, {}),
        ({"backend": "local"}, {}),
        ({"warehouse_fingerprint": None}, {}),
        ({"stages": {"gold": "skipped"}}, {}),
        ({}, {"dry_run": True}),
        ({}, {"build_gold": False}),
    ],
)
def test_source_without_verified_postgres_gold_never_triggers(change, config):
    with dagster.DagsterInstance.ephemeral() as instance:
        result = JOBS["macro_pipeline_job"].execute_in_process(
            instance=instance,
            run_config=config,
            resources={"runtime": Runtime(**change)},
        )
        requests = list(
            auto.gold_to_powerbi_readiness(
                context(auto.gold_to_powerbi_readiness, result, instance)
            )
        )
        assert not any(isinstance(r, dagster.RunRequest) for r in requests)


def test_failed_readiness_has_no_success_event_and_no_exports():
    class Failed(Runtime):
        def powerbi_readiness(self, config):
            return JobReport("failure", {"ready": False})

    with dagster.DagsterInstance.ephemeral() as instance:
        result = JOBS["powerbi_readiness_job"].execute_in_process(
            instance=instance, resources={"runtime": Failed()}, raise_on_error=False
        )
        assert not result.success
        assert not result.get_asset_materialization_events()
        assert auto.readiness_requests(instance, result.dagster_run) == []


def test_manual_readiness_without_gold_lineage_does_not_auto_publish():
    with dagster.DagsterInstance.ephemeral() as instance:
        ready = JOBS["powerbi_readiness_job"].execute_in_process(
            instance=instance, resources={"runtime": Runtime()}
        )
        assert auto.readiness_requests(instance, ready.dagster_run) == []


def test_sensors_are_stopped_by_default_and_do_not_monitor_export_jobs():
    assert all(
        s.default_status == dagster.DefaultSensorStatus.STOPPED for s in auto.sensors
    )
    assert {s.name for s in auto.sensors} <= {s.name for s in defs.sensors}


def test_wrong_source_evidence_never_executes_a_workload():
    class Spy(Runtime):
        def powerbi_readiness(self, config):
            pytest.fail("unverified source must not execute")

    with dagster.DagsterInstance.ephemeral() as instance:
        source = JOBS["macro_pipeline_job"].execute_in_process(
            instance=instance, resources={"runtime": Runtime()}
        )
        result = JOBS["powerbi_readiness_job"].execute_in_process(
            instance=instance,
            run_config={
                "source_gold_run_id": source.run_id,
                "source_fingerprint": "b" * 64,
            },
            resources={"runtime": Spy()},
            raise_on_error=False,
        )
        assert not result.success
        assert not result.get_asset_materialization_events()


def test_failed_gold_cannot_trigger_readiness():
    class Failed(Runtime):
        def macro_pipeline(self, config):
            return JobReport(
                "failure",
                {
                    "gold_ready": True,
                    "backend": "postgres",
                    "warehouse_fingerprint": FP,
                },
            )

    with dagster.DagsterInstance.ephemeral() as instance:
        result = JOBS["macro_pipeline_job"].execute_in_process(
            instance=instance, resources={"runtime": Failed()}, raise_on_error=False
        )
        assert auto.gold_requests(instance, result.dagster_run) == []


def test_successful_noop_gold_rebuild_still_has_explicit_gold_evidence():
    class Gold(Runtime):
        def gold_rebuild(self, config):
            return JobReport(
                "success",
                {
                    "gold_ready": True,
                    "backend": "postgres",
                    "warehouse_fingerprint": FP,
                },
            )

    with dagster.DagsterInstance.ephemeral() as instance:
        result = JOBS["gold_rebuild_job"].execute_in_process(
            instance=instance, resources={"runtime": Gold()}
        )
        assert len(auto.gold_requests(instance, result.dagster_run)) == 1


@pytest.mark.parametrize(
    "config",
    [
        {"source_gold_run_id": "../bad"},
        {"source_fingerprint": "nope"},
        {"source_gold_run_id": "gold-without-fingerprint"},
        {"source_fingerprint": FP},
    ],
)
def test_invalid_or_unpaired_source_identifiers_rejected(config):
    with pytest.raises(
        (
            dagster.DagsterInvalidConfigError,
            dagster.DagsterConfigMappingFunctionError,
            ValueError,
        )
    ):
        JOBS["powerbi_readiness_job"].execute_in_process(run_config=config)
