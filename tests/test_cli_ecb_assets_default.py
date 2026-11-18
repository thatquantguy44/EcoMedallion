"""Default ``run`` orchestration for spec011 ECB eligible assets."""

from types import SimpleNamespace

import pytest

from fred_pipeline import cli
from fred_pipeline.config import Environment, PipelineConfig


class _Warehouse:
    def __init__(self):
        self.closed = False
        self.conn = object()

    def _insert(self, *_args, **_kwargs):
        raise AssertionError("not used by the orchestration test")

    def close(self):
        self.closed = True


class _Run:
    status = SimpleNamespace(value="succeeded")

    def to_row(self):
        return {"run_id": "observation-run", "status": "succeeded"}


def _install_run_fakes(monkeypatch, *, selected_backend="postgres"):
    config = PipelineConfig(environment=Environment.DEV, fred_api_key="")
    warehouse = _Warehouse()

    monkeypatch.setattr(
        cli.PipelineConfig, "resolve", staticmethod(lambda **_kwargs: config)
    )
    monkeypatch.setattr(cli, "load_manifests", lambda _path: [])
    monkeypatch.setattr(cli, "all_series", lambda _manifests, active_only: [])

    import fred_pipeline.io.warehouse_factory as factory_module
    import fred_pipeline.pipeline as pipeline_module

    monkeypatch.setattr(pipeline_module, "missing_source_keys", lambda *_args: {})

    class _Factory:
        def __init__(self, *_args, **_kwargs):
            self.selected_backend_name = selected_backend

        def build(self, *, force_dry_run):
            assert not force_dry_run
            return warehouse

    class _ObservationPipeline:
        def __init__(self, *_args, **_kwargs):
            pass

        def run_from_manifest(self, *_args, **_kwargs):
            return _Run()

    monkeypatch.setattr(factory_module, "WarehouseFactory", _Factory)
    monkeypatch.setattr(cli, "FredPipeline", _ObservationPipeline)
    return warehouse


def test_run_parser_separates_ecb_by_default_and_allows_explicit_combination():
    parser = cli.build_parser()
    assert parser.parse_args(["run"]).ecb_assets is False
    assert parser.parse_args(["run", "--no-ecb-assets"]).ecb_assets is False
    assert parser.parse_args(["run", "--ecb-assets"]).ecb_assets is True


def test_combined_summary_is_deferred_until_after_ecb(monkeypatch, capsys, tmp_path):
    _install_run_fakes(monkeypatch)
    monkeypatch.setenv("FRED_PERFORMANCE_DIR", str(tmp_path))
    events = []

    class Pipeline:
        def __init__(self, *_args, **_kwargs):
            from fred_pipeline.governance.stages import RunStageTracker

            self._stage_tracker = RunStageTracker()

        def run_from_manifest(self, *_args, **_kwargs):
            assert self._defer_run_alerts
            events.append("observations")
            return _Run()

        def finish_run_reporting(self, _run):
            events.append("summary")
            assert self._stage_tracker.get("ecb_assets").status.value == "succeeded"

    monkeypatch.setattr(cli, "FredPipeline", Pipeline)
    monkeypatch.setattr(
        cli,
        "_poll_ecb_assets_for_run",
        lambda *_a, **_k: events.append("ecb") or [{"status": "accepted"}],
    )
    monkeypatch.setattr(cli, "_send_ecb_assets_health_alert", lambda *_a, **_k: None)
    assert cli._cmd_run(cli.build_parser().parse_args(["run", "--ecb-assets"])) == 0
    assert events == ["observations", "ecb", "summary"]
    capsys.readouterr()


@pytest.mark.parametrize(
    ("flags", "expected"),
    [([], True), (["--full"], True), (["--no-refresh-fomc-calendar"], False)],
)
def test_cli_passes_fomc_refresh_choice_to_pipeline(
    monkeypatch, capsys, flags, expected
):
    _install_run_fakes(monkeypatch)
    seen = []

    class Pipeline:
        def __init__(self, *_args, **_kwargs):
            pass

        def run_from_manifest(self, *_args, **kwargs):
            seen.append(kwargs["refresh_fomc_calendar"])
            return _Run()

    monkeypatch.setattr(cli, "FredPipeline", Pipeline)
    args = cli.build_parser().parse_args(["run", "--no-ecb-assets", *flags])
    assert cli._cmd_run(args) == 0
    assert seen == [expected]
    capsys.readouterr()


def test_run_polls_ecb_assets_when_explicitly_requested(monkeypatch, capsys):
    warehouse = _install_run_fakes(monkeypatch)
    calls = []
    alerts = []

    def poll(config, selected_warehouse, **_kwargs):
        calls.append((config, selected_warehouse))
        return [{"release_id": "release-one", "status": "accepted"}]

    monkeypatch.setattr(cli, "_poll_ecb_assets_for_run", poll)
    monkeypatch.setattr(
        cli,
        "_send_ecb_assets_health_alert",
        lambda *args, **kwargs: alerts.append((args, kwargs)),
    )
    args = cli.build_parser().parse_args(["run", "--ecb-assets"])

    assert cli._cmd_run(args) == 0
    assert len(calls) == 1
    assert len(alerts) == 1
    assert alerts[0][1]["action"] == "poll"
    assert alerts[0][1]["results"][0]["release_id"] == "release-one"
    assert calls[0][1] is warehouse
    assert warehouse.closed
    output = capsys.readouterr().out
    assert '"ecb_assets"' in output
    assert '"release_id": "release-one"' in output


def test_run_reports_ecb_poll_failure_and_closes_warehouse(monkeypatch, capsys):
    warehouse = _install_run_fakes(monkeypatch)
    alerts = []

    def fail(_config, _warehouse, **_kwargs):
        raise RuntimeError("MID unavailable")

    monkeypatch.setattr(cli, "_poll_ecb_assets_for_run", fail)
    monkeypatch.setattr(
        cli,
        "_send_ecb_assets_health_alert",
        lambda *args, **kwargs: alerts.append((args, kwargs)),
    )
    args = cli.build_parser().parse_args(["run", "--ecb-assets"])

    assert cli._cmd_run(args) == 1
    assert warehouse.closed
    assert len(alerts) == 1
    assert alerts[0][1]["error"] == "MID unavailable"
    output = capsys.readouterr().out
    assert '"status": "failed"' in output
    assert "MID unavailable" in output


@pytest.mark.parametrize("flags", [[], ["--no-ecb-assets"]])
def test_run_default_and_opt_out_do_not_poll(monkeypatch, capsys, flags):
    warehouse = _install_run_fakes(monkeypatch)

    def unexpected(*_args):
        raise AssertionError("ECB poll should be disabled")

    monkeypatch.setattr(cli, "_poll_ecb_assets_for_run", unexpected)
    args = cli.build_parser().parse_args(["run", *flags])

    assert cli._cmd_run(args) == 0
    assert warehouse.closed
    output = capsys.readouterr().out
    assert "not requested" in output


def test_run_does_not_write_ecb_to_non_authoritative_fallback(monkeypatch, capsys):
    warehouse = _install_run_fakes(monkeypatch, selected_backend="local")

    def unexpected(*_args):
        raise AssertionError("ECB poll must not write to a fallback backend")

    monkeypatch.setattr(cli, "_poll_ecb_assets_for_run", unexpected)
    args = cli.build_parser().parse_args(["run", "--ecb-assets"])

    assert cli._cmd_run(args) == 0
    assert warehouse.closed
    output = capsys.readouterr().out
    assert '"status": "skipped"' in output
    assert "not the authoritative ECB assets backend 'postgres'" in output
