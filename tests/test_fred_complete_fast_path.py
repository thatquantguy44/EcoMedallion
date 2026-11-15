"""Complete-history optimization must retain every vintage and page."""

import pytest

from fred_pipeline.sources.fred import FredClient, FredAPIError


def test_default_complete_history_avoids_discovery(fake_session_cls, fake_response_cls):
    payload = dict(
        count=1,
        observations=[
            dict(
                date="2024-01-01",
                value="1",
                realtime_start="2024-02-01",
                realtime_end="9999-12-31",
            )
        ],
    )
    session = fake_session_cls([fake_response_cls(payload)])
    client = FredClient("test-key", session=session, sleep=lambda _: None)
    assert (
        client.get_observations_all_vintages(
            "X",
            observation_start="2024-01-01",
            observation_end="2024-12-31",
            units="lin",
        )
        == payload
    )
    assert len(session.calls) == 1
    assert session.calls[0]["url"].endswith("series/observations")
    params = session.calls[0]["params"]
    assert params["realtime_start"] == "1776-07-04"
    assert params["realtime_end"] == "9999-12-31"
    assert params["observation_start"] == "2024-01-01"
    assert params["observation_end"] == "2024-12-31"
    assert params["units"] == "lin"


def test_direct_complete_history_keeps_all_pages(fake_session_cls, fake_response_cls):
    pages = [
        dict(count=2, offset=0, observations=[{"date": "2024-01-01"}]),
        dict(count=2, offset=1, observations=[{"date": "2024-02-01"}]),
    ]
    session = fake_session_cls([fake_response_cls(p) for p in pages])
    client = FredClient("k", session=session, sleep=lambda _: None)
    result = client.get_observations_all_vintages("X")
    assert result["response_pages"] == pages
    assert len(result["observations"]) == 2
    assert [c["params"]["offset"] for c in session.calls] == [0, 1]


@pytest.mark.parametrize("payload", [{}, dict(count=3, observations=[])])
def test_direct_paging_errors_never_use_weaker_fallback(
    fake_session_cls, fake_response_cls, payload
):
    session = fake_session_cls(
        [
            fake_response_cls(payload),
            fake_response_cls(dict(count=3, offset=0, observations=[])),
        ]
    )
    client = FredClient("k", session=session, sleep=lambda _: None)
    with pytest.raises(FredAPIError):
        client.get_observations_all_vintages("X")
    assert all(c["url"].endswith("series/observations") for c in session.calls)


def test_cap_recovery_coalesces_seams_and_remembers_strategy(
    fake_session_cls, fake_response_cls
):
    from datetime import date, timedelta

    dates = [(date(2000, 1, 1) + timedelta(days=i)).isoformat() for i in range(2000)]
    boundary = (date.fromisoformat(dates[1999]) - timedelta(days=1)).isoformat()

    def obs(start, end, value):
        return dict(
            date="1999-01-01", realtime_start=start, realtime_end=end, value=value
        )

    batches = [
        dict(count=1, observations=[obs(dates[0], boundary, "1")]),
        dict(
            count=2,
            observations=[
                obs(dates[1999], dates[1999], "1"),
                obs(
                    (date.fromisoformat(dates[1999]) + timedelta(days=1)).isoformat(),
                    "9999-12-31",
                    "2",
                ),
            ],
        ),
    ]
    cap = fake_response_cls(
        {"error_message": "Exceeded maximum number of vintage dates"}, status_code=400
    )
    session = fake_session_cls(
        [cap]
        + [fake_response_cls(p) for p in [dict(vintage_dates=dates), *batches] * 2]
    )
    client = FredClient("k", session=session, sleep=lambda _: None)
    first = client.get_observations_all_vintages("X")
    second = client.get_observations_all_vintages("X")
    assert first == second
    assert len(first["observations"]) == 2
    assert first["observations"][0]["realtime_start"] == dates[0]
    assert first["observations"][0]["realtime_end"] == dates[1999]
    assert len(session.calls) == 7  # first 4; second 3, with fresh data requests
    assert all(
        "realtime_start" in c["params"]
        for c in session.calls
        if c["url"].endswith("series/observations")
    )


def test_noncap_error_propagates_without_discovery(fake_session_cls, fake_response_cls):
    session = fake_session_cls(
        [fake_response_cls({"error_message": "Unknown series"}, status_code=400)]
    )
    client = FredClient("k", session=session, sleep=lambda _: None)
    with pytest.raises(FredAPIError, match="Unknown series"):
        client.get_observations_all_vintages("X")
    assert len(session.calls) == 1


def test_empty_direct_history_still_avoids_discovery(
    fake_session_cls, fake_response_cls
):
    session = fake_session_cls([fake_response_cls(dict(count=0, observations=[]))])
    client = FredClient("k", session=session, sleep=lambda _: None)
    assert client.get_observations_all_vintages("X")["observations"] == []
    assert len(session.calls) == 1


def test_direct_and_forced_batches_have_identical_normalized_revisions(
    fake_session_cls, fake_response_cls, tmp_path
):
    from fred_pipeline.transform import normalize_observations
    from fred_pipeline.performance import PerformanceCollector
    import json

    first = dict(
        date="2019-12-01",
        value="100",
        realtime_start="2020-01-01",
        realtime_end="2020-03-01",
    )
    revised = dict(
        date="2019-12-01",
        value="105",
        realtime_start="2020-03-02",
        realtime_end="9999-12-31",
    )
    payloads = [
        dict(count=2, observations=[first, revised]),
        dict(vintage_dates=["2020-01-01", "2020-02-01", "2020-03-01", "2020-03-02"]),
        dict(count=1, observations=[{**first, "realtime_end": "2020-02-29"}]),
        dict(
            count=2, observations=[{**first, "realtime_start": "2020-03-01"}, revised]
        ),
    ]
    session = fake_session_cls([fake_response_cls(p) for p in payloads])
    client = FredClient("never-print-this-key", session=session, sleep=lambda _: None)
    collector = PerformanceCollector(output_dir=tmp_path, detailed=True)
    with collector.activate():
        direct = client.get_observations_all_vintages("X")
        forced = client.get_observations_all_vintages("X", batch_size=2)
    profile = collector.finish("success")
    assert normalize_observations(
        "X", direct, ingested_at="fixed"
    ) == normalize_observations("X", forced, ingested_at="fixed")
    assert len(session.calls) == 4  # direct 1, forced discovery + 2 batches
    spans = {s["name"]: s for s in profile["spans"]}
    assert (
        spans["fred.complete_history.batched"]["attributes"]["reason"]
        == "explicit_batch_size"
    )
    assert "fred.vintage_discovery" in spans
    assert "fred.complete_history.direct" in spans
    assert "never-print-this-key" not in json.dumps(profile)


def test_invalid_vintage_error_is_not_a_cap(fake_session_cls, fake_response_cls):
    session = fake_session_cls(
        [
            fake_response_cls(
                {"error_message": "Invalid vintage date parameter"}, status_code=400
            )
        ]
    )
    client = FredClient("k", session=session, sleep=lambda _: None)
    with pytest.raises(FredAPIError, match="Invalid vintage date"):
        client.get_observations_all_vintages("X")
    assert len(session.calls) == 1
