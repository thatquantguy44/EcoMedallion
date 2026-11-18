"""Missed MID releases must be recovered in order through normal validation."""

from datetime import date, datetime, timezone

import pytest

from fred_pipeline.ecb_eligible_assets import (
    ECBEligibleAssetRepository,
    ECBEligibleAssetsPipeline,
    ECBReconciliationError,
    ECBReleaseValidationError,
    RSSRelease,
    parse_release_message,
)
from tests.test_ecb_eligible_assets import (
    DICTIONARY,
    _Client,
    _asset,
    _csv_payload,
    _fixture_client,
    _full,
    _release_xml,
    _update,
    _urls,
    _verified,
    _warehouse,
)


def _item(day, url):
    return RSSRelease(
        title="List of eligible marketable assets",
        url=url,
        published_at=f"2024-01-{day:02d}T16:56:07+00:00",
    )


def _rss(*items):
    from datetime import datetime
    from email.utils import format_datetime

    records = "".join(
        f"<item><title>{item.title}</title><link>{item.url}</link>"
        f"<pubDate>{format_datetime(datetime.fromisoformat(item.published_at))}</pubDate>"
        "</item>"
        for item in items
    )
    return f"<rss><channel>{records}</channel></rss>".encode()


class SearchClient(_Client):
    def __init__(self, releases, artifacts, rss, search_items):
        super().__init__(releases, artifacts, rss)
        self.search_items = search_items
        self.search_calls = []
        self.release_fetches = []
        self.search_error = None

    def search_releases(self, start, end):
        self.search_calls.append((start, end))
        if self.search_error is not None:
            raise self.search_error
        return list(self.search_items)

    def fetch_release(self, url):
        self.release_fetches.append(url)
        return super().fetch_release(url)


def _three_releases(*, bad_second=False, bad_third=False):
    fixture, first, second = _fixture_client(
        second_update=_update() if bad_second else None
    )
    third = "https://example/release/3.xml"
    urls = _urls("240103")
    full = _full(
        _asset("DE0000000001", haircut="1.5"),
        _asset("DE0000000003", issuer="New issuer"),
        _asset("DE0000000004", issuer="Newest issuer"),
    )
    update = (
        _update()
        if bad_third
        else _update(_asset("DE0000000004", issuer="Newest issuer", change="N"))
    )
    fixture.releases[third] = _release_xml("2024-01-03", urls)
    values = list(urls.values())
    fixture.artifacts.update(
        {
            values[0]: _csv_payload(full),
            values[1]: full,
            values[2]: _csv_payload(update, update=True),
            values[3]: update,
            values[4]: DICTIONARY,
        }
    )
    items = [_item(1, first), _item(2, second), _item(3, third)]
    client = SearchClient(
        fixture.releases, fixture.artifacts, _rss(items[2]), [items[2], items[1]]
    )
    return client, first, second, third, items


def _release_id(client, url):
    return parse_release_message(client.releases[url], url=url).release_id


def _replace_payloads(client, prefix, full, update):
    values = list(_urls(prefix).values())
    client.artifacts.update(
        {
            values[0]: _csv_payload(full),
            values[1]: full,
            values[2]: _csv_payload(update, update=True),
            values[3]: update,
        }
    )


def _move_release(client, url, old_day, new_day, time="17:56:07"):
    client.releases[url] = client.releases[url].replace(
        f"{old_day}T17:56:07".encode(), f"{new_day}T{time}".encode()
    )


def test_poll_recovers_missing_rss_release_before_latest_and_remains_idempotent(
    tmp_path,
):
    client, first, second, third, items = _three_releases()
    client.search_items = [items[1]]  # The newest release comes only from RSS.
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        client.release_fetches.clear()

        results = pipeline.poll()

        assert [row.release_id for row in results] == [
            _release_id(client, second),
            _release_id(client, third),
        ]
        assert all(row.coverage_status == "complete" for row in results)
        assert client.release_fetches == [second, third]
        assert client.search_calls[0] == (date(2024, 1, 1), date(2024, 1, 3))
        releases = warehouse.query(
            "SELECT release_id, prior_release_id FROM silver_ecb_eligible_asset_release "
            "ORDER BY publication_at_utc"
        )
        assert [row["prior_release_id"] for row in releases[1:]] == [
            _release_id(client, first),
            _release_id(client, second),
        ]
        assert (
            ECBEligibleAssetRepository(warehouse).status()["current_eligible_count"]
            == 3
        )
        before = warehouse.query(
            "SELECT * FROM silver_ecb_eligible_asset_version ORDER BY asset_key, valid_from_utc"
        )
        client.release_fetches.clear()
        assert pipeline.poll() == []
        assert client.release_fetches == []
        assert (
            warehouse.query(
                "SELECT * FROM silver_ecb_eligible_asset_version ORDER BY asset_key, valid_from_utc"
            )
            == before
        )
    finally:
        warehouse.close()


def test_discovery_merges_unsorted_duplicate_and_already_accepted_items(tmp_path):
    client, first, second, third, items = _three_releases()
    client.rss = _rss(items[2], items[1], items[2], items[0])
    client.search_items = [items[2], items[1], items[0], items[1]]
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        client.release_fetches.clear()

        results = pipeline.poll()

        assert [row.release_id for row in results] == [
            _release_id(client, second),
            _release_id(client, third),
        ]
        assert client.release_fetches == [second, third]
        assert (
            warehouse.query(
                "SELECT COUNT(*) AS n FROM silver_ecb_eligible_asset_release"
            )[0]["n"]
            == 3
        )
    finally:
        warehouse.close()


def test_bad_intermediate_release_is_quarantined_without_attempting_newest(tmp_path):
    client, first, second, third, _ = _three_releases(bad_second=True)
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    accepted = []
    try:
        pipeline.ingest_release(first)
        client.release_fetches.clear()

        with pytest.raises(ECBReconciliationError):
            pipeline.poll(on_result=accepted.append)

        status = ECBEligibleAssetRepository(warehouse).status()
        assert status["latest_accepted"]["release_id"] == _release_id(client, first)
        assert [row["release_id"] for row in status["quarantined"]] == [
            _release_id(client, second)
        ]
        assert client.release_fetches == [second]
        assert third not in client.release_fetches
        assert accepted == []
        assert status["current_eligible_count"] == 2
    finally:
        warehouse.close()


@pytest.mark.parametrize("allow_gap", [False, True])
def test_discovery_failure_cannot_silently_fall_back_to_latest_rss_release(
    tmp_path, allow_gap
):
    client, first, _, _, _ = _three_releases()
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        client.release_fetches.clear()
        client.search_error = RuntimeError("release discovery unavailable")

        with pytest.raises(RuntimeError, match="release discovery unavailable"):
            pipeline.poll(allow_gap=allow_gap)

        assert client.release_fetches == []
        assert ECBEligibleAssetRepository(warehouse).status()["latest_accepted"][
            "release_id"
        ] == _release_id(client, first)
    finally:
        warehouse.close()


def test_failure_after_recovered_release_keeps_its_commit_and_report(tmp_path):
    client, first, second, third, _ = _three_releases(bad_third=True)
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    accepted = []
    try:
        pipeline.ingest_release(first)
        with pytest.raises(ECBReconciliationError):
            pipeline.poll(on_result=accepted.append)

        status = ECBEligibleAssetRepository(warehouse).status()
        assert [row.release_id for row in accepted] == [_release_id(client, second)]
        assert status["latest_accepted"]["release_id"] == _release_id(client, second)
        assert [row["release_id"] for row in status["quarantined"]] == [
            _release_id(client, third)
        ]
        assert set(ECBEligibleAssetRepository(warehouse).current_assets()) == {
            "ISIN:DE0000000001",
            "ISIN:DE0000000003",
        }
    finally:
        warehouse.close()


def test_duplicate_release_url_with_conflicting_timestamps_fails_before_ingestion(
    tmp_path,
):
    client, first, _, third, _ = _three_releases()
    client.search_items = [
        RSSRelease(
            title="List of eligible marketable assets",
            url=third,
            published_at="2024-01-03T16:57:07+00:00",
        )
    ]
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        client.release_fetches.clear()
        with pytest.raises(ECBReleaseValidationError, match="conflict|timestamp"):
            pipeline.poll()
        assert client.release_fetches == []
        assert ECBEligibleAssetRepository(warehouse).status()["latest_accepted"][
            "release_id"
        ] == _release_id(client, first)
    finally:
        warehouse.close()


@pytest.mark.parametrize("entrypoint", ["poll", "ingest-release"])
@pytest.mark.parametrize("allow_gap", [False, True])
def test_zero_net_change_cannot_hide_a_missing_target_release(
    tmp_path, entrypoint, allow_gap
):
    client, first, _, third, items = _three_releases()
    # Jan 2 is a TARGET operating day. Jan 3's full list happens to be identical
    # to Jan 1, so net-diff reconciliation alone cannot prove complete history.
    full = client.artifacts["https://example/240101/full.xml.gz"]
    update = _update()
    values = list(_urls("240103").values())
    client.artifacts.update(
        {
            values[0]: _csv_payload(full),
            values[1]: full,
            values[2]: _csv_payload(update, update=True),
            values[3]: update,
        }
    )
    client.search_items = [items[2]]
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)

        def ingest():
            if entrypoint == "poll":
                return pipeline.poll(allow_gap=allow_gap)[0]
            return pipeline.ingest_release(third, allow_gap=allow_gap)

        if allow_gap:
            result = ingest()
            assert result.coverage_status == "gapped"
            assert result.reconciliation_status == "derived_full_diff"
            assert ECBEligibleAssetRepository(warehouse).status()["latest_accepted"][
                "release_id"
            ] == _release_id(client, third)
        else:
            with pytest.raises(ECBReconciliationError, match="gap|missing|consecutive"):
                ingest()
            status = ECBEligibleAssetRepository(warehouse).status()
            assert status["latest_accepted"]["release_id"] == _release_id(client, first)
            assert [row["release_id"] for row in status["quarantined"]] == [
                _release_id(client, third)
            ]
    finally:
        warehouse.close()


def test_first_load_preserves_explicit_starts_here_without_historical_search(tmp_path):
    client, _, _, third, _ = _three_releases()
    client.search_error = AssertionError("empty stores should start at advertised RSS")
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        result = pipeline.poll()
        assert [row.release_id for row in result] == [_release_id(client, third)]
        assert result[0].coverage_status == "starts_here"
        assert client.search_calls == []
    finally:
        warehouse.close()


def test_empty_rss_uses_search_to_catch_up_from_accepted_baseline(
    tmp_path, monkeypatch
):
    import fred_pipeline.ecb_eligible_assets as ecb

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2024, 1, 3, 18, tzinfo=timezone.utc).astimezone(tz)

    monkeypatch.setattr(ecb, "datetime", FixedDateTime)
    client, first, second, third, _ = _three_releases()
    client.rss = _rss()
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        results = pipeline.poll()

        assert [row.release_id for row in results] == [
            _release_id(client, second),
            _release_id(client, third),
        ]
        assert client.search_calls == [(date(2024, 1, 1), date(2024, 1, 3))]
        assert all(row.coverage_status == "complete" for row in results)
    finally:
        warehouse.close()


@pytest.mark.parametrize(
    "previous_day,next_day",
    [
        ("2024-01-05", "2024-01-08"),  # Weekend.
        ("2024-03-28", "2024-04-02"),  # Good Friday and Easter Monday.
        ("2024-12-24", "2024-12-27"),  # Christmas and Boxing Day.
    ],
)
def test_target_closures_do_not_create_false_missing_release_failures(
    tmp_path, previous_day, next_day
):
    fixture, first, second = _fixture_client()
    _move_release(fixture, first, "2024-01-01", previous_day)
    _move_release(fixture, second, "2024-01-02", next_day)
    next_release = parse_release_message(fixture.releases[second], url=second)
    item = RSSRelease(
        "List of eligible marketable assets", second, next_release.publication_at_utc
    )
    client = SearchClient(fixture.releases, fixture.artifacts, _rss(item), [item])
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        results = pipeline.poll()

        assert len(results) == 1
        assert results[0].coverage_status == "complete"
        assert results[0].reconciliation_status == "matched"
        assert not ECBEligibleAssetRepository(warehouse).status()["quarantined"]
    finally:
        warehouse.close()


def test_same_day_releases_are_ingested_in_publication_time_order(tmp_path):
    client, first, second, third, _ = _three_releases()
    for url, old_day, time in (
        (first, "2024-01-01", "09:00:00"),
        (second, "2024-01-02", "10:00:00"),
        (third, "2024-01-03", "11:00:00"),
    ):
        _move_release(client, url, old_day, "2024-01-02", time)
    items = [
        RSSRelease(
            "List of eligible marketable assets",
            url,
            parse_release_message(client.releases[url], url=url).publication_at_utc,
        )
        for url in (first, second, third)
    ]
    client.rss = _rss(items[2])
    client.search_items = [items[2], items[1], items[0]]
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        results = pipeline.poll()

        assert [row.release_id for row in results] == [
            _release_id(client, second),
            _release_id(client, third),
        ]
        assert all(row.coverage_status == "complete" for row in results)
    finally:
        warehouse.close()


def test_discovery_timestamp_must_match_release_before_watermark_can_advance(tmp_path):
    client, first, second, third, _ = _three_releases()
    # Two same-day releases have their discovery timestamps swapped. With no
    # net asset changes, accepting the 11:00 release first would silently skip
    # the legitimate 10:00 release before the out-of-order guard fires.
    for url, old_day, time in (
        (first, "2024-01-01", "09:00:00"),
        (second, "2024-01-02", "11:00:00"),
        (third, "2024-01-03", "10:00:00"),
    ):
        _move_release(client, url, old_day, "2024-01-02", time)
    full = client.artifacts["https://example/240101/full.xml.gz"]
    _replace_payloads(client, "240102", full, _update())
    _replace_payloads(client, "240103", full, _update())
    items = [
        RSSRelease(
            "List of eligible marketable assets", second, "2024-01-02T09:00:00+00:00"
        ),
        RSSRelease(
            "List of eligible marketable assets", third, "2024-01-02T10:00:00+00:00"
        ),
    ]
    client.rss = _rss(items[1])
    client.search_items = items
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    accepted = []
    try:
        pipeline.ingest_release(first)
        client.release_fetches.clear()
        with pytest.raises(ECBReleaseValidationError, match="publication|timestamp"):
            pipeline.poll(on_result=accepted.append)

        assert accepted == []
        status = ECBEligibleAssetRepository(warehouse).status()
        assert status["latest_accepted"]["release_id"] == _release_id(client, first)
        assert [row["release_id"] for row in status["quarantined"]] == [
            _release_id(client, second)
        ]
        assert client.release_fetches == [second]
    finally:
        warehouse.close()


@pytest.mark.parametrize("next_day", ["2024-01-02", "2024-01-03"])
def test_accepted_empty_universe_still_requires_complete_release_history(
    tmp_path, next_day
):
    client, first, second, _, _ = _three_releases()
    _replace_payloads(client, "240101", _full(), _update())
    _replace_payloads(client, "240102", _full(), _update())
    _move_release(client, second, "2024-01-02", next_day)
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        assert ECBEligibleAssetRepository(warehouse).current_assets() == {}
        if next_day == "2024-01-02":
            result = pipeline.ingest_release(second)
            assert result.coverage_status == "complete"
            assert result.reconciliation_status == "matched"
        else:
            with pytest.raises(ECBReconciliationError, match="missing|gap"):
                pipeline.ingest_release(second)
            assert ECBEligibleAssetRepository(warehouse).status()["latest_accepted"][
                "release_id"
            ] == _release_id(client, first)
    finally:
        warehouse.close()


def test_empty_accepted_universe_does_not_bypass_update_reconciliation(tmp_path):
    client, first, second, _, _ = _three_releases(bad_second=True)
    _replace_payloads(client, "240101", _full(), _update())
    warehouse = _warehouse(tmp_path)
    pipeline = ECBEligibleAssetsPipeline(
        warehouse, client=client, signature_verifier=_verified
    )
    try:
        pipeline.ingest_release(first)
        with pytest.raises(ECBReconciliationError, match="reconciliation"):
            pipeline.ingest_release(second)
        assert ECBEligibleAssetRepository(warehouse).status()["latest_accepted"][
            "release_id"
        ] == _release_id(client, first)
    finally:
        warehouse.close()
