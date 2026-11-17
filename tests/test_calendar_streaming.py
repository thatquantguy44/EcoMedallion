"""Calendar iterators preserve the frozen list API without materializing history."""

from collections.abc import Iterator
from datetime import date
import hashlib
from itertools import islice
import json
from pathlib import Path
import tracemalloc

import pytest

from fred_pipeline import terminal_views as terminal


def _fingerprint(rows):
    digest = hashlib.sha256()
    count = 0
    for row in rows:
        digest.update(
            json.dumps(
                row, sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()
        )
        digest.update(b"\n")
        count += 1
    return {"rows": count, "sha256": digest.hexdigest()}


@pytest.mark.parametrize(
    "name,reference_key,calendars",
    [
        ("iter_dim_date", "date_dimension", None),
        ("iter_market_calendar", "market_calendar", terminal.MARKET_CALENDARS),
        ("iter_market_calendar", "custom_calendar_order", ("FEDWIRE", "NYSE", "NYSE")),
    ],
)
def test_iterators_match_every_frozen_legacy_field(name, reference_key, calendars):
    # Captured from ee6443f before changing either calendar implementation.
    reference = json.loads(
        (Path(__file__).parent / "fixtures/calendar_reference.json").read_text()
    )
    kwargs = (
        {"recession_rows": iter(reference["recession_rows"])}
        if calendars is None
        else {
            "calendars": calendars,
            "manual_closures": (
                date.fromisoformat(value) for value in reference["manual_closures"]
            ),
        }
    )
    rows = getattr(terminal, name)(reference["start"], reference["end"], **kwargs)
    assert isinstance(rows, Iterator)
    assert _fingerprint(rows) == reference[reference_key]


@pytest.mark.parametrize("name", ["iter_dim_date", "iter_market_calendar"])
@pytest.mark.parametrize(
    "start,end", [(None, None), ("bad", "2024-01-01"), ("2024-02-01", "2024-01-01")]
)
def test_invalid_or_reversed_range_is_an_empty_iterator(name, start, end):
    assert list(getattr(terminal, name)(start, end)) == []


@pytest.mark.parametrize("name", ["iter_dim_date", "iter_market_calendar"])
def test_consuming_a_prefix_does_not_allocate_two_centuries_of_rows(name):
    # Import/warm-up is outside the allocation measurement. The complete lists
    # would occupy well over 100 MiB; a prefix needs only rows and holiday state.
    list(getattr(terminal, name)("2024-01-01", "2024-01-01"))
    tracemalloc.start()
    try:
        rows = getattr(terminal, name)("1900-01-01", "2100-12-31")
        prefix = list(islice(rows, 20))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert len(prefix) == 20
    assert peak < 2 * 1024**2


@pytest.mark.parametrize(
    "name,iterator",
    [
        ("build_dim_date", "iter_dim_date"),
        ("compute_market_calendar", "iter_market_calendar"),
    ],
)
def test_public_list_contract_is_preserved(name, iterator):
    actual = getattr(terminal, name)("2024-02-28", "2024-03-02")
    assert isinstance(actual, list)
    assert actual == list(getattr(terminal, iterator)("2024-02-28", "2024-03-02"))
