"""Historical equity refreshes must not scan the output once per ticker."""

# ruff: noqa: F811 - pytest injects the imported parametrized fixture.
from tests.test_gold_dependencies import dependency_warehouse  # noqa: F401
from tests.test_postgres_warehouse import postgres_dsn  # noqa: F401
from fred_pipeline.writer.equity_views import compute_equity_total_return_index


def test_many_rebuilt_tickers_use_bounded_deletes_and_preserve_others(
    dependency_warehouse,
):
    wh = dependency_warehouse
    before = wh.query(
        "SELECT * FROM gold_equity_total_return_index WHERE ticker NOT LIKE 'T%'"
    )
    rows = [
        {"series_id": f"T{i:04}:close", "observation_date": day, "value": value}
        for i in range(601)
        for day, value in [("2024-01-01", 100.0), ("2024-01-02", 101.0)]
    ]
    touched = {r["series_id"]: "2024-01-01" for r in rows}
    wh._build_equity_total_return_index(rows, touched, False)
    for row in rows:
        row["value"] += 1.0
    queries = []
    original = wh.conn

    class Connection:
        def execute(self, query, params=()):
            if query.startswith("DELETE FROM gold_equity_total_return_index"):
                queries.append((query, params))
            return original.execute(query, params)

        def __getattr__(self, name):
            return getattr(original, name)

    wh.conn = Connection()
    try:
        wh._build_equity_total_return_index(rows, touched, False)
    finally:
        wh.conn = original
    assert len(queries) <= 2, "A 601-ticker refresh must not scan the output 601 times"
    assert all(len(params) <= 400 for _, params in queries)
    assert (
        wh.query(
            "SELECT * FROM gold_equity_total_return_index WHERE ticker NOT LIKE 'T%'"
        )
        == before
    )
    expected = compute_equity_total_return_index(rows)
    assert (
        wh.query(
            "SELECT * FROM gold_equity_total_return_index WHERE ticker LIKE 'T%' ORDER BY ticker,observation_date"
        )
        == expected
    )


def test_append_bounds_raw_history_but_revision_keeps_full_recovery(
    dependency_warehouse, monkeypatch
):
    from datetime import date, timedelta
    from tests.test_gold_dependencies import source_row

    wh = dependency_warehouse
    frontier = date.fromisoformat(
        wh._load_checkpoints("gold_equity_total_return_index")["SPY"]["frontier_date"]
    )
    old_day = (frontier - timedelta(days=800)).isoformat()
    div_day = (frontier - timedelta(days=300)).isoformat()
    wh.merge_silver(
        [
            source_row("tiingo", "SPY:close", 90.0, day=old_day, stamp="2024-08-01"),
            source_row("tiingo", "SPY:divCash", 3.0, day=div_day, stamp="2024-08-01"),
        ]
    )
    wh.build_gold()
    read = wh._read_gold_silver_subset
    captures = []

    def observe(**kwargs):
        rows = read(**kwargs)
        if tuple(kwargs.get("series_id_suffixes", ())) == (
            "close",
            "divCash",
            "splitFactor",
        ):
            captures.extend(rows)
        return rows

    monkeypatch.setattr(wh, "_read_gold_silver_subset", observe)
    new_day = (frontier + timedelta(days=2)).isoformat()
    wh.merge_silver(
        [source_row("tiingo", "SPY:close", 110.0, day=new_day, stamp="2024-09-01")]
    )
    wh.build_gold()
    assert captures
    assert (
        min(r["observation_date"] for r in captures)
        >= (frontier - timedelta(days=365)).isoformat()
    )
    row = wh.query(
        "SELECT * FROM gold_equity_total_return_index WHERE ticker=? AND observation_date=?",
        ("SPY", new_day),
    )[0]
    assert row["trailing_12m_dividend"] == 3.0
    before = wh.query(
        "SELECT * FROM gold_equity_total_return_index ORDER BY ticker,observation_date"
    )
    monkeypatch.setattr(wh, "_read_gold_silver_subset", read)
    wh.build_gold(full=True)
    assert (
        wh.query(
            "SELECT * FROM gold_equity_total_return_index ORDER BY ticker,observation_date"
        )
        == before
    )
    # Full builds intentionally clear entity checkpoints; restore resumable state.
    wh.build_gold()
    captures.clear()
    monkeypatch.setattr(wh, "_read_gold_silver_subset", observe)
    wh.merge_silver(
        [source_row("tiingo", "SPY:divCash", 6.0, day=div_day, stamp="2024-10-01")]
    )
    wh.build_gold()
    assert any(r["observation_date"] == old_day for r in captures)
    assert wh.query(
        "SELECT trailing_12m_dividend AS div FROM gold_equity_total_return_index WHERE ticker=? AND observation_date=?",
        ("SPY", new_day),
    ) == [{"div": 6.0}]
