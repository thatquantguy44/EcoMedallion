"""Columnar COPY must match row adaptation, including CSV corner cases."""

# ruff: noqa: F811 - pytest injects the imported PostgreSQL fixture.

from datetime import date

import pytest

from tests.test_postgres_warehouse import postgres_dsn  # noqa: F401
from fred_pipeline.config import PipelineConfig
from fred_pipeline.io.postgres_store import PostgresWarehouse


def test_frame_copy_avoids_python_rows_without_changing_values(
    postgres_dsn, monkeypatch
):
    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        for name in ("frame_reference", "frame_candidate"):
            wh.conn.execute(
                f"CREATE TABLE gold_{name}(label TEXT, flag INTEGER, value DOUBLE PRECISION, day TEXT)"
            )
        frame = pl.DataFrame(
            {
                "label": ["", None, "\\N", 'a,"b"\nc', "é🦀"],
                "flag": [True, False, None, True, False],
                "value": pl.Series([1.1, -0.0, None, 1.234567, 1e20], dtype=pl.Float32),
                "day": [date(2024, 2, 29), None, date(2024, 1, 1), None, None],
            }
        )
        wh._copy_rows("gold.frame_reference", list(frame.columns), frame.iter_rows())
        wh.conn.commit()

        def forbidden(*args, **kwargs):
            raise AssertionError("columnar COPY must not iterate Python rows")

        monkeypatch.setattr(pl.DataFrame, "iter_rows", forbidden)
        assert wh._insert_frame("gold_frame_candidate", frame) == 5
        assert wh.query(
            "SELECT * FROM gold_frame_candidate ORDER BY label NULLS FIRST"
        ) == wh.query("SELECT * FROM gold_frame_reference ORDER BY label NULLS FIRST")
    finally:
        wh.close()


def test_frame_copy_bounds_batches_and_keeps_writes_on_owner(postgres_dsn, monkeypatch):
    import threading

    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        wh.conn.execute(
            "CREATE TABLE gold_frame_batch(n BIGINT, value DOUBLE PRECISION)"
        )
        frame = pl.DataFrame({"n": range(70001), "value": [1.25] * 70001})
        owner = threading.get_ident()
        original = pl.DataFrame.write_csv
        sizes = []

        def observe(batch, *args, **kwargs):
            assert threading.get_ident() == owner
            sizes.append(batch.height)
            return original(batch, *args, **kwargs)

        monkeypatch.setattr(pl.DataFrame, "write_csv", observe)
        assert wh._insert_frame("gold_frame_batch", frame) == 70001
        assert sum(sizes) == 70001 and max(sizes) <= 32768 and len(sizes) > 1
        assert wh.query(
            "SELECT COUNT(*) AS n, MAX(n) AS last FROM gold_frame_batch"
        ) == [{"n": 70001, "last": 70000}]
    finally:
        wh.close()


def test_frame_copy_midstream_failure_preserves_prior_data_and_retries(
    postgres_dsn, monkeypatch
):
    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        wh.conn.execute("CREATE TABLE gold_frame_retry(n BIGINT)")
        wh._insert_frame("gold_frame_retry", pl.DataFrame({"n": [-1]}))
        original = pl.DataFrame.write_csv
        calls = []

        def fail_second(batch, *args, **kwargs):
            calls.append(batch.height)
            if len(calls) == 2:
                raise RuntimeError("injected CSV failure")
            return original(batch, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(pl.DataFrame, "write_csv", fail_second)
            with pytest.raises(RuntimeError, match="injected"):
                wh._insert_frame("gold_frame_retry", pl.DataFrame({"n": range(70001)}))
        assert wh.query("SELECT * FROM gold_frame_retry") == [{"n": -1}]
        wh._insert_frame("gold_frame_retry", pl.DataFrame({"n": [42]}))
        assert wh.query("SELECT * FROM gold_frame_retry ORDER BY n") == [
            {"n": -1},
            {"n": 42},
        ]
    finally:
        wh.close()


def test_frame_copy_retains_nested_datetime_and_upsert_adaptation(
    postgres_dsn, monkeypatch
):
    from datetime import datetime

    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        wh.conn.execute(
            "CREATE TABLE gold_frame_nested(n BIGINT PRIMARY KEY, payload TEXT, stamp TEXT)"
        )
        frame = pl.DataFrame(
            {"n": [1], "payload": [[1, 2]], "stamp": [datetime(2024, 1, 2, 3, 4, 5)]}
        )

        def forbidden(*args, **kwargs):
            raise AssertionError("unsupported types must retain row adaptation")

        monkeypatch.setattr(pl.DataFrame, "write_csv", forbidden)
        wh._insert_frame("gold_frame_nested", frame)
        wh._insert_frame("gold_frame_nested", frame, upsert_keys=["n"])
        assert wh.query("SELECT * FROM gold_frame_nested") == [
            {"n": 1, "payload": "[1, 2]", "stamp": "2024-01-02T03:04:05"}
        ]
    finally:
        wh.close()


def test_frame_copy_preserves_float_bits_and_all_null_rows(postgres_dsn):
    pl = pytest.importorskip("polars")
    wh = PostgresWarehouse(PipelineConfig(), dsn=postgres_dsn)
    try:
        for name in ("bits_reference", "bits_candidate"):
            wh.conn.execute(
                f"CREATE TABLE gold_{name}(n BIGINT, value DOUBLE PRECISION)"
            )
        frame = pl.DataFrame(
            {
                "n": range(7),
                "value": [
                    float("nan"),
                    float("inf"),
                    -float("inf"),
                    -0.0,
                    5e-324,
                    1.0000000000000002,
                    None,
                ],
            }
        )
        wh._copy_rows("gold.bits_reference", frame.columns, frame.iter_rows())
        wh.conn.commit()
        wh._insert_frame("gold_bits_candidate", frame)
        query = "SELECT n, encode(float8send(value), 'hex') AS bits FROM {} ORDER BY n"
        assert wh.query(query.format("gold_bits_candidate")) == wh.query(
            query.format("gold_bits_reference")
        )
        wh.conn.execute("CREATE TABLE gold_null_frame(label TEXT)")
        assert (
            wh._insert_frame("gold_null_frame", pl.DataFrame({"label": [None, None]}))
            == 2
        )
        assert wh.query("SELECT * FROM gold_null_frame") == [
            {"label": None},
            {"label": None},
        ]
    finally:
        wh.close()
