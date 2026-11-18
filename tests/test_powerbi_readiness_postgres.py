"""SQL behavior in the existing disposable PostgreSQL fixture."""

from datetime import date

import pytest
from tests.test_postgres_warehouse import postgres_dsn as postgres_dsn
from fred_pipeline.powerbi_readiness import (
    inspect_table,
    check_identity,
    ReadOnlyIdentityError,
)


@pytest.fixture
def connection(postgres_dsn):  # noqa: F811 - pytest injects the imported fixture
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(postgres_dsn) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS gold")
        yield conn


def test_normalized_composite_duplicates_and_blank_keys_are_found_by_sql(connection):
    connection.execute(
        'CREATE TABLE gold.realized_volatility(ticker text,observation_date text,"window" text,realized_vol_pct float8)'
    )
    for row in [
        ("SPY", "2026-11-17", "21", 10),
        ("SPY", "2026-11-17T12:00:00", "021", 11),
        ("SPY", "2026-11-17", "63", 12),
        ("", "2026-11-17", "21", 13),
    ]:
        connection.execute(
            "INSERT INTO gold.realized_volatility VALUES (%s,%s,%s,%s)", row
        )
    result = inspect_table(
        connection,
        "FactEquityVol",
        {"min_rows": 1, "max_age_days": 7, "future_tolerance_days": 1},
        date(2026, 11, 18),
    )
    assert result["stats"]["rows"] == 4
    assert result["stats"]["duplicate_groups"] == 1
    assert result["stats"]["duplicate_rows"] == 1
    assert result["stats"]["null_key_rows"] == 1
    assert result["stats"]["key_samples"]
    assert not result["ready"]


def test_fedwire_filter_precedes_counts_and_uniqueness(connection):
    connection.execute(
        "CREATE TABLE gold.market_calendar(calendar_name text,calendar_date text,is_business_day int,holiday_name text,day_type text)"
    )
    connection.execute(
        "INSERT INTO gold.market_calendar VALUES ('FEDWIRE','2026-11-18',1,NULL,'business'),('TARGET','2026-11-18',1,NULL,'business')"
    )
    result = inspect_table(
        connection,
        "DimFedwire",
        {"min_rows": 1, "max_age_days": 7, "future_tolerance_days": 1},
        date(2026, 11, 18),
    )
    assert result["ready"]
    assert result["stats"]["rows"] == 1 and result["stats"]["duplicate_groups"] == 0


def test_numeric_keys_match_export_integer_truncation(connection):
    connection.execute(
        'CREATE TABLE gold.realized_volatility(ticker text,observation_date date,"window" numeric,realized_vol_pct float8)'
    )
    connection.execute(
        "INSERT INTO gold.realized_volatility VALUES ('SPY','2026-11-17',21.1,10),('SPY','2026-11-17',21.9,11)"
    )
    result = inspect_table(
        connection,
        "FactEquityVol",
        {"min_rows": 1, "max_age_days": 7, "future_tolerance_days": 1},
        date(2026, 11, 18),
    )
    assert result["stats"]["duplicate_groups"] == 1
    assert result["stats"]["duplicate_rows"] == 1


def test_json_schema_drift_is_rejected_before_statistics(connection):
    connection.execute(
        'CREATE TABLE gold.realized_volatility(ticker text,observation_date text,"window" int,realized_vol_pct jsonb)'
    )
    with pytest.raises(ValueError, match="schema"):
        inspect_table(
            connection,
            "FactEquityVol",
            {"min_rows": 1, "max_age_days": 7, "future_tolerance_days": 1},
            date(2026, 11, 18),
        )


def test_readonly_transaction_does_not_certify_a_superuser_identity(connection):
    connection.commit()
    connection.execute("SET TRANSACTION READ ONLY")
    with pytest.raises(ReadOnlyIdentityError):
        check_identity(connection)
