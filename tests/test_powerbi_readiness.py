"""Readiness must expose bad data without changing source data or policy."""

from datetime import date

import pytest

from fred_pipeline import powerbi_readiness as ready
from fred_pipeline.powerbi_reports import REPORTS, EXPORTS

AS_OF = date(2026, 11, 18)


def stats(**overrides):
    return dict(
        rows=10,
        duplicate_groups=0,
        duplicate_rows=0,
        null_key_rows=0,
        min_date="2026-01-01",
        max_date="2026-11-17",
        group_count=2,
        stale_groups=0,
        future_groups=0,
        stale_samples=[],
        **overrides,
    )


def test_contracts_cover_exact_report_inputs():
    assert set(ready.CONTRACTS) == {
        name for tables in REPORTS.values() for name in tables
    }
    for name, contract in ready.CONTRACTS.items():
        cols = {part.split(":")[0] for part in EXPORTS[name][2].split()}
        assert set(contract.keys) <= cols
        assert contract.date_column in cols
    assert ready.CONTRACTS["FactCrossSeriesPIT"].keys == (
        "feature_name",
        "observation_date",
        "basis",
    )
    assert ready.CONTRACTS["FactEquityVol"].keys == (
        "ticker",
        "observation_date",
        "window",
    )


@pytest.mark.parametrize(
    "change,code",
    [
        ({"duplicate_groups": 1, "duplicate_rows": 2}, "duplicate_keys"),
        ({"null_key_rows": 1}, "null_keys"),
        ({"rows": 0, "max_date": None}, "row_count"),
        ({"max_date": "2023-12-01", "stale_groups": 2}, "freshness"),
        ({"max_date": "2026-11-25", "future_groups": 1}, "future_dates"),
    ],
)
def test_invalid_rows_never_ready(change, code):
    s = stats()
    s.update(change)
    result = ready.evaluate_table(
        "FactFundingStress",
        s,
        {"min_rows": 1, "max_age_days": 7, "require_all_groups": True},
        AS_OF,
    )
    assert not result["ready"]
    assert code in {c["check"] for c in result["checks"] if c["status"] == "fail"}


def test_historical_entity_warning_is_visible_and_strictness_is_configurable():
    s = stats()
    s.update(
        stale_groups=1, stale_samples=[{"ticker": "DELISTED", "latest": "2020-01-01"}]
    )
    policy = {"min_rows": 1, "max_age_days": 7, "require_all_groups": False}
    result = ready.evaluate_table("FactEquityReturns", s, policy, AS_OF)
    assert result["ready"] and result["status"] == "warn"
    assert result["stats"]["stale_groups"] == 1
    assert not ready.evaluate_table(
        "FactEquityReturns", s, {**policy, "require_all_groups": True}, AS_OF
    )["ready"]


def test_calendar_checks_coverage_instead_of_age_of_maximum_date():
    s = stats()
    s.update(min_date="1900-01-01", max_date="2030-01-01", as_of_rows=1)
    assert ready.evaluate_table("DimDate", s, {"min_rows": 1}, AS_OF)["ready"]
    s["max_date"] = "2026-11-17"
    assert not ready.evaluate_table("DimDate", s, {"min_rows": 1}, AS_OF)["ready"]


def test_missing_dates_and_schema_errors_fail_instead_of_becoming_zero_duplicates():
    s = stats()
    s.update(max_date=None)
    assert not ready.evaluate_table(
        "FactCredit", s, {"min_rows": 1, "max_age_days": 7}, AS_OF
    )["ready"]
    error = ready.table_error("FactCredit", "UndefinedColumn")
    assert not error["ready"] and error["status"] == "fail"
    assert error["error_type"] == "UndefinedColumn"
    assert error.get("stats") is None


def test_policy_has_cadence_specific_defaults_and_rejects_unknown_fields(tmp_path):
    policy = ready.load_policy()
    assert policy["tables"]["FactEquityFactors"]["max_age_days"] == 75
    assert policy["tables"]["FactFundingStress"]["max_age_days"] == 7
    path = tmp_path / "bad.yml"
    path.write_text("version: 1\ntables:\n  MadeUp: {min_rows: 1}\n")
    with pytest.raises(ValueError):
        ready.load_policy(path)
    path.write_text("version: 1\ndefaults: {min_rows: -1}\n")
    with pytest.raises(ValueError):
        ready.load_policy(path)
    path.write_text('version: 1\ndefaults: {sql: "DELETE FROM x"}\n')
    with pytest.raises(ValueError):
        ready.load_policy(path)


def test_type_compatibility_accepts_legacy_dates_and_booleans_but_not_json():
    assert ready.compatible_type("date", 25)
    assert ready.compatible_type("bool", 23)
    assert not ready.compatible_type("date", 3802)
    assert not ready.compatible_type("float", 17)


def test_fingerprint_distinguishes_endpoints_even_when_private_server_ips_match():
    from types import SimpleNamespace

    class Cursor:
        def fetchone(self):
            return {"db": "macro", "address": "172.18.0.2/32", "port": 5432}

    def connection(host):
        return SimpleNamespace(
            info=SimpleNamespace(host=host, port=55432), execute=lambda sql: Cursor()
        )

    assert ready.postgres_fingerprint(
        connection("warehouse-a")
    ) != ready.postgres_fingerprint(connection("warehouse-b"))


def test_calendar_range_does_not_hide_missing_as_of_row():
    s = stats()
    s.update(min_date="1900-01-01", max_date="2030-01-01", as_of_rows=0)
    assert not ready.evaluate_table("DimDate", s, {"min_rows": 1}, AS_OF)["ready"]


def test_role_with_schema_creation_is_not_a_readonly_export_identity():
    from types import SimpleNamespace

    class Cursor:
        def __init__(self, row):
            self.row = row

        def fetchone(self):
            return self.row

    def execute(query):
        if "FROM pg_roles" in query:
            return Cursor(
                {
                    "role": "reader",
                    "read_only": "on",
                    "rolsuper": False,
                    "rolcreatedb": False,
                    "rolcreaterole": False,
                    "rolreplication": False,
                    "rolbypassrls": False,
                }
            )
        if "FROM pg_namespace" in query:
            return Cursor({"n": 1})
        if "FROM pg_class" in query:
            return Cursor({"n": 0})
        return Cursor({"db": "macro", "address": "127.0.0.1", "port": 5432})

    c = SimpleNamespace(
        execute=execute, info=SimpleNamespace(host="localhost", port=5432)
    )
    with pytest.raises(ready.ReadOnlyIdentityError):
        ready.check_identity(c)
