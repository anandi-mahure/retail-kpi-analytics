"""
Tests for the retail KPI pipeline.

Every test runs the real code: the real loader and the real SQL files in sql/.
Fixtures and the expected answers are in conftest.py.
"""

import sqlite3

from conftest import clean_tables, load_duckdb, load_sqlite, run_section

DQ = "02_data_quality_validation.sql"


# ---------------------------------------------------------------------------
# Loader: python/load_to_database.py
# ---------------------------------------------------------------------------

def test_loader_loads_every_table(tmp_path):
    db_path, rows = load_sqlite(tmp_path, clean_tables())
    assert rows == 42 + 2 + 3 + 84 + 84 + 12

    con = sqlite3.connect(db_path)
    tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    con.close()
    assert tables == {"dim_date", "dim_store", "dim_product",
                      "fact_transactions", "fact_labour", "fact_shrinkage"}


def test_loader_keeps_generator_columns(tmp_path):
    db_path, _ = load_sqlite(tmp_path, clean_tables())
    con = sqlite3.connect(db_path)
    cols = [r[1] for r in con.execute("PRAGMA table_info(fact_transactions)")]
    con.close()
    assert cols == ["transaction_id", "date_id", "store_id", "product_id",
                    "quantity", "unit_price", "transaction_hour", "is_promotion"]


# ---------------------------------------------------------------------------
# Data quality: sql/02_data_quality_validation.sql
# ---------------------------------------------------------------------------

def test_dq_checks_pass_on_clean_data(clean_db):
    for header, col in [("CHECK 1", "null_count"), ("CHECK 2", "record_count"),
                        ("CHECK 3", "duplicate_count"), ("CHECK 4", "count")]:
        result = run_section(clean_db, DQ, header)
        assert (result[col] == 0).all(), f"{header} flagged clean data"


def test_orphan_check_catches_unknown_store(dirty_db):
    result = run_section(dirty_db, DQ, "CHECK 2").set_index("issue_type")["record_count"]
    assert result["Orphan: transaction → store"] == 1
    assert result["Orphan: transaction → product"] == 0


def test_duplicate_check_catches_repeated_transaction_id(dirty_db):
    result = run_section(dirty_db, DQ, "CHECK 3").set_index("issue")["duplicate_count"]
    assert result["Duplicate transaction_ids"] == 1


def test_impossible_values_check_catches_zero_quantity(dirty_db):
    result = run_section(dirty_db, DQ, "CHECK 4").set_index("issue")["count"]
    assert result["Zero or negative quantity"] == 1
    assert result["Zero or negative unit_price"] == 0


def test_calendar_check_passes_on_full_calendar(clean_db):
    assert run_section(clean_db, DQ, "CHECK 5").empty


def test_calendar_check_finds_a_missing_day():
    tables = clean_tables()
    tables["dim_date"] = tables["dim_date"].drop(index=10)  # 2024-01-11
    con = load_duckdb(tables)
    gaps = run_section(con, DQ, "CHECK 5")
    con.close()
    assert len(gaps) == 1
    assert gaps["gap_days"].iloc[0] == 2


# ---------------------------------------------------------------------------
# KPIs: sql/03_kpi_labour_cost.sql
# ---------------------------------------------------------------------------

KPI = "03_kpi_labour_cost.sql"


def test_weekly_net_sales_per_store(clean_db):
    result = run_section(clean_db, KPI, "KPI 1")
    assert len(result) == 6 * 2  # 6 weeks x 2 stores
    sales = result.groupby("store_name")["net_sales"].unique()
    assert list(sales["London Islington"]) == [140.0]  # £20 x 7 days
    assert list(sales["Cardiff Bay"]) == [105.0]       # £15 x 7 days


def test_labour_cost_status(clean_db):
    result = run_section(clean_db, KPI, "KPI 2")
    by_store = result.groupby("store_name").first()
    assert by_store.loc["London Islington", "labour_cost_pct"] == 10.5
    assert by_store.loc["London Islington", "labour_status"].endswith("ON TARGET")
    assert by_store.loc["Cardiff Bay", "labour_cost_pct"] == 20.0
    assert by_store.loc["Cardiff Bay", "labour_status"].endswith("OVERSPEND")


def test_week_on_week_variance(clean_db):
    result = run_section(clean_db, KPI, "KPI 3")
    first_week = result[result["fiscal_week"] == 1]
    later_weeks = result[result["fiscal_week"] > 1]
    assert first_week["prior_week_sales"].isna().all()  # nothing to compare to
    assert (later_weeks["variance_pct"] == 0).all()      # flat sales


def test_duplicates_inflate_sales_when_not_caught(dirty_db):
    """Why CHECK 3 runs before the KPIs: one duplicate row adds £20 of fake sales."""
    result = run_section(dirty_db, KPI, "KPI 1")
    week_1 = result[(result["fiscal_week"] == 1) & (result["store_name"] == "London Islington")]
    assert week_1["net_sales"].iloc[0] == 160.0  # 140 real + 20 duplicate


# ---------------------------------------------------------------------------
# Shrinkage anomalies: sql/04_shrinkage_anomaly_detection.sql
# ---------------------------------------------------------------------------

SHRINK = "04_shrinkage_anomaly_detection.sql"


def test_shrinkage_spike_is_flagged_critical(clean_db):
    alerts = run_section(clean_db, SHRINK, "STEP 1")
    assert len(alerts) == 1  # store 2 is flat, store 1 weeks 1-5 are normal
    alert = alerts.iloc[0]
    assert alert["store_name"] == "London Islington"
    assert alert["fiscal_week"] == 6
    assert alert["normal_£"] == 100.0  # mean of weeks 1-5
    assert alert["alert_level"].endswith("Investigate immediately")


def test_spike_without_four_weeks_history_is_not_scored():
    tables = clean_tables()
    shrink = tables["fact_shrinkage"]
    week_2_store_1 = (shrink["store_id"] == 1) & (shrink["shrinkage_id"] == 3)
    shrink.loc[week_2_store_1, "shrinkage_value"] = 5000
    con = load_duckdb(tables)
    alerts = run_section(con, SHRINK, "STEP 1")
    con.close()
    assert 2 not in set(alerts["fiscal_week"])  # only 1 week of history in week 2


# ---------------------------------------------------------------------------
# Schema: sql/01_create_schema.sql must describe the data that is generated
# ---------------------------------------------------------------------------

def test_schema_ddl_matches_generated_columns():
    import re
    from conftest import ROOT

    ddl = (ROOT / "sql" / "01_create_schema.sql").read_text(encoding="utf-8")
    tables = dict(re.findall(r"CREATE TABLE bronze\.(\w+) \((.*?)\n\);", ddl, flags=re.S))
    for name, df in clean_tables().items():
        ddl_cols = [line.split()[0] for line in tables[name].strip().splitlines()]
        assert ddl_cols == list(df.columns), f"bronze.{name} DDL out of date"
