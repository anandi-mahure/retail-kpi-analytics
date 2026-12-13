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
