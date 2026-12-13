"""
Shared fixtures: a tiny retail dataset with the generator's real columns.

The data is small enough to work out every expected answer by hand:
  - 2 stores x 42 days (6 fiscal weeks) of sales
  - Store 1 sells £20/day, store 2 sells £15/day
  - Store 1 labour is 10.5% of sales, store 2 labour is 20% (overspend)
  - Store 1 shrinkage is ~£100/week, then £400 in week 6 (a spike)

Two ways the data is used:
  - the real loader (python/load_to_database.py) writes it to SQLite
  - the real SQL files in sql/ run against it in DuckDB. SQLite has no
    STDDEV, which sql/04 needs; DuckDB, PostgreSQL and Databricks do.
"""

import sqlite3
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python"))

import load_to_database  # noqa: E402

START = date(2024, 1, 1)  # a Monday
DAYS = 42


def _dates():
    rows = []
    for i in range(DAYS):
        d = START + timedelta(days=i)
        rows.append({
            "date_id": int(d.strftime("%Y%m%d")),
            "full_date": d.isoformat(),
            "day_of_week": d.strftime("%A"),
            "day_number": d.isoweekday(),
            "week_number": i // 7 + 1,
            "fiscal_week": i // 7 + 1,
            "month_number": d.month,
            "month_name": d.strftime("%B"),
            "quarter": 1,
            "year": d.year,
            "is_weekend": d.weekday() >= 5,
            "is_bank_holiday": d == START,
        })
    return pd.DataFrame(rows)


def clean_tables():
    dim_date = _dates()
    date_ids = dim_date["date_id"].tolist()
    mondays = date_ids[::7]

    dim_store = pd.DataFrame([
        (1, "London Islington", "London", "Standard", 4200, "manager1@retail.com", "2020-01-01"),
        (2, "Cardiff Bay", "Wales", "Express", 2100, "manager2@retail.com", "2020-01-01"),
    ], columns=["store_id", "store_name", "region", "store_format",
                "store_size_sqft", "manager_email", "open_date"])

    dim_product = pd.DataFrame([
        (1, "Pasta", "Ambient", "Ambient_sub1", 1.10, True),
        (2, "Milk", "Dairy", "Dairy_sub1", 0.60, True),
        (3, "Bread", "Bakery", "Bakery_sub1", 0.80, True),
    ], columns=["product_id", "product_name", "category", "subcategory",
                "unit_cost", "is_active"])

    tx, labour = [], []
    for d in date_ids:
        tx.append((len(tx) + 1, d, 1, 1, 10, 2.00, 10, False))  # £20
        tx.append((len(tx) + 1, d, 2, 2, 5, 3.00, 14, False))   # £15
        labour.append((len(labour) + 1, d, 1, 8.0, 8.0, 0.2625, 2.10, 1))
        labour.append((len(labour) + 1, d, 2, 8.0, 8.0, 0.375, 3.00, 1))
    fact_transactions = pd.DataFrame(tx, columns=[
        "transaction_id", "date_id", "store_id", "product_id",
        "quantity", "unit_price", "transaction_hour", "is_promotion"])
    fact_labour = pd.DataFrame(labour, columns=[
        "labour_id", "date_id", "store_id", "hours_scheduled",
        "hours_worked", "hourly_rate", "total_labour_cost", "headcount"])

    shrink = []
    for week, (value_1, value_2) in enumerate(
            zip([100, 110, 90, 105, 95, 400], [50] * 6)):
        shrink.append((len(shrink) + 1, mondays[week], 1, 1, value_1, 10, "THEFT", "SYSTEM"))
        shrink.append((len(shrink) + 1, mondays[week], 2, 2, value_2, 5, "WASTE", "STOCKTAKE"))
    fact_shrinkage = pd.DataFrame(shrink, columns=[
        "shrinkage_id", "date_id", "store_id", "product_id",
        "shrinkage_value", "shrinkage_units", "cause_code", "detected_by"])

    return {
        "dim_date": dim_date, "dim_store": dim_store, "dim_product": dim_product,
        "fact_transactions": fact_transactions, "fact_labour": fact_labour,
        "fact_shrinkage": fact_shrinkage,
    }


def dirty_tables():
    """Clean data plus one of each defect that sql/02 must catch."""
    t = clean_tables()
    tx = t["fact_transactions"]
    first_day = int(tx["date_id"].iloc[0])
    extra = pd.DataFrame([
        (1, first_day, 1, 1, 10, 2.00, 10, False),       # duplicate transaction_id
        (9001, first_day, 99, 1, 1, 2.00, 10, False),    # orphan: store 99
        (9002, first_day, 1, 1, 0, 2.00, 10, False),     # zero quantity
    ], columns=tx.columns)
    t["fact_transactions"] = pd.concat([tx, extra], ignore_index=True)
    return t


def load_sqlite(tmp_path, tables):
    """Write the tables as CSVs and load them with the real loader."""
    data_dir = tmp_path / "generated"
    data_dir.mkdir()
    for name, df in tables.items():
        df.to_csv(data_dir / f"{name}.csv", index=False)
    db_path = tmp_path / "retail_kpi.db"
    rows = load_to_database.main(data_dir=str(data_dir), db_path=str(db_path))
    return db_path, rows


def load_duckdb(tables):
    con = duckdb.connect()
    for name, df in tables.items():
        df = df.copy()
        if "full_date" in df:
            df["full_date"] = pd.to_datetime(df["full_date"]).dt.date
        con.register("src", df)
        con.execute(f"CREATE TABLE {name} AS SELECT * FROM src")
        con.unregister("src")
    return con


@pytest.fixture
def clean_db():
    con = load_duckdb(clean_tables())
    yield con
    con.close()


@pytest.fixture
def dirty_db():
    con = load_duckdb(dirty_tables())
    yield con
    con.close()


def run_section(con, sql_file, header):
    """Run the first query after the `-- ── <header>` line of a real SQL file.

    A query can span several headed steps (sql/04 STEP 1-4 is one query),
    so everything up to the next semicolon is taken.
    """
    text = (ROOT / "sql" / sql_file).read_text(encoding="utf-8")
    marker = f"-- ── {header}"
    assert text.count(marker) == 1, f"{header!r} not found once in {sql_file}"
    after = text.split(marker, 1)[1].split("\n", 1)[1]
    body = "\n".join(
        line for line in after.splitlines() if not line.lstrip().startswith("--")
    )
    return con.execute(body.split(";")[0]).df()
