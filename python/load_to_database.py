"""
Retail KPI Analytics System — ETL Loader
Loads generated CSV files into SQLite database for SQL analysis

Usage:
    python python/load_to_database.py

Requires: pandas, sqlalchemy
    pip install pandas sqlalchemy

SQLite has no schemas, so tables load as plain names (fact_transactions,
dim_store, ...). These are the names sql/02-04 query.
"""

import os

import pandas as pd
from sqlalchemy import create_engine

DATA_DIR = "data/generated"
DB_PATH = "data/retail_kpi.db"

TABLES = [
    "dim_date",
    "dim_store",
    "dim_product",
    "fact_transactions",
    "fact_labour",
    "fact_shrinkage",
]


def load_table(engine, filepath, table_name):
    df = pd.read_csv(filepath)
    df.to_sql(table_name, engine, if_exists="replace", index=False)
    print(f"  Loaded {len(df):,} rows → {table_name}")
    return len(df)


def main(data_dir=DATA_DIR, db_path=DB_PATH):
    engine = create_engine(f"sqlite:///{db_path}")
    print(f"Loading data to {db_path}")

    total = 0
    for table_name in TABLES:
        filepath = os.path.join(data_dir, f"{table_name}.csv")
        if os.path.exists(filepath):
            total += load_table(engine, filepath, table_name)
        else:
            print(f"  WARNING: {filepath} not found — run generate_synthetic_data.py first")

    engine.dispose()
    print(f"\nTotal rows loaded: {total:,}")
    print("Database ready. Open a SQL client pointed at:", db_path)
    return total


if __name__ == "__main__":
    main()
