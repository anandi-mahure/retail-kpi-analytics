# Retail KPI Pipeline

[![tests](https://github.com/anandi-mahure/retail-kpi-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/anandi-mahure/retail-kpi-analytics/actions/workflows/ci.yml)

Which week of stock loss should a store manager worry about? This project builds a star schema from two years of retail data, checks its quality, then compares each store with its own recent history.

On 715,536 synthetic transactions across 10 stores, it flags 48 unusual store-weeks, 7 of them critical. The clearest is Manchester Central in week 20 of 2025: 23.8 standard deviations above its usual level. [Change the rule yourself in the live demo](https://anandi-mahure.netlify.app/#engine).

## How it works

![Generate, load, check, measure, alert](architecture/pipeline_diagram.png)

| Step | What it does | Code |
| --- | --- | --- |
| Generate | Two years of sales, labour and stock loss with seasonal patterns and bank holidays | [`generate_synthetic_data.py`](data/generate_synthetic_data.py) |
| Load | Three fact tables and three dimensions into SQLite | [`load_to_database.py`](python/load_to_database.py) |
| Check | Seven checks: nulls, orphans, duplicates, impossible values, missing days, store coverage, labour against sales | [`02_data_quality_validation.sql`](sql/02_data_quality_validation.sql) |
| Measure | Weekly sales, labour cost %, week-on-week change, top products | [`03_kpi_labour_cost.sql`](sql/03_kpi_labour_cost.sql) |
| Alert | Scores each week against the same store's previous 12 weeks | [`04_shrinkage_anomaly_detection.sql`](sql/04_shrinkage_anomaly_detection.sql) |

[`01_create_schema.sql`](sql/01_create_schema.sql) holds bronze, silver and gold table definitions for a warehouse. The SQLite load does not use it.

## Two decisions that matter

- **Each store is its own baseline.** A big city store and a small one lose different amounts in a normal week. One national average would flag the big store every week and miss the small one.
- **The current week is never in its own baseline.** The window is `ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING`. Including the current week lets a spike raise the average it is judged against.

## Results

| Measure | Value |
| --- | --- |
| Transactions | 715,536 |
| Total sales | £5,422,618 |
| Average basket | £7.58 |
| Store-weeks flagged | 48: 7 critical, 7 high, 20 elevated, 14 unusually low |
| Orphans, duplicates, missing days | 0 |

## Run it

Needs Python 3.10+.

```bash
pip install -r requirements.txt
python data/generate_synthetic_data.py
python python/load_to_database.py
pytest
```

SQLite has no `STDDEV`, so run file `04` in DuckDB, PostgreSQL, SQL Server or Databricks.

15 tests run the real loader and the real SQL against a tiny dataset, small enough to work out every answer by hand. One set of data has a defect of each kind injected, and each one has to be caught.

## Limits

- The data is synthetic and the anomalies were planted, so this proves the logic, not real-world accuracy.
- There is no dashboard in this repo. The tables are shaped for one.

---

Built by Anandi Mahure. [Portfolio](https://anandi-mahure.netlify.app) | [LinkedIn](https://www.linkedin.com/in/anandi-mahure/)
