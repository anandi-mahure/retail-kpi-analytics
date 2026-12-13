-- ============================================================
-- RETAIL KPI ANALYTICS SYSTEM
-- Script 01: Schema Creation
-- Target: a warehouse with schemas (PostgreSQL, SQL Server, Databricks)
-- On SQLite, skip this script: python/load_to_database.py creates
-- the same tables without the bronze. prefix (SQLite has no schemas).
-- Columns match data/generate_synthetic_data.py exactly;
-- tests/test_retail_pipeline.py fails if they drift apart.
-- ============================================================

-- Bronze schema: raw ingested data, never modified
CREATE SCHEMA IF NOT EXISTS bronze;
-- Silver schema: cleaned and validated data
CREATE SCHEMA IF NOT EXISTS silver;
-- Gold schema: star schema for Power BI
CREATE SCHEMA IF NOT EXISTS gold;

-- Bronze: raw transactions (one row per basket line)
CREATE TABLE bronze.fact_transactions (
    transaction_id      BIGINT,
    date_id             INT,
    store_id            INT,
    product_id          INT,
    quantity            INT,
    unit_price          DECIMAL(8,2),
    transaction_hour    INT,
    is_promotion        BOOLEAN
);

CREATE TABLE bronze.dim_date (
    date_id             INT,
    full_date           DATE,
    day_of_week         VARCHAR(10),
    day_number          INT,
    week_number         INT,
    fiscal_week         INT,
    month_number        INT,
    month_name          VARCHAR(10),
    quarter             INT,
    year                INT,
    is_weekend          BOOLEAN,
    is_bank_holiday     BOOLEAN
);

CREATE TABLE bronze.dim_store (
    store_id            INT,
    store_name          VARCHAR(50),
    region              VARCHAR(50),
    store_format        VARCHAR(20),
    store_size_sqft     INT,
    manager_email       VARCHAR(100),
    open_date           DATE
);

CREATE TABLE bronze.dim_product (
    product_id          INT,
    product_name        VARCHAR(100),
    category            VARCHAR(50),
    subcategory         VARCHAR(50),
    unit_cost           DECIMAL(8,2),
    is_active           BOOLEAN
);

CREATE TABLE bronze.fact_labour (
    labour_id           INT,
    date_id             INT,
    store_id            INT,
    hours_scheduled     DECIMAL(6,1),
    hours_worked        DECIMAL(6,1),
    hourly_rate         DECIMAL(6,2),
    total_labour_cost   DECIMAL(10,2),
    headcount           INT
);

CREATE TABLE bronze.fact_shrinkage (
    shrinkage_id        INT,
    date_id             INT,
    store_id            INT,
    product_id          INT,
    shrinkage_value     DECIMAL(10,2),
    shrinkage_units     INT,
    cause_code          VARCHAR(20),
    detected_by         VARCHAR(20)
);
