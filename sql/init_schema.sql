CREATE SCHEMA IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.dim_company (
    company_key SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL UNIQUE,
    company_name VARCHAR(255),
    exchange VARCHAR(15) NOT NULL,
    industry_name VARCHAR(150),
    is_active BOOLEAN DEFAULT TRUE,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dwh.dim_date (
    date_key INT PRIMARY KEY, -- YYYYMMDD
    full_date DATE NOT NULL UNIQUE,
    day_of_week SMALLINT NOT NULL, -- 1: Mon -> 7: Sun
    day_name VARCHAR(15) NOT NULL,
    month SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL,
    year SMALLINT NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_trading_day BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices (
    price_id BIGSERIAL,
    company_key INT NOT NULL REFERENCES dwh.dim_company(company_key),
    date_key INT NOT NULL REFERENCES dwh.dim_date(date_key),
    symbol VARCHAR(10) NOT NULL,
    open_price NUMERIC(12, 2) NOT NULL,
    high_price NUMERIC(12, 2) NOT NULL,
    low_price NUMERIC(12, 2) NOT NULL,
    close_price NUMERIC(12, 2) NOT NULL,
    volume BIGINT NOT NULL CHECK (volume >= 0),
    ma_20 NUMERIC(12, 2),
    ma_50 NUMERIC(12, 2),
    rsi_14 NUMERIC(6, 2),
    bb_upper NUMERIC(12, 2),
    bb_lower NUMERIC(12, 2),
    vol_ratio_20d NUMERIC(8, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_fact_daily_prices PRIMARY KEY (price_id, date_key),
    CONSTRAINT uq_fact_prices_company_date UNIQUE (company_key, date_key)
) PARTITION BY RANGE (date_key);

CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2020
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20200101) TO (20210101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2021
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20210101) TO (20220101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2022
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20220101) TO (20230101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2023
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20230101) TO (20240101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2024
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20240101) TO (20250101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2025
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20250101) TO (20260101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2026
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20260101) TO (20270101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_2027
    PARTITION OF dwh.fact_daily_prices FOR VALUES FROM (20270101) TO (20280101);
CREATE TABLE IF NOT EXISTS dwh.fact_daily_prices_default
    PARTITION OF dwh.fact_daily_prices DEFAULT;

-- quarter = 0 đại diện cho báo cáo cả năm
CREATE TABLE IF NOT EXISTS dwh.fact_financial_ratios (
    ratio_id BIGSERIAL PRIMARY KEY,
    company_key INT NOT NULL REFERENCES dwh.dim_company(company_key),
    symbol VARCHAR(10) NOT NULL,
    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL CHECK (quarter BETWEEN 0 AND 4),
    pe_ratio NUMERIC(10, 2),
    pb_ratio NUMERIC(10, 2),
    roe NUMERIC(8, 4),
    roa NUMERIC(8, 4),
    eps NUMERIC(12, 2),
    debt_to_equity NUMERIC(10, 2),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_company_period UNIQUE (company_key, year, quarter)
);

CREATE TABLE IF NOT EXISTS dwh.etl_pipeline_logs (
    log_id BIGSERIAL PRIMARY KEY,
    batch_date VARCHAR(15) NOT NULL,
    step_name VARCHAR(50) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'RUNNING')),
    symbols_processed INT DEFAULT 0,
    rows_loaded BIGINT DEFAULT 0,
    rows_rejected BIGINT DEFAULT 0,
    duration_seconds NUMERIC(10, 2) DEFAULT 0,
    error_message TEXT,
    executed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
