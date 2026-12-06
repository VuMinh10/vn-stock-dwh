-- Secondary B-Tree Indexes phục vụ truy vấn CN05 (Screener), CN06 (Chart), CN07 (Telegram Alert)
CREATE INDEX IF NOT EXISTS idx_fact_prices_date_rsi_vol
    ON dwh.fact_daily_prices (date_key, rsi_14, vol_ratio_20d);

CREATE INDEX IF NOT EXISTS idx_fact_prices_symbol_date
    ON dwh.fact_daily_prices (symbol, date_key DESC);

CREATE INDEX IF NOT EXISTS idx_fact_ratios_symbol_yq
    ON dwh.fact_financial_ratios (symbol, year DESC, quarter DESC);

CREATE INDEX IF NOT EXISTS idx_dim_company_exchange_industry
    ON dwh.dim_company (exchange, industry_name);

ANALYZE dwh.dim_company;
ANALYZE dwh.dim_date;
ANALYZE dwh.fact_daily_prices;
ANALYZE dwh.fact_financial_ratios;
