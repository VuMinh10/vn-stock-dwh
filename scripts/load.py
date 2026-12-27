import argparse
import io
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "load.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)

PROCESSED_ROOT = Path("data/processed")


def get_db_engine():
    user = os.getenv("POSTGRES_USER", "dwh_admin")
    password = os.getenv("POSTGRES_PASSWORD", "dwh_secret_2026")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "vn_stock_dwh")
    db_url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"
    return create_engine(db_url)


def get_latest_processed_dir() -> Path:
    batches = [
        d for d in PROCESSED_ROOT.iterdir()
        if d.is_dir() and d.name.isdigit() and (d / "fact_daily_prices.parquet").exists()
    ]
    if not batches:
        raise FileNotFoundError(f"Không tìm thấy batch processed hợp lệ trong {PROCESSED_ROOT}")
    return sorted(batches)[-1]


def copy_df_to_temp(cur, df: pd.DataFrame, temp_table: str, chunk_size: int = 100_000) -> None:
    if df.empty:
        return
    copy_sql = f"COPY {temp_table} FROM STDIN WITH (FORMAT CSV, NULL '')"
    for start in range(0, len(df), chunk_size):
        chunk = df.iloc[start : start + chunk_size]
        buf = io.StringIO()
        chunk.to_csv(buf, index=False, header=False, na_rep="")
        buf.seek(0)
        cur.copy_expert(copy_sql, buf)


def load_dim_company(cur, batch_dir: Path) -> int:
    df = pd.read_parquet(batch_dir / "dim_company.parquet")[
        ["symbol", "company_name", "exchange", "industry_name", "is_active"]
    ].copy()
    df["is_active"] = df["is_active"].astype(bool)

    cur.execute("""
        CREATE TEMP TABLE tmp_dim_company (
            symbol VARCHAR(10),
            company_name VARCHAR(255),
            exchange VARCHAR(15),
            industry_name VARCHAR(150),
            is_active BOOLEAN
        ) ON COMMIT DROP;
    """)
    copy_df_to_temp(cur, df, "tmp_dim_company")

    cur.execute("""
        INSERT INTO dwh.dim_company (
            symbol, company_name, exchange, industry_name, is_active, updated_at
        )
        SELECT
            symbol, company_name, exchange, industry_name, is_active, CURRENT_TIMESTAMP
        FROM tmp_dim_company
        ON CONFLICT (symbol) DO UPDATE SET
            company_name = EXCLUDED.company_name,
            exchange = EXCLUDED.exchange,
            industry_name = EXCLUDED.industry_name,
            is_active = EXCLUDED.is_active,
            updated_at = CURRENT_TIMESTAMP;
    """)
    affected = cur.rowcount
    logger.info(f"[dim_company] Upserted {affected} rows.")
    return affected


def load_dim_date(cur, batch_dir: Path) -> int:
    cols = [
        "date_key",
        "full_date",
        "day_of_week",
        "day_name",
        "month",
        "quarter",
        "year",
        "is_weekend",
        "is_trading_day",
    ]
    df = pd.read_parquet(batch_dir / "dim_date.parquet")[cols].copy()
    for int_col in ("date_key", "day_of_week", "month", "quarter", "year"):
        df[int_col] = df[int_col].astype("int64")
    df["is_weekend"] = df["is_weekend"].astype(bool)
    df["is_trading_day"] = df["is_trading_day"].astype(bool)

    df_p_dates = pd.read_parquet(batch_dir / "fact_daily_prices.parquet", columns=["date_key"])
    min_dk = int(df_p_dates["date_key"].min()) if not df_p_dates.empty else 0
    max_dk = int(df_p_dates["date_key"].max()) if not df_p_dates.empty else 99991231

    cur.execute("""
        CREATE TEMP TABLE tmp_dim_date (
            date_key INT,
            full_date DATE,
            day_of_week SMALLINT,
            day_name VARCHAR(15),
            month SMALLINT,
            quarter SMALLINT,
            year SMALLINT,
            is_weekend BOOLEAN,
            is_trading_day BOOLEAN
        ) ON COMMIT DROP;
    """)
    copy_df_to_temp(cur, df, "tmp_dim_date")

    cur.execute(
        """
        INSERT INTO dwh.dim_date (
            date_key, full_date, day_of_week, day_name,
            month, quarter, year, is_weekend, is_trading_day
        )
        SELECT
            date_key, full_date, day_of_week, day_name,
            month, quarter, year, is_weekend, is_trading_day
        FROM tmp_dim_date
        ON CONFLICT (date_key) DO UPDATE SET
            full_date = EXCLUDED.full_date,
            day_of_week = EXCLUDED.day_of_week,
            day_name = EXCLUDED.day_name,
            month = EXCLUDED.month,
            quarter = EXCLUDED.quarter,
            year = EXCLUDED.year,
            is_weekend = EXCLUDED.is_weekend,
            is_trading_day = CASE
                WHEN EXCLUDED.date_key BETWEEN %s AND %s THEN EXCLUDED.is_trading_day
                ELSE dwh.dim_date.is_trading_day
            END;
        """,
        (min_dk, max_dk),
    )
    affected = cur.rowcount
    logger.info(f"[dim_date] Upserted {affected} rows.")
    return affected


def load_fact_daily_prices(cur, batch_dir: Path) -> int:
    cols = [
        "symbol",
        "date_key",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "volume",
        "ma_20",
        "ma_50",
        "rsi_14",
        "bb_upper",
        "bb_lower",
        "vol_ratio_20d",
    ]
    df = pd.read_parquet(batch_dir / "fact_daily_prices.parquet")[cols].copy()
    df["date_key"] = df["date_key"].astype("int64")
    df["volume"] = df["volume"].astype("int64")

    cur.execute("""
        CREATE TEMP TABLE tmp_fact_daily_prices (
            symbol VARCHAR(10),
            date_key INT,
            open_price NUMERIC(12, 2),
            high_price NUMERIC(12, 2),
            low_price NUMERIC(12, 2),
            close_price NUMERIC(12, 2),
            volume BIGINT,
            ma_20 NUMERIC(12, 2),
            ma_50 NUMERIC(12, 2),
            rsi_14 NUMERIC(6, 2),
            bb_upper NUMERIC(12, 2),
            bb_lower NUMERIC(12, 2),
            vol_ratio_20d NUMERIC(8, 2)
        ) ON COMMIT DROP;
    """)
    copy_df_to_temp(cur, df, "tmp_fact_daily_prices")

    cur.execute("""
        INSERT INTO dwh.fact_daily_prices (
            company_key, date_key, symbol,
            open_price, high_price, low_price, close_price, volume,
            ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d
        )
        SELECT
            c.company_key, t.date_key, t.symbol,
            t.open_price, t.high_price, t.low_price, t.close_price, t.volume,
            t.ma_20, t.ma_50, t.rsi_14, t.bb_upper, t.bb_lower, t.vol_ratio_20d
        FROM tmp_fact_daily_prices t
        INNER JOIN dwh.dim_company c ON c.symbol = t.symbol
        ON CONFLICT (company_key, date_key) DO UPDATE SET
            symbol = EXCLUDED.symbol,
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            volume = EXCLUDED.volume,
            ma_20 = COALESCE(EXCLUDED.ma_20, dwh.fact_daily_prices.ma_20),
            ma_50 = COALESCE(EXCLUDED.ma_50, dwh.fact_daily_prices.ma_50),
            rsi_14 = COALESCE(EXCLUDED.rsi_14, dwh.fact_daily_prices.rsi_14),
            bb_upper = COALESCE(EXCLUDED.bb_upper, dwh.fact_daily_prices.bb_upper),
            bb_lower = COALESCE(EXCLUDED.bb_lower, dwh.fact_daily_prices.bb_lower),
            vol_ratio_20d = COALESCE(EXCLUDED.vol_ratio_20d, dwh.fact_daily_prices.vol_ratio_20d);
    """)
    affected = cur.rowcount
    logger.info(f"[fact_daily_prices] Upserted {affected} rows.")
    return affected


def load_fact_financial_ratios(cur, batch_dir: Path) -> int:
    ratios_file = batch_dir / "fact_financial_ratios.parquet"
    if not ratios_file.exists():
        logger.warning("[fact_financial_ratios] Parquet file not found, skipping.")
        return 0

    cols = [
        "symbol",
        "year",
        "quarter",
        "pe_ratio",
        "pb_ratio",
        "roe",
        "roa",
        "eps",
        "debt_to_equity",
    ]
    df = pd.read_parquet(ratios_file)[cols].copy()
    if df.empty:
        return 0

    df["year"] = df["year"].astype("int64")
    df["quarter"] = df["quarter"].astype("int64")

    cur.execute("""
        CREATE TEMP TABLE tmp_fact_financial_ratios (
            symbol VARCHAR(10),
            year SMALLINT,
            quarter SMALLINT,
            pe_ratio NUMERIC(10, 2),
            pb_ratio NUMERIC(10, 2),
            roe NUMERIC(8, 4),
            roa NUMERIC(8, 4),
            eps NUMERIC(12, 2),
            debt_to_equity NUMERIC(10, 2)
        ) ON COMMIT DROP;
    """)
    copy_df_to_temp(cur, df, "tmp_fact_financial_ratios")

    cur.execute("""
        INSERT INTO dwh.fact_financial_ratios (
            company_key, symbol, year, quarter,
            pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity, updated_at
        )
        SELECT
            c.company_key, t.symbol, t.year, t.quarter,
            t.pe_ratio, t.pb_ratio, t.roe, t.roa, t.eps, t.debt_to_equity, CURRENT_TIMESTAMP
        FROM tmp_fact_financial_ratios t
        INNER JOIN dwh.dim_company c ON c.symbol = t.symbol
        ON CONFLICT (company_key, year, quarter) DO UPDATE SET
            symbol = EXCLUDED.symbol,
            pe_ratio = COALESCE(EXCLUDED.pe_ratio, dwh.fact_financial_ratios.pe_ratio),
            pb_ratio = COALESCE(EXCLUDED.pb_ratio, dwh.fact_financial_ratios.pb_ratio),
            roe = COALESCE(EXCLUDED.roe, dwh.fact_financial_ratios.roe),
            roa = COALESCE(EXCLUDED.roa, dwh.fact_financial_ratios.roa),
            eps = COALESCE(EXCLUDED.eps, dwh.fact_financial_ratios.eps),
            debt_to_equity = COALESCE(EXCLUDED.debt_to_equity, dwh.fact_financial_ratios.debt_to_equity),
            updated_at = CURRENT_TIMESTAMP;
    """)
    affected = cur.rowcount
    logger.info(f"[fact_financial_ratios] Upserted {affected} rows.")
    return affected


def read_transform_summary(batch_dir: Path) -> dict[str, Any]:
    summary_file = batch_dir / "transform_summary.json"
    if summary_file.exists():
        return json.loads(summary_file.read_text(encoding="utf-8"))

    rejected_file = batch_dir / "rejected_prices.parquet"
    rejected_cnt = len(pd.read_parquet(rejected_file)) if rejected_file.exists() else 0
    return {
        "batch_date": batch_dir.name,
        "symbols_count": 0,
        "rejected_prices": rejected_cnt,
    }


def write_pipeline_log(
    engine,
    batch_date: str,
    step_name: str,
    status: str,
    symbols_processed: int,
    rows_loaded: int,
    rows_rejected: int,
    duration_seconds: float,
    error_message: str | None = None,
) -> None:
    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dwh.etl_pipeline_logs (
                    batch_date, step_name, status,
                    symbols_processed, rows_loaded, rows_rejected,
                    duration_seconds, error_message
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    batch_date,
                    step_name,
                    status,
                    symbols_processed,
                    rows_loaded,
                    rows_rejected,
                    round(duration_seconds, 2),
                    error_message,
                ),
            )
        raw_conn.commit()
    finally:
        raw_conn.close()


def run_load(batch_dir: Path) -> None:
    t0 = time.perf_counter()
    summary = read_transform_summary(batch_dir)
    batch_date = batch_dir.name
    symbols_processed = int(summary.get("symbols_count", 0))
    rows_rejected = int(summary.get("rejected_prices", 0))

    engine = get_db_engine()
    raw_conn = engine.raw_connection()

    try:
        logger.info(f"Starting DWH bulk upsert for batch {batch_date}...")
        with raw_conn.cursor() as cur:
            load_dim_company(cur, batch_dir)
            load_dim_date(cur, batch_dir)
            prices_loaded = load_fact_daily_prices(cur, batch_dir)
            ratios_loaded = load_fact_financial_ratios(cur, batch_dir)

        raw_conn.commit()
        duration = time.perf_counter() - t0
        total_fact_rows = prices_loaded + ratios_loaded

        write_pipeline_log(
            engine=engine,
            batch_date=batch_date,
            step_name="LOAD_DWH",
            status="SUCCESS",
            symbols_processed=symbols_processed,
            rows_loaded=total_fact_rows,
            rows_rejected=rows_rejected,
            duration_seconds=duration,
            error_message=None,
        )
        logger.info(
            f"Load completed in {duration:.2f}s | "
            f"prices={prices_loaded}, ratios={ratios_loaded}, rejected={rows_rejected}"
        )
    except Exception as exc:
        raw_conn.rollback()
        duration = time.perf_counter() - t0
        logger.error(f"Load failed after {duration:.2f}s: {exc}")
        try:
            write_pipeline_log(
                engine=engine,
                batch_date=batch_date,
                step_name="LOAD_DWH",
                status="FAILED",
                symbols_processed=symbols_processed,
                rows_loaded=0,
                rows_rejected=rows_rejected,
                duration_seconds=duration,
                error_message=str(exc)[:1000],
            )
        except Exception as log_exc:
            logger.error(f"Could not write failure record to etl_pipeline_logs: {log_exc}")
        raise
    finally:
        raw_conn.close()
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(description="Bulk load & idempotent upsert into PostgreSQL DWH")
    parser.add_argument("--batch-date", type=str, default="", help="Batch YYYYMMDD")
    args = parser.parse_args()

    batch_dir = PROCESSED_ROOT / args.batch_date if args.batch_date else get_latest_processed_dir()
    if not batch_dir.exists():
        raise FileNotFoundError(f"Thư mục processed không tồn tại: {batch_dir}")

    run_load(batch_dir)


if __name__ == "__main__":
    main()
