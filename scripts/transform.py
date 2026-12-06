import argparse
import json
import logging
import time
from pathlib import Path

import numpy as np
import pandas as pd

LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "transform.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)

STAGING_ROOT = Path("data/staging")
PROCESSED_ROOT = Path("data/processed")


def get_latest_batch_dir() -> Path:
    batches = [
        d for d in STAGING_ROOT.iterdir()
        if d.is_dir() and d.name.isdigit() and (d / "ohlcv").exists()
    ]
    if not batches:
        raise FileNotFoundError(f"Không tìm thấy batch hợp lệ nào trong {STAGING_ROOT}")
    return sorted(batches)[-1]


def transform_dim_company(batch_dir: Path, out_dir: Path) -> pd.DataFrame:
    ref_dir = batch_dir / "reference"
    df_ex = pd.read_parquet(ref_dir / "exchange.parquet")
    df_ind = pd.read_parquet(ref_dir / "industry.parquet")

    if "icb_level" in df_ind.columns:
        df_ind_lv2 = df_ind[df_ind["icb_level"] == 2].drop_duplicates(subset=["symbol"])
    else:
        df_ind_lv2 = df_ind.drop_duplicates(subset=["symbol"])

    df = df_ex.merge(df_ind_lv2[["symbol", "icb_name"]], on="symbol", how="left")

    df_dim = (
        pd.DataFrame({
            "symbol": df["symbol"].str.strip().str.upper(),
            "company_name": df["organ_name"].fillna(df.get("organ_short_name", "")),
            "exchange": df["exchange"].str.strip().str.upper(),
            "industry_name": df["icb_name"].fillna("Chưa phân loại"),
            "is_active": True,
        })
        .drop_duplicates(subset=["symbol"])
        .sort_values("symbol")
        .reset_index(drop=True)
    )

    df_dim.to_parquet(out_dir / "dim_company.parquet", index=False)
    logger.info(f"[dim_company] {len(df_dim)} rows.")
    return df_dim


def transform_dim_date(
    trading_date_keys: set[int],
    out_dir: Path,
    default_start: str = "2020-01-01",
    default_end: str = "2027-12-31",
) -> pd.DataFrame:
    start_dt = pd.to_datetime(default_start)
    end_dt = pd.to_datetime(default_end)
    if trading_date_keys:
        min_trade_dt = pd.to_datetime(str(min(trading_date_keys)), format="%Y%m%d")
        max_trade_dt = pd.to_datetime(str(max(trading_date_keys)), format="%Y%m%d")
        start_dt = min(start_dt, min_trade_dt)
        end_dt = max(end_dt, max_trade_dt)

    dates = pd.date_range(start=start_dt, end=end_dt, freq="D")
    date_keys = dates.strftime("%Y%m%d").astype(int)
    dow = dates.day_of_week + 1
    is_weekend = dow.isin([6, 7])

    df_date = pd.DataFrame({
        "date_key": date_keys,
        "full_date": dates.date,
        "day_of_week": dow,
        "day_name": dates.strftime("%A"),
        "month": dates.month,
        "quarter": dates.quarter,
        "year": dates.year,
        "is_weekend": is_weekend,
    })

    if trading_date_keys:
        min_hist_key = min(trading_date_keys)
        max_hist_key = max(trading_date_keys)
        in_hist_range = df_date["date_key"].between(min_hist_key, max_hist_key)
        df_date["is_trading_day"] = np.where(
            in_hist_range,
            df_date["date_key"].isin(trading_date_keys),
            ~df_date["is_weekend"],
        )
    else:
        df_date["is_trading_day"] = ~df_date["is_weekend"]

    df_date.to_parquet(out_dir / "dim_date.parquet", index=False)
    logger.info(f"[dim_date] {len(df_date)} days ({start_dt.date()} -> {end_dt.date()}).")
    return df_date


def compute_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()

    rs = avg_gain / avg_loss
    rsi = 100.0 - (100.0 / (1.0 + rs))
    rsi = np.where((avg_loss == 0) & (avg_gain > 0), 100.0, rsi)
    rsi = np.where((avg_loss == 0) & (avg_gain == 0), 50.0, rsi)
    return pd.Series(rsi, index=series.index)


def transform_fact_daily_prices(batch_dir: Path, out_dir: Path) -> tuple[pd.DataFrame, int, int]:
    ohlcv_files = list((batch_dir / "ohlcv").glob("*.parquet"))
    if not ohlcv_files:
        raise FileNotFoundError(f"Không có file OHLCV nào trong {batch_dir / 'ohlcv'}.")

    df_raw = pd.concat([pd.read_parquet(f) for f in ohlcv_files], ignore_index=True)
    initial_rows = len(df_raw)

    dt_series = pd.to_datetime(df_raw["time"])
    if dt_series.dt.tz is not None:
        dt_series = dt_series.dt.tz_convert("Asia/Ho_Chi_Minh")
    df_raw["date_key"] = dt_series.dt.strftime("%Y%m%d").astype(int)
    df_raw["symbol"] = df_raw["symbol"].str.strip().str.upper()

    df_raw = df_raw.sort_values(["symbol", "time"]).drop_duplicates(
        subset=["symbol", "date_key"], keep="last"
    )

    valid_mask = (
        df_raw[["open", "high", "low", "close", "volume"]].notna().all(axis=1)
        & (df_raw["low"] > 0)
        & (df_raw["high"] >= df_raw["low"])
        & (df_raw["open"].between(df_raw["low"], df_raw["high"]))
        & (df_raw["close"].between(df_raw["low"], df_raw["high"]))
        & (df_raw["volume"] >= 0)
    )

    df_rejected = df_raw[~valid_mask]
    rejected_count = len(df_rejected)
    if not df_rejected.empty:
        df_rejected.to_parquet(out_dir / "rejected_prices.parquet", index=False)

    df = df_raw[valid_mask].copy().sort_values(["symbol", "date_key"]).reset_index(drop=True)

    g = df.groupby("symbol", group_keys=False)
    df["ma_20"] = g["close"].rolling(20, min_periods=20).mean().reset_index(level=0, drop=True)
    df["ma_50"] = g["close"].rolling(50, min_periods=50).mean().reset_index(level=0, drop=True)
    df["rsi_14"] = g["close"].apply(compute_rsi, period=14)

    std_20 = g["close"].rolling(20, min_periods=20).std().reset_index(level=0, drop=True)
    df["bb_upper"] = df["ma_20"] + 2.0 * std_20
    df["bb_lower"] = df["ma_20"] - 2.0 * std_20

    vol_ma_20 = g["volume"].rolling(20, min_periods=20).mean().reset_index(level=0, drop=True)
    df["vol_ratio_20d"] = df["volume"] / vol_ma_20.replace(0, np.nan)

    df_fact = pd.DataFrame({
        "symbol": df["symbol"],
        "date_key": df["date_key"],
        "open_price": df["open"].round(2),
        "high_price": df["high"].round(2),
        "low_price": df["low"].round(2),
        "close_price": df["close"].round(2),
        "volume": df["volume"].astype("int64"),
        "ma_20": df["ma_20"].round(2),
        "ma_50": df["ma_50"].round(2),
        "rsi_14": df["rsi_14"].round(2),
        "bb_upper": df["bb_upper"].round(2),
        "bb_lower": df["bb_lower"].round(2),
        "vol_ratio_20d": df["vol_ratio_20d"].clip(upper=999.99).round(2),
    })

    df_fact.to_parquet(out_dir / "fact_daily_prices.parquet", index=False)
    logger.info(
        f"[fact_daily_prices] raw={initial_rows}, valid={len(df_fact)}, rejected={rejected_count}"
    )
    return df_fact, initial_rows, rejected_count


def _parse_eav_financials(eav_frames: list[pd.DataFrame]) -> pd.DataFrame:
    df_raw = pd.concat(eav_frames, ignore_index=True)
    df_raw["symbol"] = df_raw["symbol"].str.strip().str.upper()

    extracted = df_raw["period"].astype(str).str.extract(r"^(\d{4})(?:-Q([1-4]))?$")
    df_raw["year"] = pd.to_numeric(extracted[0], errors="coerce")
    df_raw["quarter"] = pd.to_numeric(extracted[1], errors="coerce").fillna(0).astype(int)
    df_raw = df_raw.dropna(subset=["year", "id", "value"]).copy()
    df_raw["year"] = df_raw["year"].astype(int)

    df_pivot = (
        df_raw.pivot_table(
            index=["symbol", "year", "quarter"],
            columns="id",
            values="value",
            aggfunc="first",
        )
        .reset_index()
        .sort_values(["symbol", "year", "quarter"])
        .reset_index(drop=True)
    )

    def get_col(name: str) -> pd.Series:
        return (
            pd.to_numeric(df_pivot[name], errors="coerce")
            if name in df_pivot.columns
            else pd.Series(np.nan, index=df_pivot.index)
        )

    net_profit_parent = get_col("IS_PROFIT_AFTER_TAX_FOR_SHAREHOLDERS_OF_PARENT_COMPANY")
    net_profit_total = get_col("IS_NET_PROFIT_AFTER_TAX")
    df_pivot["profit"] = net_profit_parent.fillna(net_profit_total)
    df_pivot["profit_total"] = net_profit_total.fillna(df_pivot["profit"])
    raw_equity = get_col("BS_EQUITY")
    positive_equity = raw_equity.where(raw_equity > 0, np.nan)
    raw_assets = get_col("BS_TOTAL_ASSETS")
    positive_assets = raw_assets.where(raw_assets > 0, np.nan)
    df_pivot["liabilities"] = get_col("BS_TOTAL_LIABILITIES")
    df_pivot["eps"] = get_col("IS_BASIC_EARNINGS_PER_SHARE").where(
        lambda s: s != 0, np.nan
    )

    q_mask = df_pivot["quarter"] > 0
    if q_mask.any():
        g_q = df_pivot[q_mask].groupby("symbol", group_keys=False)
        df_pivot.loc[q_mask, "eps_ttm"] = (
            g_q["eps"].rolling(4, min_periods=2).mean().reset_index(level=0, drop=True) * 4.0
        )
        df_pivot.loc[q_mask, "profit_ttm"] = (
            g_q["profit"].rolling(4, min_periods=2).mean().reset_index(level=0, drop=True) * 4.0
        )
        df_pivot.loc[q_mask, "profit_total_ttm"] = (
            g_q["profit_total"].rolling(4, min_periods=2).mean().reset_index(level=0, drop=True) * 4.0
        )
    else:
        df_pivot["eps_ttm"] = df_pivot["eps"]
        df_pivot["profit_ttm"] = df_pivot["profit"]
        df_pivot["profit_total_ttm"] = df_pivot["profit_total"]

    profit_for_roe = np.where(q_mask, df_pivot["profit_ttm"], df_pivot["profit"])
    profit_for_roa = np.where(q_mask, df_pivot["profit_total_ttm"], df_pivot["profit_total"])

    return pd.DataFrame({
        "symbol": df_pivot["symbol"],
        "year": df_pivot["year"],
        "quarter": df_pivot["quarter"],
        "pe_ratio": np.nan,
        "pb_ratio": np.nan,
        "roe": (profit_for_roe / positive_equity) * 100.0,
        "roa": (profit_for_roa / positive_assets) * 100.0,
        "eps": np.where(q_mask, df_pivot["eps_ttm"], df_pivot["eps"]),
        "debt_to_equity": df_pivot["liabilities"] / positive_equity,
    })


def transform_fact_financial_ratios(
    batch_dir: Path, df_prices: pd.DataFrame, out_dir: Path
) -> pd.DataFrame:
    fin_files = list((batch_dir / "financials").glob("*.parquet"))
    if not fin_files:
        logger.warning("Không tìm thấy dữ liệu BCTC trong staging.")
        return pd.DataFrame()

    raw_frames = []
    eav_frames = []
    for f in fin_files:
        df_item = pd.read_parquet(f)
        if {"year", "quarter", "profit_parent", "equity"}.issubset(df_item.columns):
            raw_frames.append(df_item)
        elif {"period", "id", "value"}.issubset(df_item.columns):
            eav_frames.append(df_item)

    processed_parts = []
    if raw_frames:
        df = (
            pd.concat(raw_frames, ignore_index=True)
            .drop_duplicates(subset=["symbol", "year", "quarter"], keep="last")
            .sort_values(["symbol", "year", "quarter"])
            .reset_index(drop=True)
        )
        df["symbol"] = df["symbol"].str.strip().str.upper()
        raw_equity = pd.to_numeric(df["equity"], errors="coerce")
        # Chặn vốn chủ sở hữu <= 0 để tránh lỗi âm chia âm sinh ra ROE dương ảo và D/E âm
        positive_equity = raw_equity.where(raw_equity > 0, np.nan)
        raw_assets = pd.to_numeric(df["assets"], errors="coerce")
        positive_assets = raw_assets.where(raw_assets > 0, np.nan)
        df["liabilities"] = pd.to_numeric(df["liabilities"], errors="coerce")
        df["profit_parent"] = pd.to_numeric(df["profit_parent"], errors="coerce")
        df["profit_total"] = pd.to_numeric(df["profit_total"], errors="coerce").fillna(df["profit_parent"])
        df["eps_raw"] = pd.to_numeric(df["eps_raw"], errors="coerce").replace(0, np.nan)

        # Với các mã chỉ công bố EPS ở báo cáo năm (quarter = 0) mà bỏ trống EPS ở quý lẻ (quarter = 1..4),
        # suy ra số lượng cổ phiếu lưu hành từ báo cáo năm của chính mã đó để bù các dòng EPS quý bị khuyết.
        q0_mask = (
            (df["quarter"] == 0)
            & df["eps_raw"].notna()
            & (df["eps_raw"] != 0)
            & df["profit_parent"].notna()
            & ((df["profit_parent"] * df["eps_raw"]) > 0)
        )
        if q0_mask.any():
            df_shares = df.loc[q0_mask, ["symbol", "year", "profit_parent", "eps_raw"]].copy()
            df_shares["implied_shares"] = df_shares["profit_parent"] / df_shares["eps_raw"]
            df_shares = df_shares[df_shares["implied_shares"] > 1000][["symbol", "year", "implied_shares"]]
            df = df.merge(df_shares, on=["symbol", "year"], how="left")
            df["implied_shares"] = df.groupby("symbol")["implied_shares"].ffill()
            df["implied_shares"] = df.groupby("symbol")["implied_shares"].bfill()
            imputed_q_eps = (df["profit_parent"] / df["implied_shares"]).round(2)
            df["eps_raw"] = df["eps_raw"].fillna(imputed_q_eps)

        q_mask = df["quarter"] > 0
        if q_mask.any():
            g_q = df[q_mask].groupby("symbol", group_keys=False)
            df.loc[q_mask, "profit_ttm"] = (
                g_q["profit_parent"].rolling(4, min_periods=2).mean().reset_index(level=0, drop=True) * 4.0
            )
            df.loc[q_mask, "profit_total_ttm"] = (
                g_q["profit_total"].rolling(4, min_periods=2).mean().reset_index(level=0, drop=True) * 4.0
            )
            df.loc[q_mask, "eps_ttm"] = (
                g_q["eps_raw"].rolling(4, min_periods=2).mean().reset_index(level=0, drop=True) * 4.0
            )
        else:
            df["profit_ttm"] = df["profit_parent"]
            df["profit_total_ttm"] = df["profit_total"]
            df["eps_ttm"] = df["eps_raw"]

        profit_roe = np.where(q_mask, df["profit_ttm"], df["profit_parent"])
        profit_roa = np.where(q_mask, df["profit_total_ttm"], df["profit_total"])
        eps_final = np.where(q_mask, df["eps_ttm"].fillna(df["eps_raw"]), df["eps_raw"])

        df_part = pd.DataFrame({
            "symbol": df["symbol"],
            "year": df["year"].astype(int),
            "quarter": df["quarter"].astype(int),
            "pe_ratio": np.nan,
            "pb_ratio": np.nan,
            "roe": (profit_roe / positive_equity) * 100.0,
            "roa": (profit_roa / positive_assets) * 100.0,
            "eps": eps_final,
            "debt_to_equity": df["liabilities"] / positive_equity,
        })
        processed_parts.append(df_part)

    if eav_frames:
        processed_parts.append(_parse_eav_financials(eav_frames))

    if not processed_parts:
        return pd.DataFrame()

    df_all = (
        pd.concat(processed_parts, ignore_index=True)
        .dropna(subset=["symbol", "year", "quarter"])
        .drop_duplicates(subset=["symbol", "year", "quarter"], keep="last")
        .copy()
    )
    df_all = df_all[df_all["year"] >= 2021].copy()

    # Ghép giá đóng cửa cuối quý và cuối năm để tính P/E và P/B
    df_p = df_prices.copy()
    df_p["year"] = df_p["date_key"] // 10000
    df_p["month"] = (df_p["date_key"] % 10000) // 100
    df_p["quarter"] = ((df_p["month"] - 1) // 3) + 1

    df_q_close = (
        df_p.sort_values("date_key")
        .groupby(["symbol", "year", "quarter"], as_index=False)
        .last()[["symbol", "year", "quarter", "close_price"]]
    )
    df_y_close = (
        df_p.sort_values("date_key")
        .groupby(["symbol", "year"], as_index=False)
        .last()[["symbol", "year", "close_price"]]
        .assign(quarter=0)
    )
    df_close_lookup = pd.concat([df_q_close, df_y_close], ignore_index=True)

    df_all = df_all.merge(df_close_lookup, on=["symbol", "year", "quarter"], how="left")
    price_vnd = df_all["close_price"].where(
        df_all["close_price"] >= 1000, df_all["close_price"] * 1000.0
    )
    valid_eps = df_all["eps"].where(df_all["eps"] > 0, np.nan)
    df_all["pe_ratio"] = df_all["pe_ratio"].fillna(price_vnd / valid_eps)

    calc_pb = (df_all["pe_ratio"] * (df_all["roe"] / 100.0)).where(
        (df_all["pe_ratio"] > 0) & (df_all["roe"] > 0), np.nan
    )
    df_all["pb_ratio"] = df_all["pb_ratio"].fillna(calc_pb)

    df_ratios = (
        pd.DataFrame({
            "symbol": df_all["symbol"],
            "year": df_all["year"].astype(int),
            "quarter": df_all["quarter"].astype(int),
            "pe_ratio": df_all["pe_ratio"].clip(-9999.99, 9999.99).round(2),
            "pb_ratio": df_all["pb_ratio"].clip(-9999.99, 9999.99).round(2),
            "roe": df_all["roe"].clip(-999.9999, 999.9999).round(4),
            "roa": df_all["roa"].clip(-999.9999, 999.9999).round(4),
            "eps": df_all["eps"].clip(-9999999.99, 9999999.99).round(2),
            "debt_to_equity": df_all["debt_to_equity"].clip(-9999.99, 9999.99).round(2),
        })
        .sort_values(["symbol", "year", "quarter"])
        .reset_index(drop=True)
    )

    df_ratios.to_parquet(out_dir / "fact_financial_ratios.parquet", index=False)
    logger.info(f"[fact_financial_ratios] {len(df_ratios)} records.")
    return df_ratios


def main():
    t0 = time.perf_counter()
    parser = argparse.ArgumentParser(description="Transform staging stock data to DWH format")
    parser.add_argument("--batch-date", type=str, default="", help="Batch YYYYMMDD")
    args = parser.parse_args()

    batch_dir = STAGING_ROOT / args.batch_date if args.batch_date else get_latest_batch_dir()
    out_dir = PROCESSED_ROOT / batch_dir.name
    out_dir.mkdir(parents=True, exist_ok=True)

    logger.info(f"Running transform for batch {batch_dir.name}")
    transform_dim_company(batch_dir, out_dir)
    df_prices, raw_prices, rejected_prices = transform_fact_daily_prices(batch_dir, out_dir)

    trading_dates = set(df_prices["date_key"].unique().tolist())
    transform_dim_date(trading_dates, out_dir)
    df_ratios = transform_fact_financial_ratios(batch_dir, df_prices, out_dir)

    duration = round(time.perf_counter() - t0, 2)
    summary = {
        "batch_date": batch_dir.name,
        "symbols_count": int(df_prices["symbol"].nunique()),
        "raw_prices": int(raw_prices),
        "valid_prices": int(len(df_prices)),
        "rejected_prices": int(rejected_prices),
        "ratio_rows": int(len(df_ratios)),
        "duration_seconds": duration,
    }
    summary_file = out_dir / "transform_summary.json"
    summary_file.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    logger.info(f"Saved summary: {summary_file} -> {summary}")
    logger.info(f"Done. Output: {out_dir}")


if __name__ == "__main__":
    main()
