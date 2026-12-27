import argparse
import logging
import re
import shutil
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd
import requests

LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "extract.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)

STAGING_ROOT = Path("data/staging")
MASTER_REF_DIR = Path("data/reference")

BASE_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
VCI_HEADERS = {
    "User-Agent": BASE_UA,
    "Accept": "application/json",
    "Referer": "https://trading.vietcap.com.vn/",
    "Origin": "https://trading.vietcap.com.vn",
}
IQ_HEADERS = {
    "User-Agent": BASE_UA,
    "Accept": "application/json",
    "Referer": "https://iq.vietcap.com.vn/",
    "Origin": "https://iq.vietcap.com.vn",
}
ENTRADE_HEADERS = {
    "User-Agent": BASE_UA,
    "Accept": "application/json",
    "Referer": "https://banggia.dnse.com.vn/",
    "Origin": "https://banggia.dnse.com.vn",
}


def call_with_retry(
    func: Callable[..., Any],
    *args,
    max_retries: int = 3,
    base_delay: float = 2.0,
    **kwargs,
) -> Any:
    for attempt in range(1, max_retries + 1):
        try:
            return func(*args, **kwargs)
        except requests.HTTPError as e:
            status_code = e.response.status_code if e.response is not None else None
            # Không retry với lỗi dữ liệu cố định phía client (400/404 như mã hủy niêm yết); vẫn retry với 429 và 5xx
            if status_code in (400, 404) or attempt == max_retries:
                raise
            sleep_time = base_delay * (2 ** (attempt - 1))
            logger.warning(
                f"Attempt {attempt}/{max_retries} failed (HTTP {status_code}): {e}. Retry in {sleep_time:.1f}s"
            )
            time.sleep(sleep_time)
        except Exception as e:
            if attempt == max_retries:
                raise
            sleep_time = base_delay * (2 ** (attempt - 1))
            logger.warning(f"Attempt {attempt}/{max_retries} failed: {e}. Retry in {sleep_time:.1f}s")
            time.sleep(sleep_time)


def _fetch_vci_company_icb(symbol: str) -> str | None:
    """Fallback lấy tên ngành ICB cấp 2 từ API hồ sơ doanh nghiệp Vietcap IQ."""
    url = f"https://iq.vietcap.com.vn/api/iq-insight-service/v1/company/{symbol.upper()}"
    try:
        resp = requests.get(url, headers=IQ_HEADERS, timeout=8)
        if resp.status_code != 200:
            return None
        data = (resp.json() or {}).get("data") or {}
        for key in ("icbName2", "sectorLv2", "sector", "icbName"):
            val = data.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    except Exception:
        return None
    return None


def _build_industry_reference(df_exchange: pd.DataFrame, ind_file: Path) -> None:
    """Khôi phục hoặc thu thập bảng phân ngành ICB từ master reference / API Vietcap IQ."""
    master_ind = MASTER_REF_DIR / "industry_master.parquet"
    df_ind_base = pd.DataFrame()

    if master_ind.exists():
        df_ind_base = pd.read_parquet(master_ind)
        logger.info(f"Loaded ICB master reference ({len(df_ind_base)} rows) from {master_ind}")

    known_lv2: set[str] = set()
    if not df_ind_base.empty and "symbol" in df_ind_base.columns:
        if "icb_level" in df_ind_base.columns:
            known_lv2 = set(
                df_ind_base.loc[df_ind_base["icb_level"] == 2, "symbol"].dropna().str.upper()
            )
        else:
            known_lv2 = set(df_ind_base["symbol"].dropna().str.upper())

    all_symbols = df_exchange[["symbol", "organ_name"]].drop_duplicates(subset=["symbol"]).copy()
    all_symbols["symbol"] = all_symbols["symbol"].str.strip().str.upper()
    missing_df = all_symbols[~all_symbols["symbol"].isin(known_lv2)].copy()

    extra_rows: list[dict[str, Any]] = []
    if not missing_df.empty:
        logger.info(f"Fetching ICB sector from Vietcap IQ API for {len(missing_df)} unmapped symbols...")
        with ThreadPoolExecutor(max_workers=5) as executor:
            future_map = {
                executor.submit(_fetch_vci_company_icb, row["symbol"]): row
                for _, row in missing_df.iterrows()
            }
            for fut in as_completed(future_map):
                row = future_map[fut]
                icb_name = fut.result() or "Chưa phân loại"
                extra_rows.append({
                    "symbol": row["symbol"],
                    "organ_name": row["organ_name"],
                    "com_type_code": "CT",
                    "icb_level": 2,
                    "icb_code": "",
                    "icb_name": icb_name,
                })

    parts = [p for p in [df_ind_base, pd.DataFrame(extra_rows)] if not p.empty]
    df_final = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(
        columns=["symbol", "organ_name", "com_type_code", "icb_level", "icb_code", "icb_name"]
    )
    df_final.to_parquet(ind_file, index=False)

    # Cập nhật lại bản master reference nếu có bổ sung mã mới hợp lệ từ API
    if extra_rows and any(r["icb_name"] != "Chưa phân loại" for r in extra_rows):
        MASTER_REF_DIR.mkdir(parents=True, exist_ok=True)
        df_final.to_parquet(master_ind, index=False)


def extract_reference_data(batch_dir: Path) -> list[str]:
    ref_dir = batch_dir / "reference"
    ref_dir.mkdir(parents=True, exist_ok=True)
    ex_file = ref_dir / "exchange.parquet"
    ind_file = ref_dir / "industry.parquet"

    if not (ex_file.exists() and ind_file.exists()) and STAGING_ROOT.exists():
        prev_batches = sorted(
            d for d in STAGING_ROOT.iterdir()
            if d.is_dir() and d.name.isdigit() and d.name != batch_dir.name
        )
        for prev in reversed(prev_batches):
            prev_ex = prev / "reference" / "exchange.parquet"
            prev_ind = prev / "reference" / "industry.parquet"
            if prev_ex.exists() and prev_ind.exists():
                if not ex_file.exists():
                    shutil.copy2(prev_ex, ex_file)
                if not ind_file.exists():
                    shutil.copy2(prev_ind, ind_file)
                logger.info(f"Reused reference data from batch {prev.name}")
                break

    if not ex_file.exists():
        logger.info("Fetching stock list from VCI API...")
        resp = call_with_retry(
            requests.get,
            "https://trading.vietcap.com.vn/api/price/symbols/getAll",
            headers=VCI_HEADERS,
            timeout=15,
        )
        resp.raise_for_status()
        df_all = pd.DataFrame(resp.json())

        # Chỉ giữ lại cổ phiếu cơ sở (STOCK), loại bỏ CW, BOND, FU và ETF
        if "type" in df_all.columns:
            df_all = df_all[df_all["type"] == "STOCK"]

        board_map = {"HSX": "HOSE", "HNX": "HNX", "UPCOM": "UPCOM"}
        df_all["exchange"] = df_all["board"].map(board_map)

        df_exchange = (
            df_all[df_all["exchange"].notna()]
            .rename(columns={"organName": "organ_name", "organShortName": "organ_short_name"})[
                ["symbol", "exchange", "organ_name", "organ_short_name"]
            ]
            .copy()
        )
        df_exchange.to_parquet(ex_file, index=False)

    df_exchange = pd.read_parquet(ex_file)
    if not ind_file.exists():
        _build_industry_reference(df_exchange, ind_file)

    symbols = sorted(df_exchange["symbol"].dropna().unique().tolist())
    logger.info(f"Loaded {len(symbols)} symbols.")
    return symbols


def _request_ohlcv_entrade(symbol: str, start_ts: int, end_ts: int) -> pd.DataFrame:
    url = "https://services.entrade.com.vn/chart-api/v2/ohlcs/stock"
    params = {"from": start_ts, "to": end_ts, "symbol": symbol, "resolution": "1D"}
    resp = requests.get(url, params=params, headers=ENTRADE_HEADERS, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    if not data or not data.get("t"):
        return pd.DataFrame()

    vol_series = pd.to_numeric(pd.Series(data["v"]), errors="coerce").fillna(0).astype("int64")

    return pd.DataFrame({
        "time": pd.to_datetime(data["t"], unit="s", utc=True).tz_convert("Asia/Ho_Chi_Minh"),
        "open": pd.to_numeric(pd.Series(data["o"]), errors="coerce"),
        "high": pd.to_numeric(pd.Series(data["h"]), errors="coerce"),
        "low": pd.to_numeric(pd.Series(data["l"]), errors="coerce"),
        "close": pd.to_numeric(pd.Series(data["c"]), errors="coerce"),
        "volume": vol_series,
    })


def fetch_single_ohlcv(
    symbol: str, start_date: str, end_date: str, out_dir: Path, delay: float
) -> str:
    out_file = out_dir / f"{symbol}.parquet"
    if out_file.exists():
        return "skipped"

    time.sleep(delay)
    start_ts = int(pd.Timestamp(start_date).timestamp())
    end_ts = int((pd.Timestamp(end_date) + pd.Timedelta(days=1)).timestamp())

    df = call_with_retry(_request_ohlcv_entrade, symbol, start_ts, end_ts)
    if df is None or df.empty:
        return "empty"

    df["symbol"] = symbol
    df.to_parquet(out_file, index=False)
    return "success"


def _extract_statement_records(symbol: str, section: str) -> pd.DataFrame:
    url = f"https://iq.vietcap.com.vn/api/iq-insight-service/v1/company/{symbol.upper()}/financial-statement"
    resp = requests.get(url, params={"section": section}, headers=IQ_HEADERS, timeout=12)
    resp.raise_for_status()
    payload = resp.json()
    data = payload.get("data") or {}

    records = []
    for val in data.values():
        if isinstance(val, list):
            records.extend(val)

    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)
    if "yearReport" not in df.columns or "lengthReport" not in df.columns:
        return pd.DataFrame()

    df["year"] = pd.to_numeric(df["yearReport"], errors="coerce")
    df["length"] = pd.to_numeric(df["lengthReport"], errors="coerce")
    df = df.dropna(subset=["year", "length"]).copy()
    df["year"] = df["year"].astype(int)
    df["length"] = df["length"].astype(int)
    # lengthReport: 1..4 là Quý 1..4; 5 là Báo cáo cả năm (quarter = 0)
    df["quarter"] = df["length"].where(df["length"].isin([1, 2, 3, 4]), 0)
    df = df[df["year"] >= 2020].drop_duplicates(subset=["year", "quarter"], keep="last")
    return df.sort_values(["year", "quarter"]).reset_index(drop=True)


def _request_vci_financial(symbol: str) -> pd.DataFrame:
    df_is = _extract_statement_records(symbol, "INCOME_STATEMENT")
    df_bs = _extract_statement_records(symbol, "BALANCE_SHEET")
    if df_is.empty or df_bs.empty:
        return pd.DataFrame()

    bs_cols = sorted(
        [c for c in df_bs.columns if re.match(r"^bs[a-z]\d+$", str(c))],
        key=lambda x: int(re.search(r"\d+$", x).group()),
    )
    for c in bs_cols:
        df_bs[c] = pd.to_numeric(df_bs[c], errors="coerce")

    # Ưu tiên mã chỉ tiêu chuẩn hóa của Vietcap IQ (áp dụng chung cho Doanh nghiệp, Ngân hàng, CK, Bảo hiểm):
    # bsa53: Tổng cộng tài sản | bsa54: Tổng nợ phải trả | bsa78: Vốn chủ sở hữu | bsa80: Vốn góp CSH (Vốn điều lệ)
    if {"bsa53", "bsa54", "bsa78"}.issubset(df_bs.columns) and df_bs["bsa53"].dropna().ne(0).any():
        col_assets, col_liab, col_equity = "bsa53", "bsa54", "bsa78"
    else:
        bs_medians = df_bs[bs_cols].abs().replace(0, float("nan")).median().dropna()
        if bs_medians.empty:
            return pd.DataFrame()

        max_bs = bs_medians.max()
        total_asset_cols = bs_medians[bs_medians >= 0.98 * max_bs].index.tolist()
        col_assets = total_asset_cols[0]
        idx_assets = bs_cols.index(col_assets)

        col_liab, col_equity = None, None
        post_asset_cols = [c for c in bs_cols[idx_assets + 1 :] if c in bs_medians.index]
        for i, c_l in enumerate(post_asset_cols[:6]):
            for c_e in post_asset_cols[i + 1 :]:
                err = (
                    (df_bs[c_l].fillna(0) + df_bs[c_e].fillna(0) - df_bs[col_assets]).abs()
                    / df_bs[col_assets].abs().replace(0, float("nan"))
                ).median()
                if pd.notna(err) and err < 0.02:
                    col_liab, col_equity = c_l, c_e
                    break
            if col_liab and col_equity:
                break

        if not (col_liab and col_equity):
            return pd.DataFrame()

    col_charter = "bsa80" if "bsa80" in df_bs.columns else None

    is_cols = sorted(
        [c for c in df_is.columns if re.match(r"^is[a-z]\d+$", str(c))],
        key=lambda x: int(re.search(r"\d+$", x).group()),
    )
    for c in is_cols:
        df_is[c] = pd.to_numeric(df_is[c], errors="coerce")

    # Ưu tiên mã chỉ tiêu chuẩn hóa trên KQKD của Vietcap IQ cho mọi nhóm ngành:
    # isa20: LNST thu nhập doanh nghiệp | isa22: LNST của cổ đông công ty mẹ | isa23: Lãi cơ bản trên cổ phiếu (EPS)
    if "isa20" in df_is.columns and df_is["isa20"].dropna().ne(0).any():
        col_npat = "isa20"
        col_parent = "isa22" if ("isa22" in df_is.columns and df_is["isa22"].dropna().ne(0).any()) else "isa20"
        col_eps = "isa23" if "isa23" in df_is.columns else None
    else:
        is_medians = df_is[is_cols].abs().replace(0, float("nan")).median().dropna()
        if is_medians.empty:
            return pd.DataFrame()

        active_is_cols = [c for c in is_cols if c in is_medians.index]
        eps_candidates = [c for c in active_is_cols[-6:] if 0 < is_medians[c] < 100000]
        col_eps = eps_candidates[0] if eps_candidates else None

        large_is_cols = [c for c in active_is_cols if is_medians[c] >= 1e6]
        if not large_is_cols:
            return pd.DataFrame()

        col_parent = large_is_cols[-1]
        col_npat = large_is_cols[-2] if len(large_is_cols) >= 2 else col_parent
        tail_large = large_is_cols[-6:]
        for i in range(len(tail_large)):
            for j in range(i + 1, len(tail_large)):
                for k in range(j + 1, len(tail_large)):
                    c_tot, c_mi, c_par = tail_large[i], tail_large[j], tail_large[k]
                    err = (
                        (df_is[c_tot] - df_is[c_mi].fillna(0) - df_is[c_par]).abs()
                        / df_is[c_tot].abs().replace(0, float("nan"))
                    ).median()
                    if pd.notna(err) and err < 0.02:
                        col_npat, col_parent = c_tot, c_par

    is_keep = list(dict.fromkeys(["year", "quarter", col_npat, col_parent] + ([col_eps] if col_eps else [])))
    bs_keep = list(dict.fromkeys(["year", "quarter", col_assets, col_liab, col_equity] + ([col_charter] if col_charter else [])))

    df_merged = pd.merge(df_is[is_keep], df_bs[bs_keep], on=["year", "quarter"], how="inner")
    if df_merged.empty:
        return pd.DataFrame()

    profit_total = df_merged[col_npat]
    profit_parent = df_merged[col_parent]
    # Khi báo cáo quý không tách lợi ích CĐTS khiến isa22 = 0 nhưng tổng LNST != 0, dùng tổng LNST
    profit_parent = profit_parent.where(profit_parent.notna() & (profit_parent != 0), profit_total)

    eps_series = df_merged[col_eps].copy() if col_eps else pd.Series(np.nan, index=df_merged.index)
    eps_series = eps_series.where(eps_series != 0, np.nan)

    # Chỉ bổ sung EPS cho các kỳ bị khuyết (isa23 = 0/NaN) từ Vốn điều lệ (mệnh giá chuẩn 10.000 VNĐ/cp)
    # Tuyệt đối giữ nguyên 100% các kỳ đã có EPS gốc từ báo cáo (ví dụ FPT)
    if col_charter and col_charter in df_merged.columns:
        shares = df_merged[col_charter].where(df_merged[col_charter] > 0, np.nan) / 10000.0
        computed_eps = (profit_parent / shares).round(2)
        eps_series = eps_series.fillna(computed_eps)

    return pd.DataFrame({
        "year": df_merged["year"],
        "quarter": df_merged["quarter"],
        "profit_total": profit_total,
        "profit_parent": profit_parent,
        "eps_raw": eps_series,
        "assets": df_merged[col_assets],
        "liabilities": df_merged[col_liab],
        "equity": df_merged[col_equity],
    })


def fetch_single_financial(symbol: str, out_dir: Path, delay: float, overwrite: bool = False) -> str:
    out_file = out_dir / f"{symbol}.parquet"
    if out_file.exists() and not overwrite:
        return "skipped"

    time.sleep(delay)
    df = call_with_retry(_request_vci_financial, symbol)
    if df is None or df.empty:
        return "empty"

    df["symbol"] = symbol
    df.to_parquet(out_file, index=False)
    return "success"


def run_batch_extraction(
    symbols: list[str],
    start_date: str,
    end_date: str,
    batch_dir: Path,
    max_workers: int = 3,
    batch_size: int = 50,
    rate_delay: float = 0.3,
    skip_financials: bool = False,
    skip_ohlcv: bool = False,
    overwrite_financials: bool = False,
):
    ohlcv_dir = batch_dir / "ohlcv"
    fin_dir = batch_dir / "financials"
    ohlcv_dir.mkdir(parents=True, exist_ok=True)
    fin_dir.mkdir(parents=True, exist_ok=True)

    total = len(symbols)

    if not skip_ohlcv:
        stats = {"success": 0, "skipped": 0, "empty": 0, "failed": 0}
        logger.info(f"Extracting OHLCV: {total} symbols ({start_date} -> {end_date})")
        for i in range(0, total, batch_size):
            batch = symbols[i : i + batch_size]
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {
                    executor.submit(
                        fetch_single_ohlcv, sym, start_date, end_date, ohlcv_dir, rate_delay
                    ): sym
                    for sym in batch
                }
                for future in as_completed(futures):
                    sym = futures[future]
                    try:
                        stats[future.result()] += 1
                    except Exception as e:
                        stats["failed"] += 1
                        logger.error(f"[OHLCV] {sym} failed: {e}")

            logger.info(
                f"[OHLCV] {min(i + batch_size, total)}/{total} | "
                f"ok={stats['success']}, skip={stats['skipped']}, empty={stats['empty']}, err={stats['failed']}"
            )

    if skip_financials:
        return

    fin_stats = {"success": 0, "skipped": 0, "empty": 0, "failed": 0}
    logger.info(f"Extracting financials: {total} symbols")
    for i in range(0, total, batch_size):
        batch = symbols[i : i + batch_size]
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(
                    fetch_single_financial, sym, fin_dir, rate_delay, overwrite_financials
                ): sym
                for sym in batch
            }
            for future in as_completed(futures):
                sym = futures[future]
                try:
                    fin_stats[future.result()] += 1
                except Exception as e:
                    fin_stats["failed"] += 1
                    logger.error(f"[Financials] {sym} failed: {e}")

        logger.info(
            f"[Financials] {min(i + batch_size, total)}/{total} | "
            f"ok={fin_stats['success']}, skip={fin_stats['skipped']}, empty={fin_stats['empty']}, err={fin_stats['failed']}"
        )


def main():
    parser = argparse.ArgumentParser(description="Extract stock data to staging")
    parser.add_argument("--start-date", type=str, default="2021-01-01", help="YYYY-MM-DD")
    parser.add_argument(
        "--end-date", type=str, default=datetime.now().strftime("%Y-%m-%d"), help="YYYY-MM-DD"
    )
    parser.add_argument(
        "--days",
        type=int,
        default=0,
        help="Lookback N days from end-date (0 = use --start-date; e.g. 90 for daily incremental)",
    )
    parser.add_argument(
        "--batch-date", type=str, default=datetime.now().strftime("%Y%m%d"), help="YYYYMMDD"
    )
    parser.add_argument("--limit", type=int, default=0, help="Limit symbols for testing")
    parser.add_argument("--workers", type=int, default=3, help="Concurrent threads")
    parser.add_argument("--delay", type=float, default=0.3, help="Delay per request (s)")
    parser.add_argument("--skip-fin", action="store_true", help="Skip financial ratios")
    parser.add_argument("--skip-ohlcv", action="store_true", help="Skip OHLCV extraction")
    parser.add_argument("--overwrite-fin", action="store_true", help="Overwrite existing financial files")
    args = parser.parse_args()

    if args.days > 0:
        end_dt = pd.Timestamp(args.end_date)
        start_date = (end_dt - pd.Timedelta(days=args.days)).strftime("%Y-%m-%d")
        logger.info(f"Using --days {args.days}: start_date={start_date}, end_date={args.end_date}")
    else:
        start_date = args.start_date

    batch_dir = STAGING_ROOT / args.batch_date
    symbols = extract_reference_data(batch_dir)

    if args.limit > 0:
        priority = [s for s in ["FPT", "VCB", "HPG", "MWG", "SSI", "VNM", "TCB"] if s in symbols]
        others = [s for s in symbols if s not in priority]
        symbols = (priority + others)[: args.limit]
        logger.info(f"Limiting extraction to {len(symbols)} symbols.")

    run_batch_extraction(
        symbols=symbols,
        start_date=start_date,
        end_date=args.end_date,
        batch_dir=batch_dir,
        max_workers=args.workers,
        rate_delay=args.delay,
        skip_financials=args.skip_fin,
        skip_ohlcv=args.skip_ohlcv,
        overwrite_financials=args.overwrite_fin,
    )
    logger.info(f"Done. Staging dir: {batch_dir}")


if __name__ == "__main__":
    main()
