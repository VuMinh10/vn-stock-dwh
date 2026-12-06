import warnings
from pathlib import Path
import pandas as pd
from vnstock import Market, Reference, Fundamental

warnings.filterwarnings("ignore", category=FutureWarning)

STAGING_DIR = Path("data/staging")
STAGING_DIR.mkdir(parents=True, exist_ok=True)


def explore_vnstock(symbol: str = "FPT"):
    ref = Reference()
    mkt = Market()
    fund = Fundamental()

    # 1. Danh sách mã theo sàn và ngành (Cho dim_company)
    try:
        df_exchange = ref.equity.list_by_exchange()
        df_industry = ref.equity.list_by_industry()
        print(f"[Exchange] rows: {len(df_exchange)} | cols: {list(df_exchange.columns)}")
        print(f"[Industry] rows: {len(df_industry)} | cols: {list(df_industry.columns)}")

        df_exchange.head(50).to_csv(STAGING_DIR / "sample_exchange.csv", index=False)
        df_industry.head(50).to_csv(STAGING_DIR / "sample_industry.csv", index=False)
    except Exception as e:
        print(f"[Error] Reference layer: {e}")

    # 2. Lịch sử giá OHLCV (Cho fact_daily_prices)
    try:
        df_ohlcv = mkt.equity(symbol).ohlcv(start="2026-01-01", end="2026-10-28")
        print(f"[OHLCV - {symbol}] rows: {len(df_ohlcv)} | cols: {list(df_ohlcv.columns)}")
        df_ohlcv.to_csv(STAGING_DIR / f"sample_ohlcv_{symbol}.csv", index=False)
    except Exception as e:
        print(f"[Error] Market layer ({symbol}): {e}")

    # 3. Báo cáo tài chính theo quý (Cho fact_financial_ratios)
    try:
        equity_fund = fund.equity(symbol)
        # Sử dụng hàm Báo cáo kết quả kinh doanh chuẩn của vnstock v5
        df_income = equity_fund.income_statement(period="quarter")
        print(f"[Income Statement - {symbol}] rows: {len(df_income)} | cols: {list(df_income.columns[:8])}")
        print(df_income.head(2))
        df_income.to_csv(STAGING_DIR / f"sample_financial_{symbol}.csv", index=False)
    except Exception as e:
        print(f"[Error] Fundamental layer ({symbol}): {e}")


if __name__ == "__main__":
    explore_vnstock("FPT")