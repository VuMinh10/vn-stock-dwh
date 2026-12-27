import argparse
import html
import logging
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

load_dotenv()

LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "telegram.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger(__name__)


def get_db_engine():
    user = os.getenv("POSTGRES_USER", "dwh_admin")
    password = os.getenv("POSTGRES_PASSWORD", "dwh_secret_2026")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "vn_stock_dwh")
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")


def send_telegram_message(message_html: str, dry_run: bool = False) -> bool:
    if dry_run:
        logger.info("=== [DRY-RUN] Nội dung tin nhắn Telegram ===")
        print(message_html)
        return True

    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        raise ValueError(
            "Thiếu TELEGRAM_BOT_TOKEN hoặc TELEGRAM_CHAT_ID trong file .env!"
        )

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": message_html,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    resp = requests.post(url, json=payload, timeout=15)
    if resp.status_code != 200:
        logger.error(f"Telegram API error ({resp.status_code}): {resp.text}")
        resp.raise_for_status()

    logger.info("Đã gửi tin nhắn Telegram thành công!")
    return True


def format_date_key(date_key: int) -> str:
    s = str(date_key)
    return f"{s[6:8]}/{s[4:6]}/{s[0:4]}" if len(s) == 8 else s


def fetch_latest_pipeline_log(conn) -> dict[str, Any] | None:
    row = conn.execute(
        text("""
            SELECT batch_date, step_name, status, symbols_processed,
                   rows_loaded, rows_rejected, duration_seconds, executed_at
            FROM dwh.etl_pipeline_logs
            ORDER BY log_id DESC
            LIMIT 1;
        """)
    ).mappings().first()
    return dict(row) if row else None


def resolve_target_date_key(conn, requested_date_key: int) -> int:
    if requested_date_key > 0:
        return requested_date_key

    # Ưu tiên ngày giao dịch mới nhất có độ phủ toàn thị trường (>= 500 mã)
    date_key = conn.execute(
        text("""
            SELECT COALESCE(
                (SELECT date_key FROM dwh.fact_daily_prices
                 GROUP BY date_key HAVING COUNT(*) >= 500
                 ORDER BY date_key DESC LIMIT 1),
                (SELECT MAX(date_key) FROM dwh.fact_daily_prices)
            );
        """)
    ).scalar()
    if not date_key:
        raise RuntimeError("Kho dữ liệu chưa có bản ghi nào trong dwh.fact_daily_prices.")
    return int(date_key)


def query_signal_stocks(
    conn,
    date_key: int,
    max_rsi: float,
    min_vol_ratio: float,
    min_roe: float,
    max_de: float,
    top_k: int,
    fallback_momentum: bool = False,
) -> list[dict[str, Any]]:
    rsi_clause = (
        "p.rsi_14 BETWEEN 30.0 AND 65.0 AND r.pe_ratio > 0 AND r.pe_ratio <= 15.0"
        if fallback_momentum
        else "p.rsi_14 <= :max_rsi"
    )
    sql = text(f"""
        WITH latest_ratios AS (
            SELECT DISTINCT ON (symbol)
                symbol, year, quarter, pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity
            FROM dwh.fact_financial_ratios
            WHERE quarter > 0
            ORDER BY symbol, year DESC, quarter DESC
        )
        SELECT
            p.symbol,
            c.exchange,
            c.industry_name,
            p.close_price,
            p.volume,
            p.vol_ratio_20d,
            p.rsi_14,
            p.ma_20,
            p.bb_lower,
            r.eps,
            r.roe,
            r.pe_ratio,
            r.debt_to_equity
        FROM dwh.fact_daily_prices p
        INNER JOIN dwh.dim_company c ON c.company_key = p.company_key
        INNER JOIN latest_ratios r ON r.symbol = p.symbol
        WHERE p.date_key = :date_key
          AND c.exchange IN ('HOSE', 'HNX')
          AND p.volume >= 100000
          AND p.vol_ratio_20d >= :min_vol_ratio
          AND {rsi_clause}
          AND r.roe >= :min_roe
          AND r.debt_to_equity <= :max_de
        ORDER BY p.vol_ratio_20d DESC, r.roe DESC
        LIMIT :top_k;
    """)
    rows = conn.execute(
        sql,
        {
            "date_key": date_key,
            "max_rsi": max_rsi,
            "min_vol_ratio": min_vol_ratio,
            "min_roe": min_roe,
            "max_de": max_de,
            "top_k": top_k,
        },
    ).mappings().all()
    return [dict(r) for r in rows]


def build_daily_report_html(
    date_key: int,
    total_symbols_in_dwh: int,
    day_price_count: int,
    log_info: dict[str, Any] | None,
    stocks: list[dict[str, Any]],
    used_fallback: bool,
    max_rsi: float,
    min_vol_ratio: float,
    min_roe: float,
) -> str:
    date_str = format_date_key(date_key)
    now_hm = datetime.now().strftime("%H:%M")

    if log_info:
        sym_ok = int(log_info.get("symbols_processed") or day_price_count)
        rejected = int(log_info.get("rows_rejected") or 0)
        duration = float(log_info.get("duration_seconds") or 0.0)
        status_txt = html.escape(str(log_info.get("status", "SUCCESS")))
    else:
        sym_ok = day_price_count
        rejected = 0
        duration = 0.0
        status_txt = "SUCCESS"

    pct = (100.0 * sym_ok / total_symbols_in_dwh) if total_symbols_in_dwh else 100.0

    lines = [
        f"📊 <b>[VN-STOCK DWH] BÁO CÁO TÍN HIỆU THỊ TRƯỜNG NGÀY {date_str}</b>",
        "",
        f"<b>1. Trạng thái Pipeline ({now_hm} - {status_txt}):</b>",
        f"• Tổng số mã cập nhật: <code>{sym_ok:,}/{total_symbols_in_dwh:,}</code> mã (<code>{pct:.1f}%</code>)",
        f"• Bản ghi giá hợp lệ trong phiên: <code>{day_price_count:,}</code> dòng | Loại bỏ lỗi: <code>{rejected:,}</code> dòng",
        f"• Thời gian thực thi nạp DWH: <code>{duration:.2f}s</code>",
        "",
    ]

    if not used_fallback:
        lines.append(
            f"<b>2. Top Cổ phiếu Quá bán &amp; Đột biến Khối lượng "
            f"(KL ≥ {min_vol_ratio}x, RSI ≤ {max_rsi:.0f}, ROE ≥ {min_roe:.0f}%):</b>"
        )
    else:
        lines.append(
            "<b>2. Top Cổ phiếu Đột biến Dòng tiền &amp; Định giá Hấp dẫn hôm nay "
            "(KL ≥ 2.0x, P/E ≤ 15, ROE ≥ 15%):</b>"
        )
        lines.append(
            f"<i>(Phiên {date_str} không có mã nào rơi vào vùng quá bán sâu RSI ≤ {max_rsi:.0f})</i>"
        )

    if not stocks:
        lines.append("• Không có mã cổ phiếu nào thỏa mãn đồng thời bộ tiêu chí lọc khắt khe hôm nay.")
        return "\n".join(lines)

    for idx, s in enumerate(stocks, start=1):
        sym = html.escape(str(s["symbol"]))
        ex = html.escape(str(s["exchange"]))
        ind = html.escape(str(s["industry_name"] or "Chưa phân loại"))
        close_p = float(s["close_price"])
        vol_m = float(s["volume"]) / 1_000_000.0
        vol_ratio = float(s["vol_ratio_20d"])
        rsi = float(s["rsi_14"])
        ma20 = float(s["ma_20"]) if s["ma_20"] is not None else 0.0
        bb_low = float(s["bb_lower"]) if s["bb_lower"] is not None else 0.0
        eps = float(s["eps"]) if s["eps"] is not None else 0.0
        roe = float(s["roe"]) if s["roe"] is not None else 0.0
        pe = f"{float(s['pe_ratio']):.2f}" if s["pe_ratio"] is not None else "N/A"
        de = f"{float(s['debt_to_equity']):.2f}" if s["debt_to_equity"] is not None else "N/A"

        tech_note = ""
        if bb_low > 0 and close_p <= bb_low * 1.02:
            tech_note = f" (Quá bán, sát biên dưới BB {bb_low:.2f})"
        elif ma20 > 0:
            tech_note = f" | MA20 = {ma20:.2f}"

        lines.extend([
            "",
            f"🔹 <b>{idx}. {sym}</b> ({ex} - {ind})",
            f"• Giá đóng cửa: <code>{close_p:.2f}</code> | KL: <code>{vol_m:.2f}M</code> (Gấp <code>{vol_ratio:.2f}x</code> TB 20 phiên)",
            f"• Kỹ thuật: RSI(14) = <code>{rsi:.1f}</code>{tech_note}",
            f"• Tài chính: EPS = <code>{eps:,.0f}đ</code> | ROE = <code>{roe:.2f}%</code> | P/E = <code>{pe}</code> | D/E = <code>{de}</code>",
        ])

    return "\n".join(lines)


def build_error_alert_html(step_name: str, error_msg: str, batch_date: str) -> str:
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return "\n".join([
        "🚨 <b>[VN-STOCK DWH] CẢNH BÁO SỰ CỐ PIPELINE (SYSTEM ALERT)</b>",
        "",
        f"• <b>Thời điểm:</b> <code>{now_str}</code>",
        f"• <b>Batch Date:</b> <code>{html.escape(batch_date)}</code>",
        f"• <b>Bước gặp lỗi:</b> <code>{html.escape(step_name)}</code>",
        f"• <b>Chi tiết lỗi:</b> <pre>{html.escape(error_msg[:800])}</pre>",
    ])


def main():
    parser = argparse.ArgumentParser(description="Send Telegram System & Business Alerts from DWH")
    parser.add_argument(
        "--mode",
        choices=["daily", "error"],
        default="daily",
        help="'daily': Báo cáo tín hiệu 15h45 | 'error': Cảnh báo lỗi vận hành ETL",
    )
    parser.add_argument("--date-key", type=int, default=0, help="YYYYMMDD (0 = tự chọn phiên mới nhất)")
    parser.add_argument("--max-rsi", type=float, default=35.0, help="Ngưỡng RSI tối đa (mặc định 35)")
    parser.add_argument("--min-vol-ratio", type=float, default=1.5, help="Tỷ lệ đột biến KL tối thiểu")
    parser.add_argument("--min-roe", type=float, default=15.0, help="ROE TTM tối thiểu (%)")
    parser.add_argument("--max-de", type=float, default=1.5, help="Nợ/Vốn chủ tối đa")
    parser.add_argument("--top-k", type=int, default=5, help="Số mã hiển thị tối đa")
    parser.add_argument("--step-name", type=str, default="ETL_PIPELINE", help="Tên task bị lỗi")
    parser.add_argument("--error-msg", type=str, default="Unknown error", help="Nội dung lỗi")
    parser.add_argument("--batch-date", type=str, default=datetime.now().strftime("%Y%m%d"))
    parser.add_argument("--dry-run", action="store_true", help="Chỉ in nội dung ra màn hình, không gọi API")
    args = parser.parse_args()

    if args.mode == "error":
        msg = build_error_alert_html(args.step_name, args.error_msg, args.batch_date)
        send_telegram_message(msg, dry_run=args.dry_run)
        return

    engine = get_db_engine()
    try:
        with engine.connect() as conn:
            target_date_key = resolve_target_date_key(conn, args.date_key)
            total_symbols = int(
                conn.execute(text("SELECT COUNT(*) FROM dwh.dim_company WHERE is_active = TRUE;")).scalar() or 0
            )
            day_prices = int(
                conn.execute(
                    text("SELECT COUNT(*) FROM dwh.fact_daily_prices WHERE date_key = :dk;"),
                    {"dk": target_date_key},
                ).scalar()
                or 0
            )
            log_info = fetch_latest_pipeline_log(conn)

            stocks = query_signal_stocks(
                conn=conn,
                date_key=target_date_key,
                max_rsi=args.max_rsi,
                min_vol_ratio=args.min_vol_ratio,
                min_roe=args.min_roe,
                max_de=args.max_de,
                top_k=args.top_k,
                fallback_momentum=False,
            )
            used_fallback = False
            if not stocks:
                used_fallback = True
                stocks = query_signal_stocks(
                    conn=conn,
                    date_key=target_date_key,
                    max_rsi=args.max_rsi,
                    min_vol_ratio=max(2.0, args.min_vol_ratio),
                    min_roe=args.min_roe,
                    max_de=2.0,
                    top_k=args.top_k,
                    fallback_momentum=True,
                )

        report_html = build_daily_report_html(
            date_key=target_date_key,
            total_symbols_in_dwh=total_symbols,
            day_price_count=day_prices,
            log_info=log_info,
            stocks=stocks,
            used_fallback=used_fallback,
            max_rsi=args.max_rsi,
            min_vol_ratio=args.min_vol_ratio,
            min_roe=args.min_roe,
        )
        send_telegram_message(report_html, dry_run=args.dry_run)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()