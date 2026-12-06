import argparse
import json
import os
import re
from datetime import datetime
from pathlib import Path
from statistics import median
from typing import Any

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

REPORT_PATH = Path("docs/benchmark_results.md")
STATE_MARKER_RE = re.compile(r"<!-- BENCHMARK_STATE:(.*?)-->", re.DOTALL)


def get_db_engine():
    user = os.getenv("POSTGRES_USER", "dwh_admin")
    password = os.getenv("POSTGRES_PASSWORD", "dwh_secret_2026")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "vn_stock_dwh")
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")


def build_queries(latest_date_key: int) -> list[dict[str, str]]:
    return [
        {
            "id": "Q1",
            "title": "Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07)",
            "sql": f"""
WITH latest_ratios AS (
    SELECT DISTINCT ON (symbol)
        symbol, pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity
    FROM dwh.fact_financial_ratios
    WHERE quarter > 0
    ORDER BY symbol, year DESC, quarter DESC
)
SELECT
    p.symbol,
    c.company_name,
    c.exchange,
    c.industry_name,
    p.close_price,
    p.volume,
    p.vol_ratio_20d,
    p.rsi_14,
    r.roe,
    r.pe_ratio,
    r.debt_to_equity
FROM dwh.fact_daily_prices p
INNER JOIN dwh.dim_company c ON c.company_key = p.company_key
LEFT JOIN latest_ratios r ON r.symbol = p.symbol
WHERE p.date_key = {latest_date_key}
  AND c.exchange IN ('HOSE', 'HNX')
  AND p.rsi_14 <= 40
  AND p.vol_ratio_20d >= 1.2
  AND r.roe >= 15.0
  AND r.debt_to_equity <= 2.0
ORDER BY p.vol_ratio_20d DESC;
""".strip(),
        },
        {
            "id": "Q2",
            "title": "Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06)",
            "sql": """
SELECT
    date_key, open_price, high_price, low_price, close_price, volume,
    ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d
FROM dwh.fact_daily_prices
WHERE symbol = 'FPT'
ORDER BY date_key DESC;
""".strip(),
        },
        {
            "id": "Q3",
            "title": "Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025)",
            "sql": """
SELECT
    symbol, date_key, close_price, volume, vol_ratio_20d, rsi_14
FROM dwh.fact_daily_prices
WHERE date_key BETWEEN 20250101 AND 20251231
  AND rsi_14 <= 30
  AND vol_ratio_20d >= 2.0
ORDER BY date_key DESC;
""".strip(),
        },
    ]


def parse_explain_metrics(plan_lines: list[str]) -> dict[str, Any]:
    plan_text = "\n".join(plan_lines)
    exec_m = re.search(r"Execution Time:\s*([\d.]+)\s*ms", plan_text)
    plan_m = re.search(r"Planning Time:\s*([\d.]+)\s*ms", plan_text)

    scan_types = []
    for kw in ("Index Only Scan", "Index Scan", "Bitmap Heap Scan", "Bitmap Index Scan", "Seq Scan"):
        if kw in plan_text:
            scan_types.append(kw)

    return {
        "execution_ms": float(exec_m.group(1)) if exec_m else 0.0,
        "planning_ms": float(plan_m.group(1)) if plan_m else 0.0,
        "scan_summary": ", ".join(scan_types) if scan_types else "N/A",
        "plan_text": plan_text,
    }


def run_benchmark_phase(phase: str, runs: int = 3) -> dict[str, Any]:
    engine = get_db_engine()
    results: dict[str, Any] = {
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "queries": {},
    }

    with engine.connect() as conn:
        total_prices = conn.execute(text("SELECT COUNT(*) FROM dwh.fact_daily_prices")).scalar() or 0
        total_ratios = conn.execute(text("SELECT COUNT(*) FROM dwh.fact_financial_ratios")).scalar() or 0
        latest_date_key = (
            conn.execute(text("SELECT COALESCE(MAX(date_key), 20261028) FROM dwh.fact_daily_prices")).scalar()
        )
        results["total_prices"] = int(total_prices)
        results["total_ratios"] = int(total_ratios)
        results["latest_date_key"] = int(latest_date_key)

        queries = build_queries(int(latest_date_key))
        for q in queries:
            explain_sql = text(f"EXPLAIN (ANALYZE, BUFFERS)\n{q['sql']}")
            # Chạy làm nóng buffer 1 lần
            conn.execute(explain_sql).fetchall()

            exec_times = []
            plan_times = []
            last_parsed: dict[str, Any] = {}
            for _ in range(runs):
                rows = conn.execute(explain_sql).fetchall()
                lines = [r[0] for r in rows]
                parsed = parse_explain_metrics(lines)
                exec_times.append(parsed["execution_ms"])
                plan_times.append(parsed["planning_ms"])
                last_parsed = parsed

            results["queries"][q["id"]] = {
                "title": q["title"],
                "sql": q["sql"],
                "execution_ms": round(median(exec_times), 3),
                "planning_ms": round(median(plan_times), 3),
                "scan_summary": last_parsed["scan_summary"],
                "plan_text": last_parsed["plan_text"],
            }
            print(
                f"[{phase.upper()}] {q['id']}: "
                f"exec={results['queries'][q['id']]['execution_ms']:.3f} ms | "
                f"scan={last_parsed['scan_summary']}"
            )

    engine.dispose()
    return results


def load_existing_state() -> dict[str, Any]:
    if not REPORT_PATH.exists():
        return {}
    content = REPORT_PATH.read_text(encoding="utf-8")
    match = STATE_MARKER_RE.search(content)
    if not match:
        return {}
    try:
        return json.loads(match.group(1).strip())
    except Exception:
        return {}


def render_markdown(state: dict[str, Any]) -> str:
    before = state.get("before")
    after = state.get("after")
    ref = after or before or {}

    lines = [
        "# Kết quả Đo lường Hiệu năng Truy vấn PostgreSQL DWH (Giai đoạn 4)",
        "",
        f"- **Tổng bản ghi `dwh.fact_daily_prices`:** `{ref.get('total_prices', 0):,}` dòng",
        f"- **Tổng bản ghi `dwh.fact_financial_ratios`:** `{ref.get('total_ratios', 0):,}` dòng",
        f"- **Ngày giao dịch mới nhất kiểm thử (`date_key`):** `{ref.get('latest_date_key', '')}`",
        "",
        "## 1. Bảng Tổng hợp Tốc độ Trước và Sau khi Tối ưu B-Tree Index",
        "",
        "| Mã TV | Mục đích truy vấn | Trước Index (ms) | Sau Index (ms) | Tăng tốc | Chiến lược quét (Trước -> Sau) |",
        "| :---: | :--- | ---: | ---: | :---: | :--- |",
    ]

    q_ids = sorted((ref.get("queries") or {}).keys())
    for qid in q_ids:
        b_q = (before or {}).get("queries", {}).get(qid)
        a_q = (after or {}).get("queries", {}).get(qid)
        title = (a_q or b_q or {}).get("title", qid)
        b_ms = f"{b_q['execution_ms']:.3f}" if b_q else "—"
        a_ms = f"{a_q['execution_ms']:.3f}" if a_q else "—"
        if b_q and a_q and a_q["execution_ms"] > 0:
            speedup = f"**{b_q['execution_ms'] / a_q['execution_ms']:.2f}x**"
        else:
            speedup = "—"
        scan_str = f"`{b_q['scan_summary'] if b_q else '—'}` -> `{a_q['scan_summary'] if a_q else '—'}`"
        lines.append(f"| **{qid}** | {title} | {b_ms} | {a_ms} | {speedup} | {scan_str} |")

    lines.append("")
    lines.append("## 2. Chi tiết Kế hoạch Thực thi `EXPLAIN (ANALYZE, BUFFERS)`")
    lines.append("")

    for qid in q_ids:
        meta = (after or before)["queries"][qid]
        lines.append(f"### {qid}: {meta['title']}")
        lines.append("")
        lines.append("```sql")
        lines.append(meta["sql"])
        lines.append("```")
        lines.append("")

        if before and qid in before["queries"]:
            lines.append(f"**Kế hoạch thực thi TRƯỚC khi đánh Index** *( cập nhật: {before['timestamp']} )*:")
            lines.append("")
            lines.append("```text")
            lines.append(before["queries"][qid]["plan_text"])
            lines.append("```")
            lines.append("")

        if after and qid in after["queries"]:
            lines.append(f"**Kế hoạch thực thi SAU khi đánh Index** *( cập nhật: {after['timestamp']} )*:")
            lines.append("")
            lines.append("```text")
            lines.append(after["queries"][qid]["plan_text"])
            lines.append("```")
            lines.append("")

    compact_state = json.dumps(state, ensure_ascii=False)
    lines.append(f"<!-- BENCHMARK_STATE:{compact_state}-->")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description="Benchmark PostgreSQL DWH queries before/after indexing")
    parser.add_argument(
        "--phase",
        type=str,
        required=True,
        choices=["before", "after"],
        help="Execution phase: 'before' or 'after' applying create_indexes.sql",
    )
    parser.add_argument("--runs", type=int, default=3, help="Number of measured runs per query")
    args = parser.parse_args()

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    state = load_existing_state()
    state[args.phase] = run_benchmark_phase(args.phase, runs=args.runs)

    REPORT_PATH.write_text(render_markdown(state), encoding="utf-8")
    print(f"Saved benchmark report to {REPORT_PATH}")


if __name__ == "__main__":
    main()
