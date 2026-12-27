import os
import time
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from plotly.subplots import make_subplots
from sqlalchemy import create_engine, text

load_dotenv()

st.set_page_config(
    page_title="VN-Stock DWH | Stock Screener & Pipeline Monitor",
    page_icon="📈",
    layout="wide",
)

PROCESSED_ROOT = Path("data/processed")


@st.cache_resource
def get_db_engine():
    user = os.getenv("POSTGRES_USER", "dwh_admin")
    password = os.getenv("POSTGRES_PASSWORD", "dwh_secret_2026")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "vn_stock_dwh")
    return create_engine(
        f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}",
        pool_pre_ping=True,
    )


def fmt_date_key(dk: int | str) -> str:
    s = str(dk)
    return f"{s[6:8]}/{s[4:6]}/{s[0:4]}" if len(s) == 8 else s


def fmt_iso_date(dk: int | str) -> str:
    s = str(dk)
    return f"{s[0:4]}-{s[4:6]}-{s[6:8]}" if len(s) == 8 else s


def classify_signal(row: pd.Series) -> str:
    rsi = row.get("rsi_14")
    vol_r = row.get("vol_ratio_20d")
    close_p = row.get("close_price")
    ma20 = row.get("ma_20")

    is_oversold = pd.notna(rsi) and rsi <= 35.0
    is_vol_spike = pd.notna(vol_r) and vol_r >= 1.5
    if is_oversold and is_vol_spike:
        return "Quá bán + Tăng KL"
    if pd.notna(vol_r) and vol_r >= 2.0:
        return "Đột biến dòng tiền"
    if is_oversold:
        return "Vùng quá bán (RSI ≤ 35)"
    if pd.notna(rsi) and rsi >= 70.0:
        return "Vùng quá mua (RSI ≥ 70)"
    if pd.notna(close_p) and pd.notna(ma20) and close_p > ma20 and is_vol_spike:
        return "Vượt MA20 + Dòng tiền"
    return "Theo dõi"


@st.cache_data(ttl=60)
def load_filter_metadata() -> tuple[list[int], list[str], list[str]]:
    engine = get_db_engine()
    with engine.connect() as conn:
        dates = [
            int(r[0])
            for r in conn.execute(
                text("""
                    SELECT date_key
                    FROM dwh.fact_daily_prices
                    GROUP BY date_key
                    HAVING COUNT(*) >= 100
                    ORDER BY date_key DESC
                    LIMIT 120;
                """)
            ).fetchall()
        ]
        if not dates:
            dates = [
                int(r[0])
                for r in conn.execute(
                    text("SELECT DISTINCT date_key FROM dwh.fact_daily_prices ORDER BY date_key DESC LIMIT 30;")
                ).fetchall()
            ]

        industries = [
            str(r[0])
            for r in conn.execute(
                text("""
                    SELECT DISTINCT industry_name
                    FROM dwh.dim_company
                    WHERE industry_name IS NOT NULL
                    ORDER BY industry_name;
                """)
            ).fetchall()
        ]
        symbols = [
            str(r[0])
            for r in conn.execute(
                text("SELECT symbol FROM dwh.dim_company WHERE is_active = TRUE ORDER BY symbol;")
            ).fetchall()
        ]
    return dates, industries, symbols


def run_screener_query(
    date_key: int,
    exchanges: list[str],
    industries: list[str],
    rsi_range: tuple[float, float],
    min_vol_ratio: float,
    min_volume: int,
    min_roe: float,
    max_de: float,
    pe_range: tuple[float, float],
    include_missing_fin: bool,
) -> tuple[pd.DataFrame, float]:
    engine = get_db_engine()
    ex_list = exchanges or ["HOSE", "HNX", "UPCOM"]

    fin_filter = ""
    if not include_missing_fin:
        fin_filter = """
          AND r.roe >= :min_roe
          AND r.debt_to_equity <= :max_de
          AND r.pe_ratio BETWEEN :min_pe AND :max_pe
        """

    industry_clause = "AND c.industry_name = ANY(:industries)" if industries else ""

    sql = text(f"""
        SELECT
            p.symbol,
            c.company_name,
            c.exchange,
            c.industry_name,
            p.close_price,
            p.volume,
            p.vol_ratio_20d,
            p.rsi_14,
            p.ma_20,
            p.ma_50,
            p.bb_upper,
            p.bb_lower,
            r.pe_ratio,
            r.pb_ratio,
            r.roe,
            r.roa,
            r.eps,
            r.debt_to_equity
        FROM dwh.fact_daily_prices p
        INNER JOIN dwh.dim_company c ON c.company_key = p.company_key
        LEFT JOIN LATERAL (
            SELECT pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity
            FROM dwh.fact_financial_ratios f
            WHERE f.company_key = p.company_key
              AND f.quarter > 0
            ORDER BY f.year DESC, f.quarter DESC
            LIMIT 1
        ) r ON TRUE
        WHERE p.date_key = :date_key
          AND c.exchange = ANY(:exchanges)
          {industry_clause}
          AND p.volume >= :min_volume
          AND p.rsi_14 BETWEEN :min_rsi AND :max_rsi
          AND p.vol_ratio_20d >= :min_vol_ratio
          {fin_filter}
        ORDER BY p.vol_ratio_20d DESC, r.roe DESC NULLS LAST;
    """)

    params = {
        "date_key": int(date_key),
        "exchanges": ex_list,
        "min_volume": int(min_volume),
        "min_rsi": float(rsi_range[0]),
        "max_rsi": float(rsi_range[1]),
        "min_vol_ratio": float(min_vol_ratio),
        "min_roe": float(min_roe),
        "max_de": float(max_de),
        "min_pe": float(pe_range[0]),
        "max_pe": float(pe_range[1]),
    }
    if industries:
        params["industries"] = industries

    with engine.connect() as conn:
        t0 = time.perf_counter()
        result = conn.execute(sql, params)
        rows = result.fetchall()
        cols = list(result.keys())
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

    df = pd.DataFrame(rows, columns=cols)
    for num_col in (
        "close_price", "vol_ratio_20d", "rsi_14", "ma_20", "ma_50",
        "bb_upper", "bb_lower", "pe_ratio", "pb_ratio", "roe", "roa", "eps", "debt_to_equity",
    ):
        if num_col in df.columns:
            df[num_col] = pd.to_numeric(df[num_col], errors="coerce")

    if not df.empty:
        df["signal"] = df.apply(classify_signal, axis=1)
    return df, elapsed_ms


@st.cache_data(ttl=60)
def load_symbol_detail(symbol: str, limit_sessions: int) -> tuple[dict, pd.DataFrame, pd.DataFrame]:
    engine = get_db_engine()
    with engine.connect() as conn:
        comp = conn.execute(
            text("""
                SELECT symbol, company_name, exchange, industry_name
                FROM dwh.dim_company
                WHERE symbol = :sym;
            """),
            {"sym": symbol},
        ).mappings().first()

        df_prices = pd.read_sql(
            text("""
                SELECT
                    date_key, open_price, high_price, low_price, close_price,
                    volume, ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d
                FROM dwh.fact_daily_prices
                WHERE symbol = :sym
                ORDER BY date_key DESC
                LIMIT :lim;
            """),
            conn,
            params={"sym": symbol, "lim": int(limit_sessions)},
        )

        df_ratios = pd.read_sql(
            text("""
                SELECT year, quarter, pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity
                FROM dwh.fact_financial_ratios
                WHERE symbol = :sym AND quarter > 0
                ORDER BY year DESC, quarter DESC
                LIMIT 8;
            """),
            conn,
            params={"sym": symbol},
        )

    if not df_prices.empty:
        df_prices = df_prices.sort_values("date_key").reset_index(drop=True)
        df_prices["date_label"] = df_prices["date_key"].apply(fmt_iso_date)
    if not df_ratios.empty:
        df_ratios = df_ratios.sort_values(["year", "quarter"]).reset_index(drop=True)
        df_ratios["period"] = df_ratios["year"].astype(str) + "-Q" + df_ratios["quarter"].astype(str)

    return (dict(comp) if comp else {}), df_prices, df_ratios


@st.cache_data(ttl=300)
def load_pipeline_health() -> tuple[dict, pd.DataFrame, pd.DataFrame]:
    engine = get_db_engine()
    with engine.connect() as conn:
        counts = {
            "companies": conn.execute(text("SELECT COUNT(*) FROM dwh.dim_company;")).scalar() or 0,
            "prices": conn.execute(text("SELECT COUNT(*) FROM dwh.fact_daily_prices;")).scalar() or 0,
            "ratios": conn.execute(text("SELECT COUNT(*) FROM dwh.fact_financial_ratios;")).scalar() or 0,
            "latest_date": conn.execute(text("SELECT MAX(date_key) FROM dwh.fact_daily_prices;")).scalar() or 0,
        }
        df_logs = pd.read_sql(
            text("""
                SELECT
                    log_id, batch_date, step_name, status,
                    symbols_processed, rows_loaded, rows_rejected,
                    duration_seconds, error_message, executed_at
                FROM dwh.etl_pipeline_logs
                ORDER BY log_id DESC
                LIMIT 20;
            """),
            conn,
        )
        df_parts = pd.read_sql(
            text("""
                SELECT
                    inhrelid::regclass::text AS partition_name,
                    (xpath('/row/cnt/text()', query_to_xml(
                        format('SELECT COUNT(*) AS cnt FROM %s', inhrelid::regclass),
                        false, true, ''
                    )))[1]::text::bigint AS row_count
                FROM pg_inherits
                WHERE inhparent = 'dwh.fact_daily_prices'::regclass
                ORDER BY partition_name;
            """),
            conn,
        )
    return counts, df_logs, df_parts


def load_recent_rejected_sample() -> tuple[str, pd.DataFrame]:
    if not PROCESSED_ROOT.exists():
        return "", pd.DataFrame()
    batches = sorted(
        [d for d in PROCESSED_ROOT.iterdir() if d.is_dir() and (d / "rejected_prices.parquet").exists()],
        reverse=True,
    )
    if not batches:
        return "", pd.DataFrame()
    target = batches[0] / "rejected_prices.parquet"
    return batches[0].name, pd.read_parquet(target).head(50)


def build_candlestick_figure(symbol: str, df_p: pd.DataFrame) -> go.Figure:
    fig = make_subplots(
        rows=3,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.04,
        row_heights=[0.60, 0.20, 0.20],
        subplot_titles=(
            f"{symbol} — Đồ thị Nến Nhật, MA20, MA50 & Dải Bollinger Bands",
            "Khối lượng giao dịch (Volume)",
            "Chỉ số Sức mạnh Tương đối RSI (14)",
        ),
    )

    x_vals = df_p["date_label"]

    # Dải Bollinger Bands
    fig.add_trace(
        go.Scatter(
            x=x_vals,
            y=df_p["bb_upper"],
            name="BB Upper",
            line=dict(color="rgba(100, 149, 237, 0.45)", width=1, dash="dot"),
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=x_vals,
            y=df_p["bb_lower"],
            name="BB Lower",
            fill="tonexty",
            fillcolor="rgba(100, 149, 237, 0.10)",
            line=dict(color="rgba(100, 149, 237, 0.45)", width=1, dash="dot"),
        ),
        row=1,
        col=1,
    )

    # Nến giá OHLC
    fig.add_trace(
        go.Candlestick(
            x=x_vals,
            open=df_p["open_price"],
            high=df_p["high_price"],
            low=df_p["low_price"],
            close=df_p["close_price"],
            name="Giá OHLC",
            increasing_line_color="#16a34a",
            decreasing_line_color="#dc2626",
        ),
        row=1,
        col=1,
    )

    # Đường MA20 & MA50
    fig.add_trace(
        go.Scatter(
            x=x_vals,
            y=df_p["ma_20"],
            name="MA20",
            line=dict(color="#f59e0b", width=1.6),
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=x_vals,
            y=df_p["ma_50"],
            name="MA50",
            line=dict(color="#7c3aed", width=1.6),
        ),
        row=1,
        col=1,
    )

    # Khối lượng giao dịch theo màu nến
    vol_colors = [
        "#16a34a" if c >= o else "#dc2626"
        for o, c in zip(df_p["open_price"], df_p["close_price"])
    ]
    fig.add_trace(
        go.Bar(
            x=x_vals,
            y=df_p["volume"],
            name="Khối lượng",
            marker_color=vol_colors,
        ),
        row=2,
        col=1,
    )

    # RSI (14)
    fig.add_trace(
        go.Scatter(
            x=x_vals,
            y=df_p["rsi_14"],
            name="RSI (14)",
            line=dict(color="#0284c7", width=1.8),
        ),
        row=3,
        col=1,
    )
    fig.add_hline(y=70, line_dash="dash", line_color="#dc2626", line_width=1, row=3, col=1)
    fig.add_hline(y=30, line_dash="dash", line_color="#16a34a", line_width=1, row=3, col=1)

    fig.update_layout(
        height=780,
        xaxis_rangeslider_visible=False,
        hovermode="x unified",
        margin=dict(l=20, r=20, t=85, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.06, xanchor="right", x=1),
    )
    fig.update_xaxes(type="category", nticks=10)
    fig.update_yaxes(title_text="Nghìn VNĐ", row=1, col=1)
    fig.update_yaxes(title_text="Cổ phiếu", row=2, col=1)
    fig.update_yaxes(title_text="RSI", range=[0, 100], row=3, col=1)
    return fig


def build_financial_figure(symbol: str, df_r: pd.DataFrame) -> go.Figure:
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(
        go.Bar(
            x=df_r["period"],
            y=df_r["eps"],
            name="EPS TTM (VNĐ)",
            marker_color="#3b82f6",
            opacity=0.82,
        ),
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=df_r["period"],
            y=df_r["roe"],
            name="ROE TTM (%)",
            mode="lines+markers",
            line=dict(color="#16a34a", width=2.5),
        ),
        secondary_y=True,
    )
    fig.add_trace(
        go.Scatter(
            x=df_r["period"],
            y=df_r["roa"],
            name="ROA TTM (%)",
            mode="lines+markers",
            line=dict(color="#f59e0b", width=2.0, dash="dot"),
        ),
        secondary_y=True,
    )
    fig.update_layout(
        title=f"{symbol} — Tăng trưởng EPS & Hiệu quả Sinh lời ROE / ROA (8 Quý gần nhất)",
        height=400,
        hovermode="x unified",
        margin=dict(l=20, r=20, t=50, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    fig.update_yaxes(title_text="EPS TTM (VNĐ)", secondary_y=False)
    fig.update_yaxes(title_text="Tỷ suất sinh lời (%)", secondary_y=True)
    return fig


def main():
    st.title("📈 VN-Stock DWH: Hệ thống Lọc Cổ phiếu & Giám sát Pipeline")
    st.caption(
        "Kho dữ liệu Chứng khoán Việt Nam tự động (Star Schema PostgreSQL • Apache Airflow • Telegram Bot)"
    )

    try:
        available_dates, all_industries, all_symbols = load_filter_metadata()
    except Exception as exc:
        st.error(f"Không thể kết nối tới Kho dữ liệu PostgreSQL: {exc}")
        st.stop()

    if not available_dates:
        st.warning("Kho dữ liệu hiện chưa có bản ghi giá nào.")
        st.stop()

    # ================= SIDEBAR BỘ LỌC (CN05) =================
    with st.sidebar:
        st.header("🎛️ Bộ lọc Cổ phiếu (CN05)")
        if st.button("🔄 Làm mới bộ nhớ đệm", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

        selected_date_key = st.selectbox(
            "Phiên giao dịch",
            options=available_dates,
            index=0,
            format_func=fmt_date_key,
        )

        preset = st.radio(
            "Chế độ lọc nhanh",
            options=[
                "Quá bán & Đột biến KL (Đề cương)",
                "Cơ bản tốt & Dòng tiền mạnh",
                "Tùy chỉnh mở rộng",
            ],
            index=0,
        )

        if preset == "Quá bán & Đột biến KL (Đề cương)":
            def_rsi, def_vol_r, def_roe, def_de, def_pe, def_no_fin = (
                (0.0, 35.0), 1.5, 15.0, 1.5, (0.0, 40.0), False
            )
        elif preset == "Cơ bản tốt & Dòng tiền mạnh":
            def_rsi, def_vol_r, def_roe, def_de, def_pe, def_no_fin = (
                (25.0, 65.0), 1.3, 15.0, 2.5, (0.0, 25.0), False
            )
        else:
            def_rsi, def_vol_r, def_roe, def_de, def_pe, def_no_fin = (
                (0.0, 100.0), 0.0, -50.0, 20.0, (0.0, 200.0), True
            )

        selected_exchanges = st.multiselect(
            "Sàn niêm yết",
            options=["HOSE", "HNX", "UPCOM"],
            default=["HOSE", "HNX"],
        )
        selected_industries = st.multiselect(
            "Ngành ICB (Để trống = Tất cả ngành)",
            options=all_industries,
            default=[],
        )

        st.subheader("1. Tiêu chí Kỹ thuật")
        rsi_range = st.slider("Khoảng RSI (14)", 0.0, 100.0, def_rsi, step=1.0)
        min_vol_ratio = st.slider("Đột biến Khối lượng tối thiểu (x TB 20 phiên)", 0.0, 5.0, def_vol_r, step=0.1)
        min_volume = st.number_input("Khối lượng khớp tối thiểu (CP)", min_value=0, value=50_000, step=50_000)

        st.subheader("2. Tiêu chí Tài chính (TTM)")
        min_roe = st.slider("ROE TTM tối thiểu (%)", -50.0, 50.0, def_roe, step=1.0)
        max_de = st.slider("Nợ / Vốn chủ (D/E) tối đa", 0.0, 20.0, def_de, step=0.1)
        pe_range = st.slider("Khoảng định giá P/E", 0.0, 200.0, def_pe, step=1.0)
        include_missing_fin = st.checkbox("Bao gồm cả mã chưa có đủ BCTC/P/E", value=def_no_fin)

    tab_screener, tab_detail, tab_monitor = st.tabs([
        "🔍 Bộ lọc Cổ phiếu Đa tiêu chí (CN05)",
        "📊 Phân tích Kỹ thuật & Tài chính Chi tiết (CN06)",
        "🛡️ Giám sát Sức khỏe Pipeline (CN08)",
    ])

    # ================= TAB 1: STOCK SCREENER =================
    with tab_screener:
        df_screen, query_ms = run_screener_query(
            date_key=selected_date_key,
            exchanges=selected_exchanges,
            industries=selected_industries,
            rsi_range=rsi_range,
            min_vol_ratio=min_vol_ratio,
            min_volume=int(min_volume),
            min_roe=min_roe,
            max_de=max_de,
            pe_range=pe_range,
            include_missing_fin=include_missing_fin,
        )

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Phiên dữ liệu", fmt_date_key(selected_date_key))
        c2.metric("Số mã thỏa mãn", f"{len(df_screen):,} mã")
        c3.metric("Tốc độ truy vấn DWH", f"{query_ms:.2f} ms")
        avg_roe = f"{df_screen['roe'].mean():.2f}%" if not df_screen.empty and df_screen["roe"].notna().any() else "N/A"
        c4.metric("ROE TTM trung bình nhóm lọc", avg_roe)

        if df_screen.empty:
            st.info(
                "Không có mã cổ phiếu nào thỏa mãn đồng thời bộ điều kiện hiện tại. "
                "Bạn có thể nới rộng thanh trượt RSI / Đột biến KL hoặc chọn chế độ 'Cơ bản tốt & Dòng tiền mạnh' ở thanh bên trái."
            )
        else:
            df_display = pd.DataFrame({
                "Mã CK": df_screen["symbol"],
                "Tên doanh nghiệp": df_screen["company_name"],
                "Sàn": df_screen["exchange"],
                "Ngành ICB": df_screen["industry_name"],
                "Giá đóng cửa": df_screen["close_price"].round(2),
                "Khối lượng": df_screen["volume"],
                "Đột biến KL (20d)": df_screen["vol_ratio_20d"].map(lambda x: f"{x:.2f}x" if pd.notna(x) else ""),
                "RSI (14)": df_screen["rsi_14"].round(2),
                "MA20": df_screen["ma_20"].round(2),
                "P/E": df_screen["pe_ratio"].round(2),
                "P/B": df_screen["pb_ratio"].round(2),
                "ROE TTM (%)": df_screen["roe"].round(2),
                "EPS TTM (VNĐ)": df_screen["eps"].round(0),
                "D/E": df_screen["debt_to_equity"].round(2),
                "Tín hiệu": df_screen["signal"],
            })

            st.dataframe(df_display, use_container_width=True, hide_index=True, height=460)

            csv_bytes = df_display.to_csv(index=False).encode("utf-8-sig")
            st.download_button(
                label=f"📥 Xuất danh sách {len(df_display)} mã ra file CSV (Chuẩn Excel UTF-8)",
                data=csv_bytes,
                file_name=f"vn_stock_screener_{selected_date_key}.csv",
                mime="text/csv",
            )

    # ================= TAB 2: SYMBOL DETAIL & CHARTS =================
    with tab_detail:
        col_sel, col_win = st.columns([2, 1])
        default_sym = (
            df_screen["symbol"].iloc[0]
            if not df_screen.empty
            else ("FPT" if "FPT" in all_symbols else all_symbols[0])
        )
        default_idx = all_symbols.index(default_sym) if default_sym in all_symbols else 0

        with col_sel:
            chosen_symbol = st.selectbox(
                "Chọn mã cổ phiếu cần phân tích sâu",
                options=all_symbols,
                index=default_idx,
            )
        with col_win:
            window_label = st.selectbox(
                "Khung thời gian hiển thị đồ thị",
                options=["6 tháng (~130 phiên)", "1 năm (~250 phiên)", "3 năm (~750 phiên)", "5 năm (~1250 phiên)"],
                index=1,
            )
            window_map = {
                "6 tháng (~130 phiên)": 130,
                "1 năm (~250 phiên)": 250,
                "3 năm (~750 phiên)": 750,
                "5 năm (~1250 phiên)": 1250,
            }

        comp_meta, df_p, df_r = load_symbol_detail(chosen_symbol, window_map[window_label])

        if df_p.empty:
            st.warning(f"Mã {chosen_symbol} chưa có dữ liệu lịch sử giá trong kho dữ liệu.")
        else:
            latest_p = df_p.iloc[-1]
            latest_r = df_r.iloc[-1] if not df_r.empty else pd.Series(dtype="float64")

            st.subheader(
                f"{chosen_symbol} — {comp_meta.get('company_name', '')} "
                f"({comp_meta.get('exchange', '')} • {comp_meta.get('industry_name', '')})"
            )

            k1, k2, k3, k4, k5 = st.columns(5)
            k1.metric("Giá đóng cửa gần nhất", f"{latest_p['close_price']:.2f}", f"Phiên {fmt_date_key(latest_p['date_key'])}")
            vol_delta = f"{latest_p['vol_ratio_20d']:.2f}x TB 20p" if pd.notna(latest_p["vol_ratio_20d"]) else None
            k2.metric("Khối lượng khớp", f"{int(latest_p['volume']):,}", vol_delta)
            k3.metric("RSI (14)", f"{latest_p['rsi_14']:.2f}" if pd.notna(latest_p["rsi_14"]) else "N/A")
            pe_txt = f"{latest_r['pe_ratio']:.2f}" if pd.notna(latest_r.get("pe_ratio")) else "N/A"
            pb_txt = f"P/B: {latest_r['pb_ratio']:.2f}" if pd.notna(latest_r.get("pb_ratio")) else None
            k4.metric("Định giá P/E (TTM)", pe_txt, pb_txt)
            roe_txt = f"{latest_r['roe']:.2f}%" if pd.notna(latest_r.get("roe")) else "N/A"
            eps_txt = f"EPS: {latest_r['eps']:,.0f}đ" if pd.notna(latest_r.get("eps")) else None
            k5.metric("Hiệu quả ROE (TTM)", roe_txt, eps_txt)

            st.plotly_chart(build_candlestick_figure(chosen_symbol, df_p), use_container_width=True)

            st.divider()
            if df_r.empty:
                st.info(f"Mã {chosen_symbol} chưa có dữ liệu chỉ số tài chính theo quý.")
            else:
                st.plotly_chart(build_financial_figure(chosen_symbol, df_r), use_container_width=True)
                with st.expander("Xem bảng số liệu Tài chính chi tiết 8 Quý gần nhất"):
                    st.dataframe(
                        df_r[["period", "pe_ratio", "pb_ratio", "roe", "roa", "eps", "debt_to_equity"]].rename(
                            columns={
                                "period": "Kỳ BCTC",
                                "pe_ratio": "P/E",
                                "pb_ratio": "P/B",
                                "roe": "ROE TTM (%)",
                                "roa": "ROA TTM (%)",
                                "eps": "EPS TTM (VNĐ)",
                                "debt_to_equity": "Nợ / Vốn chủ (D/E)",
                            }
                        ),
                        use_container_width=True,
                        hide_index=True,
                    )

    # ================= TAB 3: PIPELINE MONITOR =================
    with tab_monitor:
        counts, df_logs, df_parts = load_pipeline_health()

        m1, m2, m3, m4 = st.columns(4)
        if not df_logs.empty:
            last_log = df_logs.iloc[0]
            m1.metric("Trạng thái ETL gần nhất", str(last_log["status"]), f"Batch {last_log['batch_date']}")
            m2.metric(
                "Số mã cập nhật / Tổng mã",
                f"{int(last_log['symbols_processed']):,} / {int(counts['companies']):,}",
                f"Thời gian nạp: {float(last_log['duration_seconds']):.2f}s",
            )
            m3.metric(
                "Tổng bản ghi Kho dữ liệu",
                f"{int(counts['prices']):,} giá",
                f"{int(counts['ratios']):,} bản ghi tài chính",
            )
            m4.metric(
                "Bản ghi bẩn đã loại bỏ (CN02)",
                f"{int(last_log['rows_rejected']):,} dòng",
                f"Phiên mới nhất: {fmt_date_key(counts['latest_date'])}",
            )
        else:
            st.info("Chưa có nhật ký nào trong bảng dwh.etl_pipeline_logs.")

        col_log, col_part = st.columns([3, 2])
        with col_log:
            st.subheader("📋 Nhật ký vận hành `dwh.etl_pipeline_logs`")
            st.dataframe(df_logs, use_container_width=True, hide_index=True, height=340)

        with col_part:
            st.subheader("🗂️ Phân bổ dữ liệu theo Partition năm")
            df_parts_active = df_parts[df_parts["row_count"] > 0]
            if not df_parts_active.empty:
                fig_part = go.Figure(
                    go.Bar(
                        x=df_parts_active["partition_name"].str.replace("dwh.fact_daily_prices_", "Năm "),
                        y=df_parts_active["row_count"],
                        marker_color="#0ea5e9",
                        text=df_parts_active["row_count"].map(lambda v: f"{v:,}"),
                        textposition="auto",
                    )
                )
                fig_part.update_layout(height=340, margin=dict(l=10, r=10, t=20, b=20))
                st.plotly_chart(fig_part, use_container_width=True)
            else:
                st.dataframe(df_parts, use_container_width=True, hide_index=True)

        rej_batch, df_rej = load_recent_rejected_sample()
        if not df_rej.empty:
            with st.expander(f"🔎 Xem mẫu các bản ghi giá vi phạm quy tắc bị tách riêng (Batch {rej_batch})"):
                st.dataframe(df_rej, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()