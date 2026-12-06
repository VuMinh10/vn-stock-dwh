# Kết quả Đo lường Hiệu năng Truy vấn PostgreSQL DWH (Giai đoạn 4)

- **Tổng bản ghi `dwh.fact_daily_prices`:** `1,451,624` dòng
- **Tổng bản ghi `dwh.fact_financial_ratios`:** `32,921` dòng
- **Ngày giao dịch mới nhất kiểm thử (`date_key`):** `20261204`

## 1. Bảng Tổng hợp Tốc độ Trước và Sau khi Tối ưu B-Tree Index

| Mã TV | Mục đích truy vấn | Trước Index (ms) | Sau Index (ms) | Tăng tốc | Chiến lược quét (Trước -> Sau) |
| :---: | :--- | ---: | ---: | :---: | :--- |
| **Q1** | Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07) | 48.282 | 7.527 | **6.41x** | `Index Scan, Seq Scan` -> `Index Scan, Bitmap Heap Scan, Bitmap Index Scan` |
| **Q2** | Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06) | 85.648 | 0.844 | **101.48x** | `Seq Scan` -> `Index Scan` |
| **Q3** | Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025) | 37.782 | 42.684 | **0.89x** | `Seq Scan` -> `Seq Scan` |

## 2. Chi tiết Kế hoạch Thực thi `EXPLAIN (ANALYZE, BUFFERS)`

### Q1: Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07)

```sql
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
WHERE p.date_key = 20261204
  AND c.exchange IN ('HOSE', 'HNX')
  AND p.rsi_14 <= 40
  AND p.vol_ratio_20d >= 1.2
  AND r.roe >= 15.0
  AND r.debt_to_equity <= 2.0
ORDER BY p.vol_ratio_20d DESC;
```

**Kế hoạch thực thi TRƯỚC khi đánh Index** *( cập nhật: 2026-12-04 17:36:23 )*:

```text
Sort  (cost=4695.95..4695.96 rows=1 width=128) (actual time=40.310..40.315 rows=5 loops=1)
  Sort Key: p.vol_ratio_20d DESC
  Sort Method: quicksort  Memory: 25kB
  Buffers: shared hit=1916
  ->  Nested Loop  (cost=1144.20..4695.94 rows=1 width=128) (actual time=35.603..40.283 rows=5 loops=1)
        Buffers: shared hit=1916
        ->  Nested Loop  (cost=1143.92..4683.09 rows=2 width=50) (actual time=35.558..40.203 rows=8 loops=1)
              Join Filter: ((p.symbol)::text = (r.symbol)::text)
              Rows Removed by Join Filter: 13400
              Buffers: shared hit=1892
              ->  Index Scan using fact_daily_prices_2026_company_key_date_key_key on fact_daily_prices_2026 p  (cost=0.42..3492.17 rows=17 width=33) (actual time=0.064..3.872 rows=61 loops=1)
                    Index Cond: (date_key = 20261204)
                    Filter: ((rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))
                    Rows Removed by Filter: 849
                    Buffers: shared hit=1488
              ->  Materialize  (cost=1143.50..1189.67 rows=5 width=21) (actual time=0.514..0.578 rows=220 loops=61)
                    Buffers: shared hit=404
                    ->  Subquery Scan on r  (cost=1143.50..1189.64 rows=5 width=21) (actual time=31.360..34.730 rows=236 loops=1)
                          Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))
                          Rows Removed by Filter: 951
                          Buffers: shared hit=404
                          ->  Unique  (cost=1143.50..1188.91 rows=49 width=71) (actual time=31.308..34.529 rows=1187 loops=1)
                                Buffers: shared hit=404
                                ->  Sort  (cost=1143.50..1166.20 rows=9081 width=71) (actual time=31.305..32.590 rows=25532 loops=1)
                                      Sort Key: fact_financial_ratios.symbol, fact_financial_ratios.year DESC, fact_financial_ratios.quarter DESC
                                      Sort Method: quicksort  Memory: 2714kB
                                      Buffers: shared hit=404
                                      ->  Seq Scan on fact_financial_ratios  (cost=0.00..546.49 rows=9081 width=71) (actual time=0.011..5.031 rows=25532 loops=1)
                                            Filter: (quarter > 0)
                                            Rows Removed by Filter: 7389
                                            Buffers: shared hit=404
        ->  Index Scan using dim_company_pkey on dim_company c  (cost=0.28..6.42 rows=1 width=86) (actual time=0.008..0.008 rows=1 loops=8)
              Index Cond: (company_key = p.company_key)
              Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))
              Rows Removed by Filter: 0
              Buffers: shared hit=24
Planning Time: 0.522 ms
Execution Time: 40.696 ms
```

**Kế hoạch thực thi SAU khi đánh Index** *( cập nhật: 2026-12-04 17:37:19 )*:

```text
Sort  (cost=2060.83..2060.84 rows=3 width=128) (actual time=6.923..6.926 rows=5 loops=1)
  Sort Key: p.vol_ratio_20d DESC
  Sort Method: quicksort  Memory: 25kB
  Buffers: shared hit=1270
  ->  Nested Loop  (cost=194.70..2060.81 rows=3 width=128) (actual time=0.980..6.912 rows=5 loops=1)
        Buffers: shared hit=1270
        ->  Hash Join  (cost=194.43..2035.95 rows=6 width=50) (actual time=0.966..6.877 rows=8 loops=1)
              Hash Cond: ((r.symbol)::text = (p.symbol)::text)
              Buffers: shared hit=1246
              ->  Subquery Scan on r  (cost=0.29..1841.12 rows=168 width=21) (actual time=0.063..6.707 rows=236 loops=1)
                    Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))
                    Rows Removed by Filter: 951
                    Buffers: shared hit=1181
                    ->  Unique  (cost=0.29..1818.46 rows=1511 width=71) (actual time=0.019..6.539 rows=1187 loops=1)
                          Buffers: shared hit=1181
                          ->  Index Scan using idx_fact_ratios_symbol_yq on fact_financial_ratios  (cost=0.29..1754.76 rows=25480 width=71) (actual time=0.018..4.902 rows=25532 loops=1)
                                Index Cond: (quarter > 0)
                                Buffers: shared hit=1181
              ->  Hash  (cost=193.50..193.50 rows=51 width=33) (actual time=0.132..0.133 rows=61 loops=1)
                    Buckets: 1024  Batches: 1  Memory Usage: 13kB
                    Buffers: shared hit=65
                    ->  Bitmap Heap Scan on fact_daily_prices_2026 p  (cost=6.93..193.50 rows=51 width=33) (actual time=0.047..0.117 rows=61 loops=1)
                          Recheck Cond: ((date_key = 20261204) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))
                          Heap Blocks: exact=61
                          Buffers: shared hit=65
                          ->  Bitmap Index Scan on fact_daily_prices_2026_date_key_rsi_14_vol_ratio_20d_idx  (cost=0.00..6.92 rows=51 width=0) (actual time=0.037..0.037 rows=61 loops=1)
                                Index Cond: ((date_key = 20261204) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))
                                Buffers: shared hit=4
        ->  Index Scan using dim_company_pkey on dim_company c  (cost=0.28..4.14 rows=1 width=86) (actual time=0.004..0.004 rows=1 loops=8)
              Index Cond: (company_key = p.company_key)
              Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))
              Rows Removed by Filter: 0
              Buffers: shared hit=24
Planning:
  Buffers: shared hit=6
Planning Time: 0.448 ms
Execution Time: 7.067 ms
```

### Q2: Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06)

```sql
SELECT
    date_key, open_price, high_price, low_price, close_price, volume,
    ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d
FROM dwh.fact_daily_prices
WHERE symbol = 'FPT'
ORDER BY date_key DESC;
```

**Kế hoạch thực thi TRƯỚC khi đánh Index** *( cập nhật: 2026-12-04 17:36:23 )*:

```text
Gather Merge  (cost=28932.96..30156.18 rows=10484 width=71) (actual time=74.048..81.671 rows=1475 loops=1)
  Workers Planned: 2
  Workers Launched: 2
  Buffers: shared hit=15214 read=9784 written=87
  ->  Sort  (cost=27932.93..27946.04 rows=5242 width=71) (actual time=68.243..68.281 rows=492 loops=3)
        Sort Key: fact_daily_prices.date_key DESC
        Sort Method: quicksort  Memory: 98kB
        Buffers: shared hit=15214 read=9784 written=87
        Worker 0:  Sort Method: quicksort  Memory: 68kB
        Worker 1:  Sort Method: quicksort  Memory: 84kB
        ->  Parallel Append  (cost=0.00..27609.09 rows=5242 width=71) (actual time=12.501..67.719 rows=492 loops=3)
              Buffers: shared hit=15142 read=9784 written=87
              ->  Parallel Seq Scan on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.00..5565.46 rows=1043 width=71) (actual time=16.479..46.832 rows=250 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 299333
                    Buffers: shared hit=1432 read=3595 written=23
              ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.00..4572.78 rows=823 width=71) (actual time=11.472..34.474 rows=249 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 238963
                    Buffers: shared hit=1187 read=2953 written=32
              ->  Parallel Seq Scan on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.00..4556.96 rows=935 width=71) (actual time=4.627..11.517 rows=83 loops=3)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 79743
                    Buffers: shared hit=890 read=3236 written=32
              ->  Parallel Seq Scan on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.00..4511.41 rows=849 width=71) (actual time=4.666..16.700 rows=125 loops=2)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 117920
                    Buffers: shared hit=4084
              ->  Parallel Seq Scan on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.00..4411.37 rows=882 width=71) (actual time=7.113..25.351 rows=249 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 231048
                    Buffers: shared hit=3994
              ->  Parallel Seq Scan on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.00..3927.84 rows=707 width=71) (actual time=9.539..28.366 rows=228 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 205734
                    Buffers: shared hit=3555
              ->  Parallel Seq Scan on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.00..12.35 rows=1 width=168) (actual time=0.000..0.001 rows=0 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
              ->  Parallel Seq Scan on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.00..12.35 rows=1 width=168) (actual time=0.001..0.001 rows=0 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
              ->  Parallel Seq Scan on fact_daily_prices_default fact_daily_prices_9  (cost=0.00..12.35 rows=1 width=168) (actual time=0.004..0.004 rows=0 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
Planning:
  Buffers: shared hit=6
Planning Time: 0.449 ms
Execution Time: 81.914 ms
```

**Kế hoạch thực thi SAU khi đánh Index** *( cập nhật: 2026-12-04 17:37:19 )*:

```text
Merge Append  (cost=3.04..2526.03 rows=1412 width=71) (actual time=0.116..0.608 rows=1475 loops=1)
  Sort Key: fact_daily_prices.date_key DESC
  Buffers: shared hit=62
  ->  Index Scan using fact_daily_prices_2020_symbol_date_key_idx on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.12..8.14 rows=1 width=168) (actual time=0.012..0.012 rows=0 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=2
  ->  Index Scan using fact_daily_prices_2021_symbol_date_key_idx on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.42..575.29 rows=330 width=71) (actual time=0.024..0.106 rows=250 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=9
  ->  Index Scan using fact_daily_prices_2022_symbol_date_key_idx on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.42..297.91 rows=167 width=71) (actual time=0.015..0.099 rows=249 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=9
  ->  Index Scan using fact_daily_prices_2023_symbol_date_key_idx on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.42..534.64 rows=308 width=71) (actual time=0.014..0.077 rows=249 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=9
  ->  Index Scan using fact_daily_prices_2024_symbol_date_key_idx on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.42..287.14 rows=161 width=71) (actual time=0.016..0.063 rows=250 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=10
  ->  Index Scan using fact_daily_prices_2025_symbol_date_key_idx on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.42..288.93 rows=162 width=71) (actual time=0.011..0.056 rows=249 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=9
  ->  Index Scan using fact_daily_prices_2026_symbol_date_key_idx on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.42..488.12 rows=281 width=71) (actual time=0.012..0.056 rows=228 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=10
  ->  Index Scan using fact_daily_prices_2027_symbol_date_key_idx on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.12..8.14 rows=1 width=168) (actual time=0.007..0.007 rows=0 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=2
  ->  Index Scan using fact_daily_prices_default_symbol_date_key_idx on fact_daily_prices_default fact_daily_prices_9  (cost=0.12..8.14 rows=1 width=168) (actual time=0.006..0.006 rows=0 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=2
Planning:
  Buffers: shared hit=12
Planning Time: 0.381 ms
Execution Time: 0.861 ms
```

### Q3: Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025)

```sql
SELECT
    symbol, date_key, close_price, volume, vol_ratio_20d, rsi_14
FROM dwh.fact_daily_prices
WHERE date_key BETWEEN 20250101 AND 20251231
  AND rsi_14 <= 30
  AND vol_ratio_20d >= 2.0
ORDER BY date_key DESC;
```

**Kế hoạch thực thi TRƯỚC khi đánh Index** *( cập nhật: 2026-12-04 17:36:23 )*:

```text
Sort  (cost=5812.29..5812.94 rows=260 width=33) (actual time=37.439..37.541 rows=1306 loops=1)
  Sort Key: fact_daily_prices.date_key DESC
  Sort Method: quicksort  Memory: 151kB
  Buffers: shared hit=1315 read=2825
  ->  Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..5801.86 rows=260 width=33) (actual time=0.044..36.954 rows=1306 loops=1)
        Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))
        Rows Removed by Filter: 237906
        Buffers: shared hit=1315 read=2825
Planning Time: 0.149 ms
Execution Time: 37.657 ms
```

**Kế hoạch thực thi SAU khi đánh Index** *( cập nhật: 2026-12-04 17:37:19 )*:

```text
Gather Merge  (cost=7146.38..7219.19 rows=624 width=33) (actual time=27.035..32.135 rows=1306 loops=1)
  Workers Planned: 2
  Workers Launched: 2
  Buffers: shared hit=1330 read=2882 written=26
  ->  Sort  (cost=6146.36..6147.14 rows=312 width=33) (actual time=22.109..22.155 rows=435 loops=3)
        Sort Key: fact_daily_prices.date_key DESC
        Sort Method: quicksort  Memory: 65kB
        Buffers: shared hit=1330 read=2882 written=26
        Worker 0:  Sort Method: quicksort  Memory: 57kB
        Worker 1:  Sort Method: quicksort  Memory: 54kB
        ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..6133.43 rows=312 width=33) (actual time=0.314..21.594 rows=435 loops=3)
              Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))
              Rows Removed by Filter: 79302
              Buffers: shared hit=1258 read=2882 written=26
Planning:
  Buffers: shared hit=10
Planning Time: 0.355 ms
Execution Time: 32.285 ms
```

<!-- BENCHMARK_STATE:{"before": {"timestamp": "2026-12-04 17:36:23", "queries": {"Q1": {"title": "Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07)", "sql": "WITH latest_ratios AS (\n    SELECT DISTINCT ON (symbol)\n        symbol, pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity\n    FROM dwh.fact_financial_ratios\n    WHERE quarter > 0\n    ORDER BY symbol, year DESC, quarter DESC\n)\nSELECT\n    p.symbol,\n    c.company_name,\n    c.exchange,\n    c.industry_name,\n    p.close_price,\n    p.volume,\n    p.vol_ratio_20d,\n    p.rsi_14,\n    r.roe,\n    r.pe_ratio,\n    r.debt_to_equity\nFROM dwh.fact_daily_prices p\nINNER JOIN dwh.dim_company c ON c.company_key = p.company_key\nLEFT JOIN latest_ratios r ON r.symbol = p.symbol\nWHERE p.date_key = 20261204\n  AND c.exchange IN ('HOSE', 'HNX')\n  AND p.rsi_14 <= 40\n  AND p.vol_ratio_20d >= 1.2\n  AND r.roe >= 15.0\n  AND r.debt_to_equity <= 2.0\nORDER BY p.vol_ratio_20d DESC;", "execution_ms": 48.282, "planning_ms": 0.522, "scan_summary": "Index Scan, Seq Scan", "plan_text": "Sort  (cost=4695.95..4695.96 rows=1 width=128) (actual time=40.310..40.315 rows=5 loops=1)\n  Sort Key: p.vol_ratio_20d DESC\n  Sort Method: quicksort  Memory: 25kB\n  Buffers: shared hit=1916\n  ->  Nested Loop  (cost=1144.20..4695.94 rows=1 width=128) (actual time=35.603..40.283 rows=5 loops=1)\n        Buffers: shared hit=1916\n        ->  Nested Loop  (cost=1143.92..4683.09 rows=2 width=50) (actual time=35.558..40.203 rows=8 loops=1)\n              Join Filter: ((p.symbol)::text = (r.symbol)::text)\n              Rows Removed by Join Filter: 13400\n              Buffers: shared hit=1892\n              ->  Index Scan using fact_daily_prices_2026_company_key_date_key_key on fact_daily_prices_2026 p  (cost=0.42..3492.17 rows=17 width=33) (actual time=0.064..3.872 rows=61 loops=1)\n                    Index Cond: (date_key = 20261204)\n                    Filter: ((rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))\n                    Rows Removed by Filter: 849\n                    Buffers: shared hit=1488\n              ->  Materialize  (cost=1143.50..1189.67 rows=5 width=21) (actual time=0.514..0.578 rows=220 loops=61)\n                    Buffers: shared hit=404\n                    ->  Subquery Scan on r  (cost=1143.50..1189.64 rows=5 width=21) (actual time=31.360..34.730 rows=236 loops=1)\n                          Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))\n                          Rows Removed by Filter: 951\n                          Buffers: shared hit=404\n                          ->  Unique  (cost=1143.50..1188.91 rows=49 width=71) (actual time=31.308..34.529 rows=1187 loops=1)\n                                Buffers: shared hit=404\n                                ->  Sort  (cost=1143.50..1166.20 rows=9081 width=71) (actual time=31.305..32.590 rows=25532 loops=1)\n                                      Sort Key: fact_financial_ratios.symbol, fact_financial_ratios.year DESC, fact_financial_ratios.quarter DESC\n                                      Sort Method: quicksort  Memory: 2714kB\n                                      Buffers: shared hit=404\n                                      ->  Seq Scan on fact_financial_ratios  (cost=0.00..546.49 rows=9081 width=71) (actual time=0.011..5.031 rows=25532 loops=1)\n                                            Filter: (quarter > 0)\n                                            Rows Removed by Filter: 7389\n                                            Buffers: shared hit=404\n        ->  Index Scan using dim_company_pkey on dim_company c  (cost=0.28..6.42 rows=1 width=86) (actual time=0.008..0.008 rows=1 loops=8)\n              Index Cond: (company_key = p.company_key)\n              Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))\n              Rows Removed by Filter: 0\n              Buffers: shared hit=24\nPlanning Time: 0.522 ms\nExecution Time: 40.696 ms"}, "Q2": {"title": "Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06)", "sql": "SELECT\n    date_key, open_price, high_price, low_price, close_price, volume,\n    ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d\nFROM dwh.fact_daily_prices\nWHERE symbol = 'FPT'\nORDER BY date_key DESC;", "execution_ms": 85.648, "planning_ms": 0.432, "scan_summary": "Seq Scan", "plan_text": "Gather Merge  (cost=28932.96..30156.18 rows=10484 width=71) (actual time=74.048..81.671 rows=1475 loops=1)\n  Workers Planned: 2\n  Workers Launched: 2\n  Buffers: shared hit=15214 read=9784 written=87\n  ->  Sort  (cost=27932.93..27946.04 rows=5242 width=71) (actual time=68.243..68.281 rows=492 loops=3)\n        Sort Key: fact_daily_prices.date_key DESC\n        Sort Method: quicksort  Memory: 98kB\n        Buffers: shared hit=15214 read=9784 written=87\n        Worker 0:  Sort Method: quicksort  Memory: 68kB\n        Worker 1:  Sort Method: quicksort  Memory: 84kB\n        ->  Parallel Append  (cost=0.00..27609.09 rows=5242 width=71) (actual time=12.501..67.719 rows=492 loops=3)\n              Buffers: shared hit=15142 read=9784 written=87\n              ->  Parallel Seq Scan on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.00..5565.46 rows=1043 width=71) (actual time=16.479..46.832 rows=250 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 299333\n                    Buffers: shared hit=1432 read=3595 written=23\n              ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.00..4572.78 rows=823 width=71) (actual time=11.472..34.474 rows=249 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 238963\n                    Buffers: shared hit=1187 read=2953 written=32\n              ->  Parallel Seq Scan on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.00..4556.96 rows=935 width=71) (actual time=4.627..11.517 rows=83 loops=3)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 79743\n                    Buffers: shared hit=890 read=3236 written=32\n              ->  Parallel Seq Scan on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.00..4511.41 rows=849 width=71) (actual time=4.666..16.700 rows=125 loops=2)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 117920\n                    Buffers: shared hit=4084\n              ->  Parallel Seq Scan on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.00..4411.37 rows=882 width=71) (actual time=7.113..25.351 rows=249 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 231048\n                    Buffers: shared hit=3994\n              ->  Parallel Seq Scan on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.00..3927.84 rows=707 width=71) (actual time=9.539..28.366 rows=228 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 205734\n                    Buffers: shared hit=3555\n              ->  Parallel Seq Scan on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.00..12.35 rows=1 width=168) (actual time=0.000..0.001 rows=0 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n              ->  Parallel Seq Scan on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.00..12.35 rows=1 width=168) (actual time=0.001..0.001 rows=0 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n              ->  Parallel Seq Scan on fact_daily_prices_default fact_daily_prices_9  (cost=0.00..12.35 rows=1 width=168) (actual time=0.004..0.004 rows=0 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\nPlanning:\n  Buffers: shared hit=6\nPlanning Time: 0.449 ms\nExecution Time: 81.914 ms"}, "Q3": {"title": "Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025)", "sql": "SELECT\n    symbol, date_key, close_price, volume, vol_ratio_20d, rsi_14\nFROM dwh.fact_daily_prices\nWHERE date_key BETWEEN 20250101 AND 20251231\n  AND rsi_14 <= 30\n  AND vol_ratio_20d >= 2.0\nORDER BY date_key DESC;", "execution_ms": 37.782, "planning_ms": 0.16, "scan_summary": "Seq Scan", "plan_text": "Sort  (cost=5812.29..5812.94 rows=260 width=33) (actual time=37.439..37.541 rows=1306 loops=1)\n  Sort Key: fact_daily_prices.date_key DESC\n  Sort Method: quicksort  Memory: 151kB\n  Buffers: shared hit=1315 read=2825\n  ->  Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..5801.86 rows=260 width=33) (actual time=0.044..36.954 rows=1306 loops=1)\n        Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))\n        Rows Removed by Filter: 237906\n        Buffers: shared hit=1315 read=2825\nPlanning Time: 0.149 ms\nExecution Time: 37.657 ms"}}, "total_prices": 1451624, "total_ratios": 32921, "latest_date_key": 20261204}, "after": {"timestamp": "2026-12-04 17:37:19", "queries": {"Q1": {"title": "Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07)", "sql": "WITH latest_ratios AS (\n    SELECT DISTINCT ON (symbol)\n        symbol, pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity\n    FROM dwh.fact_financial_ratios\n    WHERE quarter > 0\n    ORDER BY symbol, year DESC, quarter DESC\n)\nSELECT\n    p.symbol,\n    c.company_name,\n    c.exchange,\n    c.industry_name,\n    p.close_price,\n    p.volume,\n    p.vol_ratio_20d,\n    p.rsi_14,\n    r.roe,\n    r.pe_ratio,\n    r.debt_to_equity\nFROM dwh.fact_daily_prices p\nINNER JOIN dwh.dim_company c ON c.company_key = p.company_key\nLEFT JOIN latest_ratios r ON r.symbol = p.symbol\nWHERE p.date_key = 20261204\n  AND c.exchange IN ('HOSE', 'HNX')\n  AND p.rsi_14 <= 40\n  AND p.vol_ratio_20d >= 1.2\n  AND r.roe >= 15.0\n  AND r.debt_to_equity <= 2.0\nORDER BY p.vol_ratio_20d DESC;", "execution_ms": 7.527, "planning_ms": 0.553, "scan_summary": "Index Scan, Bitmap Heap Scan, Bitmap Index Scan", "plan_text": "Sort  (cost=2060.83..2060.84 rows=3 width=128) (actual time=6.923..6.926 rows=5 loops=1)\n  Sort Key: p.vol_ratio_20d DESC\n  Sort Method: quicksort  Memory: 25kB\n  Buffers: shared hit=1270\n  ->  Nested Loop  (cost=194.70..2060.81 rows=3 width=128) (actual time=0.980..6.912 rows=5 loops=1)\n        Buffers: shared hit=1270\n        ->  Hash Join  (cost=194.43..2035.95 rows=6 width=50) (actual time=0.966..6.877 rows=8 loops=1)\n              Hash Cond: ((r.symbol)::text = (p.symbol)::text)\n              Buffers: shared hit=1246\n              ->  Subquery Scan on r  (cost=0.29..1841.12 rows=168 width=21) (actual time=0.063..6.707 rows=236 loops=1)\n                    Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))\n                    Rows Removed by Filter: 951\n                    Buffers: shared hit=1181\n                    ->  Unique  (cost=0.29..1818.46 rows=1511 width=71) (actual time=0.019..6.539 rows=1187 loops=1)\n                          Buffers: shared hit=1181\n                          ->  Index Scan using idx_fact_ratios_symbol_yq on fact_financial_ratios  (cost=0.29..1754.76 rows=25480 width=71) (actual time=0.018..4.902 rows=25532 loops=1)\n                                Index Cond: (quarter > 0)\n                                Buffers: shared hit=1181\n              ->  Hash  (cost=193.50..193.50 rows=51 width=33) (actual time=0.132..0.133 rows=61 loops=1)\n                    Buckets: 1024  Batches: 1  Memory Usage: 13kB\n                    Buffers: shared hit=65\n                    ->  Bitmap Heap Scan on fact_daily_prices_2026 p  (cost=6.93..193.50 rows=51 width=33) (actual time=0.047..0.117 rows=61 loops=1)\n                          Recheck Cond: ((date_key = 20261204) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))\n                          Heap Blocks: exact=61\n                          Buffers: shared hit=65\n                          ->  Bitmap Index Scan on fact_daily_prices_2026_date_key_rsi_14_vol_ratio_20d_idx  (cost=0.00..6.92 rows=51 width=0) (actual time=0.037..0.037 rows=61 loops=1)\n                                Index Cond: ((date_key = 20261204) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))\n                                Buffers: shared hit=4\n        ->  Index Scan using dim_company_pkey on dim_company c  (cost=0.28..4.14 rows=1 width=86) (actual time=0.004..0.004 rows=1 loops=8)\n              Index Cond: (company_key = p.company_key)\n              Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))\n              Rows Removed by Filter: 0\n              Buffers: shared hit=24\nPlanning:\n  Buffers: shared hit=6\nPlanning Time: 0.448 ms\nExecution Time: 7.067 ms"}, "Q2": {"title": "Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06)", "sql": "SELECT\n    date_key, open_price, high_price, low_price, close_price, volume,\n    ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d\nFROM dwh.fact_daily_prices\nWHERE symbol = 'FPT'\nORDER BY date_key DESC;", "execution_ms": 0.844, "planning_ms": 0.511, "scan_summary": "Index Scan", "plan_text": "Merge Append  (cost=3.04..2526.03 rows=1412 width=71) (actual time=0.116..0.608 rows=1475 loops=1)\n  Sort Key: fact_daily_prices.date_key DESC\n  Buffers: shared hit=62\n  ->  Index Scan using fact_daily_prices_2020_symbol_date_key_idx on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.12..8.14 rows=1 width=168) (actual time=0.012..0.012 rows=0 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=2\n  ->  Index Scan using fact_daily_prices_2021_symbol_date_key_idx on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.42..575.29 rows=330 width=71) (actual time=0.024..0.106 rows=250 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=9\n  ->  Index Scan using fact_daily_prices_2022_symbol_date_key_idx on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.42..297.91 rows=167 width=71) (actual time=0.015..0.099 rows=249 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=9\n  ->  Index Scan using fact_daily_prices_2023_symbol_date_key_idx on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.42..534.64 rows=308 width=71) (actual time=0.014..0.077 rows=249 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=9\n  ->  Index Scan using fact_daily_prices_2024_symbol_date_key_idx on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.42..287.14 rows=161 width=71) (actual time=0.016..0.063 rows=250 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=10\n  ->  Index Scan using fact_daily_prices_2025_symbol_date_key_idx on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.42..288.93 rows=162 width=71) (actual time=0.011..0.056 rows=249 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=9\n  ->  Index Scan using fact_daily_prices_2026_symbol_date_key_idx on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.42..488.12 rows=281 width=71) (actual time=0.012..0.056 rows=228 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=10\n  ->  Index Scan using fact_daily_prices_2027_symbol_date_key_idx on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.12..8.14 rows=1 width=168) (actual time=0.007..0.007 rows=0 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=2\n  ->  Index Scan using fact_daily_prices_default_symbol_date_key_idx on fact_daily_prices_default fact_daily_prices_9  (cost=0.12..8.14 rows=1 width=168) (actual time=0.006..0.006 rows=0 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=2\nPlanning:\n  Buffers: shared hit=12\nPlanning Time: 0.381 ms\nExecution Time: 0.861 ms"}, "Q3": {"title": "Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025)", "sql": "SELECT\n    symbol, date_key, close_price, volume, vol_ratio_20d, rsi_14\nFROM dwh.fact_daily_prices\nWHERE date_key BETWEEN 20250101 AND 20251231\n  AND rsi_14 <= 30\n  AND vol_ratio_20d >= 2.0\nORDER BY date_key DESC;", "execution_ms": 42.684, "planning_ms": 0.357, "scan_summary": "Seq Scan", "plan_text": "Gather Merge  (cost=7146.38..7219.19 rows=624 width=33) (actual time=27.035..32.135 rows=1306 loops=1)\n  Workers Planned: 2\n  Workers Launched: 2\n  Buffers: shared hit=1330 read=2882 written=26\n  ->  Sort  (cost=6146.36..6147.14 rows=312 width=33) (actual time=22.109..22.155 rows=435 loops=3)\n        Sort Key: fact_daily_prices.date_key DESC\n        Sort Method: quicksort  Memory: 65kB\n        Buffers: shared hit=1330 read=2882 written=26\n        Worker 0:  Sort Method: quicksort  Memory: 57kB\n        Worker 1:  Sort Method: quicksort  Memory: 54kB\n        ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..6133.43 rows=312 width=33) (actual time=0.314..21.594 rows=435 loops=3)\n              Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))\n              Rows Removed by Filter: 79302\n              Buffers: shared hit=1258 read=2882 written=26\nPlanning:\n  Buffers: shared hit=10\nPlanning Time: 0.355 ms\nExecution Time: 32.285 ms"}}, "total_prices": 1451624, "total_ratios": 32921, "latest_date_key": 20261204}}-->
