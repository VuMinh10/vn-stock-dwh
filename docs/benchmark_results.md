# Kết quả Đo lường Hiệu năng Truy vấn PostgreSQL DWH (Giai đoạn 4)

- **Tổng bản ghi `dwh.fact_daily_prices`:** `1,435,430` dòng
- **Tổng bản ghi `dwh.fact_financial_ratios`:** `32,925` dòng
- **Ngày giao dịch mới nhất kiểm thử (`date_key`):** `20261118`

## 1. Bảng Tổng hợp Tốc độ Trước và Sau khi Tối ưu B-Tree Index

| Mã TV | Mục đích truy vấn | Trước Index (ms) | Sau Index (ms) | Tăng tốc | Chiến lược quét (Trước -> Sau) |
| :---: | :--- | ---: | ---: | :---: | :--- |
| **Q1** | Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07) | 65.618 | 7.944 | **8.26x** | `Index Scan, Seq Scan` -> `Index Scan, Bitmap Heap Scan, Bitmap Index Scan` |
| **Q2** | Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06) | 147.701 | 1.202 | **122.88x** | `Seq Scan` -> `Index Scan` |
| **Q3** | Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025) | 42.384 | 48.862 | **0.87x** | `Seq Scan` -> `Seq Scan` |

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
WHERE p.date_key = 20261118
  AND c.exchange IN ('HOSE', 'HNX')
  AND p.rsi_14 <= 40
  AND p.vol_ratio_20d >= 1.2
  AND r.roe >= 15.0
  AND r.debt_to_equity <= 2.0
ORDER BY p.vol_ratio_20d DESC;
```

**Kế hoạch thực thi TRƯỚC khi đánh Index** *( cập nhật: 2026-12-13 21:56:38 )*:

```text
Sort  (cost=7487.48..7487.48 rows=2 width=128) (actual time=53.517..53.521 rows=0 loops=1)
  Sort Key: p.vol_ratio_20d DESC
  Sort Method: quicksort  Memory: 25kB
  Buffers: shared hit=2552
  ->  Nested Loop  (cost=2674.71..7487.47 rows=2 width=128) (actual time=53.494..53.498 rows=0 loops=1)
        Join Filter: ((p.symbol)::text = (r.symbol)::text)
        Rows Removed by Join Filter: 466
        Buffers: shared hit=2552
        ->  Subquery Scan on r  (cost=2674.29..2824.85 rows=168 width=21) (actual time=43.522..50.641 rows=233 loops=1)
              Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))
              Rows Removed by Filter: 954
              Buffers: shared hit=390
              ->  Unique  (cost=2674.29..2802.18 rows=1511 width=71) (actual time=43.464..50.180 rows=1187 loops=1)
                    Buffers: shared hit=390
                    ->  Sort  (cost=2674.29..2738.23 rows=25579 width=71) (actual time=43.459..47.013 rows=25535 loops=1)
                          Sort Key: fact_financial_ratios.symbol, fact_financial_ratios.year DESC, fact_financial_ratios.quarter DESC
                          Sort Method: quicksort  Memory: 2714kB
                          Buffers: shared hit=390
                          ->  Seq Scan on fact_financial_ratios  (cost=0.00..801.56 rows=25579 width=71) (actual time=0.022..8.609 rows=25535 loops=1)
                                Filter: (quarter > 0)
                                Rows Removed by Filter: 7390
                                Buffers: shared hit=390
        ->  Materialize  (cost=0.42..4609.75 rows=21 width=111) (actual time=0.001..0.012 rows=2 loops=233)
              Buffers: shared hit=2162
              ->  Nested Loop  (cost=0.42..4609.65 rows=21 width=111) (actual time=0.191..2.599 rows=2 loops=1)
                    Buffers: shared hit=2162
                    ->  Seq Scan on dim_company c  (cost=0.00..43.96 rows=707 width=86) (actual time=0.030..0.458 rows=707 loops=1)
                          Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))
                          Rows Removed by Filter: 810
                          Buffers: shared hit=25
                    ->  Index Scan using fact_daily_prices_2026_company_key_date_key_key on fact_daily_prices_2026 p  (cost=0.42..6.45 rows=1 width=33) (actual time=0.003..0.003 rows=0 loops=707)
                          Index Cond: ((company_key = c.company_key) AND (date_key = 20261118))
                          Filter: ((rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))
                          Rows Removed by Filter: 0
                          Buffers: shared hit=2137
Planning:
  Buffers: shared hit=6
Planning Time: 0.882 ms
Execution Time: 53.975 ms
```

**Kế hoạch thực thi SAU khi đánh Index** *( cập nhật: 2026-12-13 21:57:00 )*:

```text
Sort  (cost=2005.12..2005.13 rows=2 width=128) (actual time=9.237..9.243 rows=0 loops=1)
  Sort Key: p.vol_ratio_20d DESC
  Sort Method: quicksort  Memory: 25kB
  Buffers: shared hit=1167
  ->  Nested Loop  (cost=179.49..2005.11 rows=2 width=128) (actual time=9.223..9.230 rows=0 loops=1)
        Buffers: shared hit=1167
        ->  Hash Join  (cost=179.22..1990.00 rows=5 width=50) (actual time=9.222..9.228 rows=0 loops=1)
              Hash Cond: ((r.symbol)::text = (p.symbol)::text)
              Buffers: shared hit=1167
              ->  Subquery Scan on r  (cost=0.29..1810.39 rows=168 width=21) (actual time=0.067..9.128 rows=233 loops=1)
                    Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))
                    Rows Removed by Filter: 954
                    Buffers: shared hit=1160
                    ->  Unique  (cost=0.29..1787.73 rows=1511 width=71) (actual time=0.023..8.908 rows=1187 loops=1)
                          Buffers: shared hit=1160
                          ->  Index Scan using idx_fact_ratios_symbol_yq on fact_financial_ratios  (cost=0.29..1724.04 rows=25475 width=71) (actual time=0.022..6.811 rows=25535 loops=1)
                                Index Cond: (quarter > 0)
                                Buffers: shared hit=1160
              ->  Hash  (cost=178.34..178.34 rows=47 width=33) (actual time=0.037..0.038 rows=4 loops=1)
                    Buckets: 1024  Batches: 1  Memory Usage: 9kB
                    Buffers: shared hit=7
                    ->  Bitmap Heap Scan on fact_daily_prices_2026 p  (cost=6.68..178.34 rows=47 width=33) (actual time=0.021..0.027 rows=4 loops=1)
                          Recheck Cond: ((date_key = 20261118) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))
                          Heap Blocks: exact=4
                          Buffers: shared hit=7
                          ->  Bitmap Index Scan on fact_daily_prices_2026_date_key_rsi_14_vol_ratio_20d_idx  (cost=0.00..6.67 rows=47 width=0) (actual time=0.016..0.016 rows=4 loops=1)
                                Index Cond: ((date_key = 20261118) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))
                                Buffers: shared hit=3
        ->  Index Scan using dim_company_pkey on dim_company c  (cost=0.28..3.02 rows=1 width=86) (never executed)
              Index Cond: (company_key = p.company_key)
              Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))
Planning:
  Buffers: shared hit=6
Planning Time: 0.892 ms
Execution Time: 9.426 ms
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

**Kế hoạch thực thi TRƯỚC khi đánh Index** *( cập nhật: 2026-12-13 21:56:38 )*:

```text
Gather Merge  (cost=32202.28..32298.88 rows=828 width=71) (actual time=124.662..131.210 rows=1457 loops=1)
  Workers Planned: 2
  Workers Launched: 2
  Buffers: shared hit=4474 read=19304
  ->  Sort  (cost=31202.25..31203.29 rows=414 width=71) (actual time=114.255..114.301 rows=486 loops=3)
        Sort Key: fact_daily_prices.date_key DESC
        Sort Method: quicksort  Memory: 102kB
        Buffers: shared hit=4474 read=19304
        Worker 0:  Sort Method: quicksort  Memory: 62kB
        Worker 1:  Sort Method: quicksort  Memory: 84kB
        ->  Parallel Append  (cost=0.00..31184.26 rows=414 width=71) (actual time=15.409..112.729 rows=486 loops=3)
              Buffers: shared hit=4402 read=19304
              ->  Seq Scan on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.00..0.00 rows=1 width=168) (actual time=0.031..0.032 rows=0 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
              ->  Seq Scan on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.00..0.00 rows=1 width=168) (actual time=0.006..0.007 rows=0 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
              ->  Seq Scan on fact_daily_prices_default fact_daily_prices_9  (cost=0.00..0.00 rows=1 width=168) (actual time=0.010..0.011 rows=0 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
              ->  Parallel Seq Scan on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.00..6405.80 rows=86 width=71) (actual time=12.877..59.431 rows=250 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 298655
                    Buffers: shared read=4849
              ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.00..5213.69 rows=68 width=71) (actual time=23.909..68.865 rows=249 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 238924
                    Buffers: shared hit=2009 read=1959
              ->  Parallel Seq Scan on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.00..5212.87 rows=70 width=71) (actual time=8.286..19.777 rows=83 loops=3)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 79589
                    Buffers: shared hit=1996 read=1972
              ->  Parallel Seq Scan on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.00..5145.84 rows=68 width=71) (actual time=12.361..30.437 rows=125 loops=2)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 117844
                    Buffers: shared read=3917
              ->  Parallel Seq Scan on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.00..5035.75 rows=66 width=71) (actual time=14.626..56.824 rows=249 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 230679
                    Buffers: shared read=3833
              ->  Parallel Seq Scan on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.00..4168.24 rows=53 width=71) (actual time=9.379..32.466 rows=210 loops=1)
                    Filter: ((symbol)::text = 'FPT'::text)
                    Rows Removed by Filter: 191261
                    Buffers: shared hit=397 read=2774
Planning:
  Buffers: shared hit=6
Planning Time: 0.594 ms
Execution Time: 131.557 ms
```

**Kế hoạch thực thi SAU khi đánh Index** *( cập nhật: 2026-12-13 21:57:00 )*:

```text
Merge Append  (cost=3.04..1805.66 rows=990 width=71) (actual time=0.379..0.764 rows=1457 loops=1)
  Sort Key: fact_daily_prices.date_key DESC
  Buffers: shared hit=58
  ->  Index Scan using fact_daily_prices_2020_symbol_date_key_idx on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.12..8.14 rows=1 width=168) (actual time=0.023..0.023 rows=0 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=2
  ->  Index Scan using fact_daily_prices_2021_symbol_date_key_idx on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.42..369.00 rows=208 width=71) (actual time=0.172..0.213 rows=250 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=8
  ->  Index Scan using fact_daily_prices_2022_symbol_date_key_idx on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.42..296.04 rows=166 width=71) (actual time=0.050..0.089 rows=249 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=8
  ->  Index Scan using fact_daily_prices_2023_symbol_date_key_idx on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.42..285.35 rows=160 width=71) (actual time=0.031..0.071 rows=249 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=8
  ->  Index Scan using fact_daily_prices_2024_symbol_date_key_idx on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.42..290.65 rows=163 width=71) (actual time=0.029..0.071 rows=250 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=10
  ->  Index Scan using fact_daily_prices_2025_symbol_date_key_idx on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.42..288.88 rows=162 width=71) (actual time=0.021..0.083 rows=249 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=9
  ->  Index Scan using fact_daily_prices_2026_symbol_date_key_idx on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.42..230.54 rows=128 width=71) (actual time=0.026..0.082 rows=210 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=9
  ->  Index Scan using fact_daily_prices_2027_symbol_date_key_idx on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.12..8.14 rows=1 width=168) (actual time=0.012..0.012 rows=0 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=2
  ->  Index Scan using fact_daily_prices_default_symbol_date_key_idx on fact_daily_prices_default fact_daily_prices_9  (cost=0.12..8.14 rows=1 width=168) (actual time=0.009..0.009 rows=0 loops=1)
        Index Cond: ((symbol)::text = 'FPT'::text)
        Buffers: shared hit=2
Planning:
  Buffers: shared hit=12
Planning Time: 0.748 ms
Execution Time: 1.202 ms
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

**Kế hoạch thực thi TRƯỚC khi đánh Index** *( cập nhật: 2026-12-13 21:56:38 )*:

```text
Gather Merge  (cost=6973.09..7041.23 rows=584 width=33) (actual time=40.555..46.150 rows=1309 loops=1)
  Workers Planned: 2
  Workers Launched: 2
  Buffers: shared hit=4040
  ->  Sort  (cost=5973.07..5973.80 rows=292 width=33) (actual time=29.704..29.771 rows=436 loops=3)
        Sort Key: fact_daily_prices.date_key DESC
        Sort Method: quicksort  Memory: 79kB
        Buffers: shared hit=4040
        Worker 0:  Sort Method: quicksort  Memory: 56kB
        Worker 1:  Sort Method: quicksort  Memory: 41kB
        ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..5961.11 rows=292 width=33) (actual time=0.110..28.699 rows=436 loops=3)
              Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))
              Rows Removed by Filter: 79288
              Buffers: shared hit=3968
Planning Time: 0.311 ms
Execution Time: 46.343 ms
```

**Kế hoạch thực thi SAU khi đánh Index** *( cập nhật: 2026-12-13 21:57:00 )*:

```text
Gather Merge  (cost=6974.06..7046.86 rows=624 width=33) (actual time=44.842..54.799 rows=1309 loops=1)
  Workers Planned: 2
  Workers Launched: 2
  Buffers: shared hit=4040
  ->  Sort  (cost=5974.03..5974.81 rows=312 width=33) (actual time=35.157..35.228 rows=436 loops=3)
        Sort Key: fact_daily_prices.date_key DESC
        Sort Method: quicksort  Memory: 70kB
        Buffers: shared hit=4040
        Worker 0:  Sort Method: quicksort  Memory: 59kB
        Worker 1:  Sort Method: quicksort  Memory: 47kB
        ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..5961.11 rows=312 width=33) (actual time=0.091..34.311 rows=436 loops=3)
              Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))
              Rows Removed by Filter: 79288
              Buffers: shared hit=3968
Planning:
  Buffers: shared hit=8
Planning Time: 0.534 ms
Execution Time: 55.001 ms
```

<!-- BENCHMARK_STATE:{"before": {"timestamp": "2026-12-13 21:56:38", "queries": {"Q1": {"title": "Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07)", "sql": "WITH latest_ratios AS (\n    SELECT DISTINCT ON (symbol)\n        symbol, pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity\n    FROM dwh.fact_financial_ratios\n    WHERE quarter > 0\n    ORDER BY symbol, year DESC, quarter DESC\n)\nSELECT\n    p.symbol,\n    c.company_name,\n    c.exchange,\n    c.industry_name,\n    p.close_price,\n    p.volume,\n    p.vol_ratio_20d,\n    p.rsi_14,\n    r.roe,\n    r.pe_ratio,\n    r.debt_to_equity\nFROM dwh.fact_daily_prices p\nINNER JOIN dwh.dim_company c ON c.company_key = p.company_key\nLEFT JOIN latest_ratios r ON r.symbol = p.symbol\nWHERE p.date_key = 20261118\n  AND c.exchange IN ('HOSE', 'HNX')\n  AND p.rsi_14 <= 40\n  AND p.vol_ratio_20d >= 1.2\n  AND r.roe >= 15.0\n  AND r.debt_to_equity <= 2.0\nORDER BY p.vol_ratio_20d DESC;", "execution_ms": 65.618, "planning_ms": 0.848, "scan_summary": "Index Scan, Seq Scan", "plan_text": "Sort  (cost=7487.48..7487.48 rows=2 width=128) (actual time=53.517..53.521 rows=0 loops=1)\n  Sort Key: p.vol_ratio_20d DESC\n  Sort Method: quicksort  Memory: 25kB\n  Buffers: shared hit=2552\n  ->  Nested Loop  (cost=2674.71..7487.47 rows=2 width=128) (actual time=53.494..53.498 rows=0 loops=1)\n        Join Filter: ((p.symbol)::text = (r.symbol)::text)\n        Rows Removed by Join Filter: 466\n        Buffers: shared hit=2552\n        ->  Subquery Scan on r  (cost=2674.29..2824.85 rows=168 width=21) (actual time=43.522..50.641 rows=233 loops=1)\n              Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))\n              Rows Removed by Filter: 954\n              Buffers: shared hit=390\n              ->  Unique  (cost=2674.29..2802.18 rows=1511 width=71) (actual time=43.464..50.180 rows=1187 loops=1)\n                    Buffers: shared hit=390\n                    ->  Sort  (cost=2674.29..2738.23 rows=25579 width=71) (actual time=43.459..47.013 rows=25535 loops=1)\n                          Sort Key: fact_financial_ratios.symbol, fact_financial_ratios.year DESC, fact_financial_ratios.quarter DESC\n                          Sort Method: quicksort  Memory: 2714kB\n                          Buffers: shared hit=390\n                          ->  Seq Scan on fact_financial_ratios  (cost=0.00..801.56 rows=25579 width=71) (actual time=0.022..8.609 rows=25535 loops=1)\n                                Filter: (quarter > 0)\n                                Rows Removed by Filter: 7390\n                                Buffers: shared hit=390\n        ->  Materialize  (cost=0.42..4609.75 rows=21 width=111) (actual time=0.001..0.012 rows=2 loops=233)\n              Buffers: shared hit=2162\n              ->  Nested Loop  (cost=0.42..4609.65 rows=21 width=111) (actual time=0.191..2.599 rows=2 loops=1)\n                    Buffers: shared hit=2162\n                    ->  Seq Scan on dim_company c  (cost=0.00..43.96 rows=707 width=86) (actual time=0.030..0.458 rows=707 loops=1)\n                          Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))\n                          Rows Removed by Filter: 810\n                          Buffers: shared hit=25\n                    ->  Index Scan using fact_daily_prices_2026_company_key_date_key_key on fact_daily_prices_2026 p  (cost=0.42..6.45 rows=1 width=33) (actual time=0.003..0.003 rows=0 loops=707)\n                          Index Cond: ((company_key = c.company_key) AND (date_key = 20261118))\n                          Filter: ((rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))\n                          Rows Removed by Filter: 0\n                          Buffers: shared hit=2137\nPlanning:\n  Buffers: shared hit=6\nPlanning Time: 0.882 ms\nExecution Time: 53.975 ms"}, "Q2": {"title": "Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06)", "sql": "SELECT\n    date_key, open_price, high_price, low_price, close_price, volume,\n    ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d\nFROM dwh.fact_daily_prices\nWHERE symbol = 'FPT'\nORDER BY date_key DESC;", "execution_ms": 147.701, "planning_ms": 0.594, "scan_summary": "Seq Scan", "plan_text": "Gather Merge  (cost=32202.28..32298.88 rows=828 width=71) (actual time=124.662..131.210 rows=1457 loops=1)\n  Workers Planned: 2\n  Workers Launched: 2\n  Buffers: shared hit=4474 read=19304\n  ->  Sort  (cost=31202.25..31203.29 rows=414 width=71) (actual time=114.255..114.301 rows=486 loops=3)\n        Sort Key: fact_daily_prices.date_key DESC\n        Sort Method: quicksort  Memory: 102kB\n        Buffers: shared hit=4474 read=19304\n        Worker 0:  Sort Method: quicksort  Memory: 62kB\n        Worker 1:  Sort Method: quicksort  Memory: 84kB\n        ->  Parallel Append  (cost=0.00..31184.26 rows=414 width=71) (actual time=15.409..112.729 rows=486 loops=3)\n              Buffers: shared hit=4402 read=19304\n              ->  Seq Scan on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.00..0.00 rows=1 width=168) (actual time=0.031..0.032 rows=0 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n              ->  Seq Scan on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.00..0.00 rows=1 width=168) (actual time=0.006..0.007 rows=0 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n              ->  Seq Scan on fact_daily_prices_default fact_daily_prices_9  (cost=0.00..0.00 rows=1 width=168) (actual time=0.010..0.011 rows=0 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n              ->  Parallel Seq Scan on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.00..6405.80 rows=86 width=71) (actual time=12.877..59.431 rows=250 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 298655\n                    Buffers: shared read=4849\n              ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.00..5213.69 rows=68 width=71) (actual time=23.909..68.865 rows=249 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 238924\n                    Buffers: shared hit=2009 read=1959\n              ->  Parallel Seq Scan on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.00..5212.87 rows=70 width=71) (actual time=8.286..19.777 rows=83 loops=3)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 79589\n                    Buffers: shared hit=1996 read=1972\n              ->  Parallel Seq Scan on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.00..5145.84 rows=68 width=71) (actual time=12.361..30.437 rows=125 loops=2)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 117844\n                    Buffers: shared read=3917\n              ->  Parallel Seq Scan on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.00..5035.75 rows=66 width=71) (actual time=14.626..56.824 rows=249 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 230679\n                    Buffers: shared read=3833\n              ->  Parallel Seq Scan on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.00..4168.24 rows=53 width=71) (actual time=9.379..32.466 rows=210 loops=1)\n                    Filter: ((symbol)::text = 'FPT'::text)\n                    Rows Removed by Filter: 191261\n                    Buffers: shared hit=397 read=2774\nPlanning:\n  Buffers: shared hit=6\nPlanning Time: 0.594 ms\nExecution Time: 131.557 ms"}, "Q3": {"title": "Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025)", "sql": "SELECT\n    symbol, date_key, close_price, volume, vol_ratio_20d, rsi_14\nFROM dwh.fact_daily_prices\nWHERE date_key BETWEEN 20250101 AND 20251231\n  AND rsi_14 <= 30\n  AND vol_ratio_20d >= 2.0\nORDER BY date_key DESC;", "execution_ms": 42.384, "planning_ms": 0.256, "scan_summary": "Seq Scan", "plan_text": "Gather Merge  (cost=6973.09..7041.23 rows=584 width=33) (actual time=40.555..46.150 rows=1309 loops=1)\n  Workers Planned: 2\n  Workers Launched: 2\n  Buffers: shared hit=4040\n  ->  Sort  (cost=5973.07..5973.80 rows=292 width=33) (actual time=29.704..29.771 rows=436 loops=3)\n        Sort Key: fact_daily_prices.date_key DESC\n        Sort Method: quicksort  Memory: 79kB\n        Buffers: shared hit=4040\n        Worker 0:  Sort Method: quicksort  Memory: 56kB\n        Worker 1:  Sort Method: quicksort  Memory: 41kB\n        ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..5961.11 rows=292 width=33) (actual time=0.110..28.699 rows=436 loops=3)\n              Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))\n              Rows Removed by Filter: 79288\n              Buffers: shared hit=3968\nPlanning Time: 0.311 ms\nExecution Time: 46.343 ms"}}, "total_prices": 1435430, "total_ratios": 32925, "latest_date_key": 20261118}, "after": {"timestamp": "2026-12-13 21:57:00", "queries": {"Q1": {"title": "Lọc cổ phiếu đa tiêu chí (Screener & Telegram Alert — CN05, CN07)", "sql": "WITH latest_ratios AS (\n    SELECT DISTINCT ON (symbol)\n        symbol, pe_ratio, pb_ratio, roe, roa, eps, debt_to_equity\n    FROM dwh.fact_financial_ratios\n    WHERE quarter > 0\n    ORDER BY symbol, year DESC, quarter DESC\n)\nSELECT\n    p.symbol,\n    c.company_name,\n    c.exchange,\n    c.industry_name,\n    p.close_price,\n    p.volume,\n    p.vol_ratio_20d,\n    p.rsi_14,\n    r.roe,\n    r.pe_ratio,\n    r.debt_to_equity\nFROM dwh.fact_daily_prices p\nINNER JOIN dwh.dim_company c ON c.company_key = p.company_key\nLEFT JOIN latest_ratios r ON r.symbol = p.symbol\nWHERE p.date_key = 20261118\n  AND c.exchange IN ('HOSE', 'HNX')\n  AND p.rsi_14 <= 40\n  AND p.vol_ratio_20d >= 1.2\n  AND r.roe >= 15.0\n  AND r.debt_to_equity <= 2.0\nORDER BY p.vol_ratio_20d DESC;", "execution_ms": 7.944, "planning_ms": 0.684, "scan_summary": "Index Scan, Bitmap Heap Scan, Bitmap Index Scan", "plan_text": "Sort  (cost=2005.12..2005.13 rows=2 width=128) (actual time=9.237..9.243 rows=0 loops=1)\n  Sort Key: p.vol_ratio_20d DESC\n  Sort Method: quicksort  Memory: 25kB\n  Buffers: shared hit=1167\n  ->  Nested Loop  (cost=179.49..2005.11 rows=2 width=128) (actual time=9.223..9.230 rows=0 loops=1)\n        Buffers: shared hit=1167\n        ->  Hash Join  (cost=179.22..1990.00 rows=5 width=50) (actual time=9.222..9.228 rows=0 loops=1)\n              Hash Cond: ((r.symbol)::text = (p.symbol)::text)\n              Buffers: shared hit=1167\n              ->  Subquery Scan on r  (cost=0.29..1810.39 rows=168 width=21) (actual time=0.067..9.128 rows=233 loops=1)\n                    Filter: ((r.roe >= 15.0) AND (r.debt_to_equity <= 2.0))\n                    Rows Removed by Filter: 954\n                    Buffers: shared hit=1160\n                    ->  Unique  (cost=0.29..1787.73 rows=1511 width=71) (actual time=0.023..8.908 rows=1187 loops=1)\n                          Buffers: shared hit=1160\n                          ->  Index Scan using idx_fact_ratios_symbol_yq on fact_financial_ratios  (cost=0.29..1724.04 rows=25475 width=71) (actual time=0.022..6.811 rows=25535 loops=1)\n                                Index Cond: (quarter > 0)\n                                Buffers: shared hit=1160\n              ->  Hash  (cost=178.34..178.34 rows=47 width=33) (actual time=0.037..0.038 rows=4 loops=1)\n                    Buckets: 1024  Batches: 1  Memory Usage: 9kB\n                    Buffers: shared hit=7\n                    ->  Bitmap Heap Scan on fact_daily_prices_2026 p  (cost=6.68..178.34 rows=47 width=33) (actual time=0.021..0.027 rows=4 loops=1)\n                          Recheck Cond: ((date_key = 20261118) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))\n                          Heap Blocks: exact=4\n                          Buffers: shared hit=7\n                          ->  Bitmap Index Scan on fact_daily_prices_2026_date_key_rsi_14_vol_ratio_20d_idx  (cost=0.00..6.67 rows=47 width=0) (actual time=0.016..0.016 rows=4 loops=1)\n                                Index Cond: ((date_key = 20261118) AND (rsi_14 <= '40'::numeric) AND (vol_ratio_20d >= 1.2))\n                                Buffers: shared hit=3\n        ->  Index Scan using dim_company_pkey on dim_company c  (cost=0.28..3.02 rows=1 width=86) (never executed)\n              Index Cond: (company_key = p.company_key)\n              Filter: ((exchange)::text = ANY ('{HOSE,HNX}'::text[]))\nPlanning:\n  Buffers: shared hit=6\nPlanning Time: 0.892 ms\nExecution Time: 9.426 ms"}, "Q2": {"title": "Tra cứu lịch sử giá & chỉ báo kỹ thuật 5 năm của 1 mã (FPT — CN06)", "sql": "SELECT\n    date_key, open_price, high_price, low_price, close_price, volume,\n    ma_20, ma_50, rsi_14, bb_upper, bb_lower, vol_ratio_20d\nFROM dwh.fact_daily_prices\nWHERE symbol = 'FPT'\nORDER BY date_key DESC;", "execution_ms": 1.202, "planning_ms": 0.748, "scan_summary": "Index Scan", "plan_text": "Merge Append  (cost=3.04..1805.66 rows=990 width=71) (actual time=0.379..0.764 rows=1457 loops=1)\n  Sort Key: fact_daily_prices.date_key DESC\n  Buffers: shared hit=58\n  ->  Index Scan using fact_daily_prices_2020_symbol_date_key_idx on fact_daily_prices_2020 fact_daily_prices_1  (cost=0.12..8.14 rows=1 width=168) (actual time=0.023..0.023 rows=0 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=2\n  ->  Index Scan using fact_daily_prices_2021_symbol_date_key_idx on fact_daily_prices_2021 fact_daily_prices_2  (cost=0.42..369.00 rows=208 width=71) (actual time=0.172..0.213 rows=250 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=8\n  ->  Index Scan using fact_daily_prices_2022_symbol_date_key_idx on fact_daily_prices_2022 fact_daily_prices_3  (cost=0.42..296.04 rows=166 width=71) (actual time=0.050..0.089 rows=249 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=8\n  ->  Index Scan using fact_daily_prices_2023_symbol_date_key_idx on fact_daily_prices_2023 fact_daily_prices_4  (cost=0.42..285.35 rows=160 width=71) (actual time=0.031..0.071 rows=249 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=8\n  ->  Index Scan using fact_daily_prices_2024_symbol_date_key_idx on fact_daily_prices_2024 fact_daily_prices_5  (cost=0.42..290.65 rows=163 width=71) (actual time=0.029..0.071 rows=250 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=10\n  ->  Index Scan using fact_daily_prices_2025_symbol_date_key_idx on fact_daily_prices_2025 fact_daily_prices_6  (cost=0.42..288.88 rows=162 width=71) (actual time=0.021..0.083 rows=249 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=9\n  ->  Index Scan using fact_daily_prices_2026_symbol_date_key_idx on fact_daily_prices_2026 fact_daily_prices_7  (cost=0.42..230.54 rows=128 width=71) (actual time=0.026..0.082 rows=210 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=9\n  ->  Index Scan using fact_daily_prices_2027_symbol_date_key_idx on fact_daily_prices_2027 fact_daily_prices_8  (cost=0.12..8.14 rows=1 width=168) (actual time=0.012..0.012 rows=0 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=2\n  ->  Index Scan using fact_daily_prices_default_symbol_date_key_idx on fact_daily_prices_default fact_daily_prices_9  (cost=0.12..8.14 rows=1 width=168) (actual time=0.009..0.009 rows=0 loops=1)\n        Index Cond: ((symbol)::text = 'FPT'::text)\n        Buffers: shared hit=2\nPlanning:\n  Buffers: shared hit=12\nPlanning Time: 0.748 ms\nExecution Time: 1.202 ms"}, "Q3": {"title": "Truy vấn theo khoảng thời gian 1 năm (Kiểm chứng Partition Pruning năm 2025)", "sql": "SELECT\n    symbol, date_key, close_price, volume, vol_ratio_20d, rsi_14\nFROM dwh.fact_daily_prices\nWHERE date_key BETWEEN 20250101 AND 20251231\n  AND rsi_14 <= 30\n  AND vol_ratio_20d >= 2.0\nORDER BY date_key DESC;", "execution_ms": 48.862, "planning_ms": 0.563, "scan_summary": "Seq Scan", "plan_text": "Gather Merge  (cost=6974.06..7046.86 rows=624 width=33) (actual time=44.842..54.799 rows=1309 loops=1)\n  Workers Planned: 2\n  Workers Launched: 2\n  Buffers: shared hit=4040\n  ->  Sort  (cost=5974.03..5974.81 rows=312 width=33) (actual time=35.157..35.228 rows=436 loops=3)\n        Sort Key: fact_daily_prices.date_key DESC\n        Sort Method: quicksort  Memory: 70kB\n        Buffers: shared hit=4040\n        Worker 0:  Sort Method: quicksort  Memory: 59kB\n        Worker 1:  Sort Method: quicksort  Memory: 47kB\n        ->  Parallel Seq Scan on fact_daily_prices_2025 fact_daily_prices  (cost=0.00..5961.11 rows=312 width=33) (actual time=0.091..34.311 rows=436 loops=3)\n              Filter: ((date_key >= 20250101) AND (date_key <= 20251231) AND (rsi_14 <= '30'::numeric) AND (vol_ratio_20d >= 2.0))\n              Rows Removed by Filter: 79288\n              Buffers: shared hit=3968\nPlanning:\n  Buffers: shared hit=8\nPlanning Time: 0.534 ms\nExecution Time: 55.001 ms"}}, "total_prices": 1435430, "total_ratios": 32925, "latest_date_key": 20261118}}-->
