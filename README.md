# VN-Stock DWH: Hệ thống Data Pipeline & Kho dữ liệu Chứng khoán Việt Nam Tự động

**Đề tài Project 3:** Xây dựng hệ thống Data Pipeline và Kho dữ liệu (Data Warehouse) tự động phục vụ phân tích, lọc tín hiệu thị trường chứng khoán Việt Nam.  
**Sinh viên thực hiện:** Vũ Lê Nhật Minh

---

## 1. Tổng quan Kiến trúc & Công nghệ

Hệ thống tự động thu thập, kiểm định chất lượng, tính toán sẵn **12 chỉ báo Kỹ thuật & Tài chính** cho toàn bộ **>1.500 mã cổ phiếu** trên 3 sàn (`HOSE`, `HNX`, `UPCOM`), lưu trữ theo mô hình **Star Schema** có phân vùng bảng theo năm trên **PostgreSQL**, được điều phối tự động hàng ngày bởi **Apache Airflow**, cung cấp **Web Stock Screener** phản hồi trong vài mili-giây qua **Streamlit** và đẩy cảnh báo tự động qua **Telegram Bot**.

- **Ngôn ngữ & Xử lý dữ liệu:** Python 3.11+ (`Pandas`, `NumPy`, `PyArrow`, `Requests`, `Concurrent Futures`, `SQLAlchemy`, `Psycopg2`)
- **Kho dữ liệu (DWH):** PostgreSQL 15 (`Star Schema`, `Range Partitioning`, `Composite B-Tree Indexing`, `Bulk COPY + Idempotent UPSERT`)
- **Điều phối tự động (Orchestration):** Apache Airflow 2.9 (`LocalExecutor`, lịch tự động `15:30` Thứ 2 – Thứ 6 theo múi giờ `Asia/Ho_Chi_Minh`)
- **Ứng dụng & Cảnh báo:** Streamlit, Plotly, Telegram Bot API
- **Đóng gói Hạ tầng:** Docker & Docker Compose

---

## 2. Cấu trúc Thư mục Dự án

```text
vn-stock-dwh/
├── app/
│   └── dashboard.py               # Giao diện Web Streamlit (CN05, CN06, CN08)
├── dags/
│   └── vn_stock_dwh_dag.py        # Airflow DAG 5 bước tự động chạy 15h30 T2-T6
├── data/
│   ├── reference/                 # Dữ liệu tham chiếu chuẩn ngành ICB (industry_master.parquet)
│   ├── staging/                   # Dữ liệu thô Parquet phân vùng theo batch YYYYMMDD
│   └── processed/                 # Dữ liệu sạch Parquet + rejected_prices + transform_summary.json
├── docs/
│   ├── system_architecture.png    # Sơ đồ kiến trúc tổng thể hệ thống
│   ├── erd_star_schema.png        # Sơ đồ thiết kế CSDL Star Schema
│   └── benchmark_results.md       # Báo cáo EXPLAIN (ANALYZE, BUFFERS) Trước & Sau Index
├── scripts/
│   ├── explore_api.py             # Khảo sát cấu trúc nguồn dữ liệu
│   ├── test_db.py                 # Kiểm tra kết nối PostgreSQL DWH
│   ├── extract.py                 # CN01: Thu thập đa luồng OHLCV & BCTC (Retry Backoff, Incremental)
│   ├── transform.py               # CN02 & CN03: Kiểm định dữ liệu & Tính 12 chỉ số Kỹ thuật/Tài chính
│   ├── load.py                    # CN04 & CN08: Bulk COPY + Idempotent UPSERT & Ghi log vận hành
│   ├── benchmark_db.py            # Đo kiểm hiệu năng truy vấn Trước/Sau khi tối ưu B-Tree Index
│   └── notify_telegram.py         # CN07 & CN08: Bot gửi Báo cáo tín hiệu & Cảnh báo lỗi hệ thống
├── sql/
│   ├── init_schema.sql            # Khởi tạo Star Schema, Partition theo năm (2020-2027) & Bảng Log
│   └── create_indexes.sql         # Bộ B-Tree Index tối ưu hóa truy vấn lọc và biểu đồ
├── .dockerignore
├── .env.example                   # Mẫu biến môi trường cấu hình hệ thống
├── .gitignore
├── Dockerfile.airflow             # Đóng gói Apache Airflow 2.9 kèm thư viện ETL
├── Dockerfile.streamlit           # Đóng gói ứng dụng Web Streamlit Dashboard
├── docker-compose.yml             # Khởi chạy toàn bộ cụm 5 dịch vụ Docker
└── requirements.txt               # Danh sách thư viện Python cốt lõi
```

---

## 3. Mô hình Kho dữ liệu (Star Schema) & Hiệu năng Thực tế

### Các bảng trong Schema `dwh`
1. `dwh.dim_company`: Danh mục **1.517** doanh nghiệp niêm yết trên `HOSE`, `HNX`, `UPCOM` chuẩn hóa ngành ICB cấp 2.
2. `dwh.dim_date`: Chiều thời gian (**2.922** ngày giai đoạn `2020–2027`) tự động nhận diện ngày nghỉ cuối tuần và ngày lễ không giao dịch.
3. `dwh.fact_daily_prices`: Bảng sự kiện giá OHLCV & 6 chỉ báo kỹ thuật (`MA20`, `MA50`, `RSI_14`, `BB_Upper`, `BB_Lower`, `Vol_Ratio_20d`), phân vùng `PARTITION BY RANGE (date_key)` theo từng năm (**>1,45 triệu bản ghi**).
4. `dwh.fact_financial_ratios`: Bảng sự kiện 6 chỉ số tài chính trượt TTM theo quý và năm (`P/E`, `P/B`, `ROE`, `ROA`, `EPS`, `D/E` — **~33.000 bản ghi**).
5. `dwh.etl_pipeline_logs`: Bảng nhật ký giám sát trạng thái, thời gian chạy, số bản ghi nạp và số bản ghi bẩn bị loại bỏ ở mỗi đợt ETL.

### Kết quả Benchmark Tối ưu Truy vấn (trên >1,45 triệu bản ghi)

| Truy vấn | Mục đích nghiệp vụ | Trước Index | Sau Index | Mức tăng tốc |
| :---: | :--- | ---: | ---: | :---: |
| **Q1** | Lọc cổ phiếu đa tiêu chí (Screener & Bot — CN05, CN07) | `65.62 ms` | `7.94 ms` *(~`5.1 ms` với Lateral Join)* | **8.26x – 12.8x** |
| **Q2** | Tra cứu lịch sử giá & chỉ báo 5 năm của 1 mã (`FPT` — CN06) | `147.70 ms` | `1.20 ms` | **122.88x** |
| **Q3** | Quét tín hiệu trong phạm vi 1 năm (Partition Pruning năm 2025) | `42.38 ms` | `48.86 ms` *(Chỉ quét 1/9 phân vùng)* | **Cắt giảm 83% dữ liệu quét** |

---

## 4. Hướng dẫn Cài đặt & Khởi chạy Hệ thống

### Bước 1: Cấu hình biến môi trường
Sao chép file mẫu `.env.example` thành `.env` và điền `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` từ `@BotFather`:

```powershell
Copy-Item .env.example .env
```

### Bước 2: Khởi động toàn bộ hạ tầng bằng Docker Compose

```powershell
docker compose up -d --build
```

Sau khi các container ở trạng thái `Up (healthy)`, truy cập các phân hệ tại:
- **Streamlit Stock Screener & Pipeline Monitor:** http://localhost:8501
- **Apache Airflow Web UI (`admin` / `admin123`):** http://localhost:8080
- **pgAdmin 4:** http://localhost:5050
- **PostgreSQL DWH:** `localhost:5432` (Database: `vn_stock_dwh`, Schema: `dwh`)

### Bước 3: Chạy nạp dữ liệu Lịch sử 5 năm lần đầu (Initial Backfill)

Nếu khởi tạo trên máy mới chưa có dữ liệu lịch sử 5 năm, kích hoạt môi trường Python (hoặc gọi qua container) để kéo và nạp toàn bộ thị trường:

```powershell
# 1. Thu thập dữ liệu 5 năm toàn bộ 1.517 mã về tầng Staging
python scripts/extract.py --start-date 2021-01-01 --workers 5 --delay 0.15

# 2. Kiểm định chất lượng, tách dữ liệu lỗi & tính 12 chỉ báo Kỹ thuật - Tài chính
python scripts/transform.py

# 3. Nạp Bulk COPY + Idempotent UPSERT vào PostgreSQL DWH
python scripts/load.py

# 4. Gửi thử bản tin Báo cáo Tín hiệu Thị trường qua Telegram
python scripts/notify_telegram.py --mode daily
```

Từ sau lần nạp lịch sử đầu tiên, DAG **`vn_stock_dwh_daily_pipeline`** trên Apache Airflow sẽ tự động kích hoạt vào **15h30 Thứ 2 – Thứ 6**, kéo cửa sổ dữ liệu mới (`--days 90`), kiểm định, cập nhật bất biến vào DWH và đẩy báo cáo tín hiệu đầu tư về Telegram.
