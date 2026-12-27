import logging
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator

logger = logging.getLogger(__name__)

PROJECT_DIR = "/opt/airflow"
LOCAL_TZ = pendulum.timezone("Asia/Ho_Chi_Minh")
FIXED_VN_HOLIDAYS = {"01-01", "04-30", "05-01", "09-02"}


def run_project_script(args_list: list[str]) -> str:
    cmd = [sys.executable] + args_list
    logger.info("Executing command: %s", " ".join(cmd))
    proc = subprocess.run(
        cmd,
        cwd=PROJECT_DIR,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if proc.stdout:
        logger.info("STDOUT:\n%s", proc.stdout)
    if proc.stderr:
        logger.warning("STDERR:\n%s", proc.stderr)
    if proc.returncode != 0:
        err_tail = (proc.stderr or proc.stdout or f"Exit code {proc.returncode}")[-800:]
        raise RuntimeError(f"Command failed ({' '.join(args_list)}): {err_tail}")
    return proc.stdout


def notify_task_failure(context: dict) -> None:
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    task_id = ti.task_id if ti else "UNKNOWN_TASK"
    exc = str(context.get("exception") or "Task failed in Airflow")
    now_vn = pendulum.now(LOCAL_TZ)
    conf = (dag_run.conf or {}) if dag_run else {}
    batch_date = str(conf.get("batch_date") or now_vn.format("YYYYMMDD"))

    try:
        subprocess.run(
            [
                sys.executable,
                "scripts/notify_telegram.py",
                "--mode",
                "error",
                "--step-name",
                task_id,
                "--batch-date",
                batch_date,
                "--error-msg",
                exc[:700],
            ],
            cwd=PROJECT_DIR,
            timeout=20,
            check=False,
        )
    except Exception as alert_exc:
        logger.error("Failed to send Telegram failure alert: %s", alert_exc)


def resolve_run_params(context: dict) -> dict:
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    now_vn = pendulum.now(LOCAL_TZ)

    end_date = str(conf.get("end_date") or now_vn.format("YYYY-MM-DD"))
    batch_date = str(conf.get("batch_date") or end_date.replace("-", ""))
    days = int(conf.get("days", 90))
    limit = int(conf.get("limit", 0))
    workers = int(conf.get("workers", 5))
    delay = float(conf.get("delay", 0.15))
    # BCTC công bố theo quý nên mặc định cập nhật BCTC vào Thứ Hai đầu tuần (hoặc khi truyền skip_fin=False)
    default_skip_fin = now_vn.day_of_week != 1 and limit == 0
    raw_sf = conf.get("skip_fin", default_skip_fin)
    skip_fin = raw_sf.lower() in ("true", "1", "yes") if isinstance(raw_sf, str) else bool(raw_sf)

    return {
        "batch_date": batch_date,
        "end_date": end_date,
        "days": days,
        "limit": limit,
        "workers": workers,
        "delay": delay,
        "skip_fin": skip_fin,
    }


def task_check_market_open(**context) -> bool:
    dag_run = context.get("dag_run")
    run_type = getattr(dag_run, "run_type", "scheduled")
    now_vn = pendulum.now(LOCAL_TZ)
    md = now_vn.format("MM-DD")
    is_weekend = now_vn.day_of_week in (6, 0)  # 6: Saturday, 0: Sunday in pendulum

    if run_type == "manual":
        logger.info(
            "[Manual Trigger] Chạy kiểm thử thủ công vào %s -> Cho phép mở luồng ETL.",
            now_vn.to_datetime_string(),
        )
        return True

    if is_weekend or md in FIXED_VN_HOLIDAYS:
        logger.info(
            "Hôm nay (%s) là ngày nghỉ giao dịch -> Tạm dừng pipeline.",
            now_vn.to_date_string(),
        )
        return False

    logger.info("Thị trường mở cửa phiên %s -> Bắt đầu luồng ETL.", now_vn.to_date_string())
    return True


def task_extract_api(**context) -> None:
    p = resolve_run_params(context)
    args = [
        "scripts/extract.py",
        "--batch-date",
        p["batch_date"],
        "--end-date",
        p["end_date"],
        "--days",
        str(p["days"]),
        "--workers",
        str(p["workers"]),
        "--delay",
        str(p["delay"]),
    ]
    if p["limit"] > 0:
        args.extend(["--limit", str(p["limit"])])
    if p["skip_fin"]:
        args.append("--skip-fin")

    run_project_script(args)


def task_validate_and_transform(**context) -> None:
    p = resolve_run_params(context)
    run_project_script(["scripts/transform.py", "--batch-date", p["batch_date"]])


def task_upsert_to_dwh(**context) -> None:
    p = resolve_run_params(context)
    run_project_script(["scripts/load.py", "--batch-date", p["batch_date"]])


def task_send_daily_alert(**context) -> None:
    p = resolve_run_params(context)
    run_project_script(["scripts/notify_telegram.py", "--mode", "daily", "--batch-date", p["batch_date"]])


default_args = {
    "owner": "nhatminh",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_task_failure,
}

with DAG(
    dag_id="vn_stock_dwh_daily_pipeline",
    description="Automated ETL Pipeline & Telegram Signal Alert for Vietnam Stock DWH",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 10, 1, tz=LOCAL_TZ),
    schedule="30 15 * * 1-5",
    catchup=False,
    max_active_runs=1,
    params={
        "limit": Param(
            0,
            type="integer",
            minimum=0,
            description="0 = Chạy toàn bộ 1.517 mã; nhập 20-50 để chạy demo nhanh khi bảo vệ",
        ),
        "days": Param(
            90,
            type="integer",
            minimum=30,
            description="Số ngày lịch sử giá kéo về (tối thiểu 90 ngày để đủ tính MA50)",
        ),
        "skip_fin": Param(
            True,
            type="boolean",
            description="Bật = Bỏ qua tải lại BCTC quý ở phiên chạy nhanh hàng ngày",
        ),
    },
    tags=["vn-stock", "dwh", "etl", "telegram"],
) as dag:
    check_market = ShortCircuitOperator(
        task_id="Check_Market_Open",
        python_callable=task_check_market_open,
    )

    extract_api = PythonOperator(
        task_id="Extract_API",
        python_callable=task_extract_api,
    )

    validate_transform = PythonOperator(
        task_id="Validate_And_Transform",
        python_callable=task_validate_and_transform,
    )

    upsert_dwh = PythonOperator(
        task_id="Upsert_To_DWH",
        python_callable=task_upsert_to_dwh,
    )

    send_alert = PythonOperator(
        task_id="Send_Daily_Alert",
        python_callable=task_send_daily_alert,
    )

    check_market >> extract_api >> validate_transform >> upsert_dwh >> send_alert