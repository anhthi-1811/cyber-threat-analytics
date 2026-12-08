# Airflow (khung): pipeline Batch

DAG: [`dags/cta_batch_pipeline.py`](../../dags/cta_batch_pipeline.py). Logic nằm trong `src/orchestration/`; Airflow chỉ điều phối các lệnh CLI.

```
check_raw_inventory -> bronze -> silver_build -> check_silver_ready -> detection ---+
                                                                  \-> gold_build ---+-> record_pipeline_run
```

| Task | Trạng thái | Làm gì |
|---|---|---|
| `check_raw_inventory` | thật | Chỉ đọc footer: 67 file, 66.935.021 dòng, nhóm kiểu rate |
| `bronze`, `gold_build` | **chờ job Batch** | SKIP kèm lý do (`stages.py`). Chưa có job theo C4 |
| `silver_build` | thật (mẫu) | Chạy job Batch tuần 1 `python -m src.batch.week1` trong container Spark 3.5.3 (`docker exec cta-jupyter`, `local[2]`, driver 1g). Output mới mỗi lượt: `data/batch/dev-runs/af-<ts_nodash>/` (`silver/`, `quarantine/`, `manifest.json`); kiểm `_SUCCESS`. Không retry. `silver_build_mode=skip` thì bỏ qua và dùng `silver_dir` |
| `check_silver_ready` | thật | Silver (output của `silver_build`, hoặc `silver_dir` khi skip) có Parquet, đúng schema hợp đồng, `_SUCCESS` (luôn bắt buộc với Silver vừa build) |
| `detection` | thật | `python -m detection --if-exists verify`, `run_id = af-<ts_nodash>`, `processed_at = ts` (UTC); retry 1 lần, không ghi đè |
| `record_pipeline_run` | thật | Ghi `data/pipeline/runs/<run_id>.json`. Có task lỗi thì đánh dấu lượt chạy **failed** |

Ngoài phạm vi: Streaming/Kafka (query riêng), lịch chạy (`schedule=None`, chạy thủ công).

Airflow chạy trên máy (venv riêng); Spark chạy trong container `cta-jupyter` của `docker-compose.yml` (không sửa file compose chung). Repo được mount ở `/home/jovyan/work`, nên tham số đường dẫn phải là **đường dẫn tương đối** với repo.

## Chạy thử local (Mac, không Docker)

Đã kiểm chứng với Airflow 2.10.5, Python 3.9.6, SQLite. Venv và `AIRFLOW_HOME` nằm **ngoài repo**.

```bash
# Cài một lần, dùng constraints chính thức
python3 -m venv ~/.venvs/cta-airflow
~/.venvs/cta-airflow/bin/pip install "apache-airflow==2.10.5" \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.9.txt

# Từ root repository
export AIRFLOW_HOME=~/.venvs/cta-airflow-home
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
export CTA_TASK_PYTHON=/usr/bin/python3     # Python có pandas + pyarrow để chạy task
A=~/.venvs/cta-airflow/bin/airflow
$A db migrate
$A dags list-import-errors
docker compose up -d --no-deps jupyter        # chỉ container Spark, không bật Kafka
$A dags test cta_batch_pipeline 2026-12-08T02:00:00+00:00                                       # Raw -> Silver -> Detection
$A dags test cta_batch_pipeline 2026-12-08T01:00:00+00:00 -c '{"silver_build_mode": "skip"}'    # không cần Docker, dùng dev-v1
$A dags test cta_batch_pipeline 2026-12-02T00:00:00+00:00 -c '{"silver_build_mode": "skip", "silver_require_success": true}'   # thử lỗi
~/.venvs/cta-airflow/bin/python src/orchestration/tests/airflow_dag_check.py                          # cấu trúc DAG
```

`airflow dags test` chạy tuần tự trong một tiến trình, không cần scheduler hay webserver. Không chạy cùng Kafka trên máy 8 GB.

## Tham số DAG (đổi khi trigger)

| Tham số | Mặc định | Ghi chú |
|---|---|---|
| `raw_dir` | `data/BigFlow-NIDS-V2-Merged-Parquet` | C8 chưa chốt (README dùng `data/raw/bigflow`) |
| `silver_build_mode` | `docker` | `docker`: chạy job Batch trong container; `skip`: dùng `silver_dir` |
| `batch_container` | `cta-jupyter` | Container Spark 3.5.3 |
| `batch_output_root` | `data/batch/dev-runs` | Mỗi lượt ghi vào `af-<ts_nodash>/` (job từ chối ghi đè) |
| `silver_rows_per_file` | `10000` | Số dòng lấy từ `merged_part_0` và `merged_part_10` |
| `silver_dir` | `data/batch/week1/dev-v1/silver` | Chỉ dùng khi `silver_build_mode=skip` |
| `silver_require_success` | `False` | Cho `silver_dir` có sẵn; fixture dev-v1 không có `_SUCCESS` |
| `detection_fixture_ids_from_raw` | `True` | Bỏ khi Silver có `_source_row` |
| `detection_output_root`, `pipeline_runs_dir` | `data/detection/runs`, `data/pipeline/runs` | nằm trong `data/**` (gitignored) |

Tham số đường dẫn bị giới hạn bởi regex `^[A-Za-z0-9_./-]+$` để tránh chèn lệnh shell.

## Khi có job Batch chính thức (C4)

`silver_build` đang dùng entry point tuần 1 (chưa có `--run-id`, run_id nằm trong đường dẫn output). Khi Batch gửi lệnh tích hợp (`--input`, `--output`, `--run-id`, `_SUCCESS`, exit 0): thay lệnh trong `SILVER_BUILD_CMD` (DAG) và `command` trong `stages.py`. Bronze/Gold làm tương tự: đổi `status` sang `"command"`, thay task skip bằng `BashOperator` gọi `docker exec`.
