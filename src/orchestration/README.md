# Airflow (khung): pipeline Batch

DAG: [`dags/cta_batch_pipeline.py`](../../dags/cta_batch_pipeline.py). Logic nằm trong `src/orchestration/`; Airflow chỉ điều phối các lệnh CLI.

```
check_raw_inventory -> bronze -> silver_build -> check_silver_ready -> detection ---+
                                                                  \-> gold_build ---+-> record_pipeline_run
```

| Task | Trạng thái | Làm gì |
|---|---|---|
| `check_raw_inventory` | thật | Chỉ đọc footer: 67 file, 66.935.021 dòng, nhóm kiểu rate |
| `bronze`, `silver_build`, `gold_build` | **chờ job Batch** | SKIP kèm lý do (`stages.py`). Chưa có job theo C4 |
| `check_silver_ready` | thật | Silver có Parquet, đúng schema hợp đồng, `_SUCCESS` (tham số `silver_require_success`) |
| `detection` | thật | `python -m detection --if-exists verify`, `run_id = af-<ts_nodash>`, `processed_at = ts` (UTC); retry 1 lần, không ghi đè |
| `record_pipeline_run` | thật | Ghi `data/pipeline/runs/<run_id>.json`. Có task lỗi thì đánh dấu lượt chạy **failed** |

Ngoài phạm vi: Streaming/Kafka (query riêng), lịch chạy (`schedule=None`, chạy thủ công), Spark (chưa có job).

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
$A dags test cta_batch_pipeline 2026-12-01T00:00:00+00:00
$A dags test cta_batch_pipeline 2026-12-02T00:00:00+00:00 -c '{"silver_require_success": true}'   # thử lỗi
~/.venvs/cta-airflow/bin/python src/orchestration/tests/airflow_dag_check.py                          # cấu trúc DAG
```

`airflow dags test` chạy tuần tự trong một tiến trình, không cần scheduler hay webserver. Không chạy cùng Kafka trên máy 8 GB.

## Tham số DAG (đổi khi trigger)

| Tham số | Mặc định | Ghi chú |
|---|---|---|
| `raw_dir` | `data/BigFlow-NIDS-V2-Merged-Parquet` | C8 chưa chốt (README dùng `data/raw/bigflow`) |
| `silver_dir` | `data/batch/week1/dev-v1/silver` | fixture Silver mẫu |
| `silver_require_success` | `False` | `True` theo C4; fixture không có `_SUCCESS` |
| `detection_fixture_ids_from_raw` | `True` | Bỏ khi Silver có `_source_row` |
| `detection_output_root`, `pipeline_runs_dir` | `data/detection/runs`, `data/pipeline/runs` | nằm trong `data/**` (gitignored) |

Tham số đường dẫn bị giới hạn bởi regex `^[A-Za-z0-9_./-]+$` để tránh chèn lệnh shell.

## Khi có job Batch (C4)

Trong `stages.py`, đổi `status` của bước sang `"command"` và thêm `command` theo quy ước: một lệnh có `--input`, `--output`, `--run-id`, ghi `_SUCCESS`, exit 0. Sau đó thay task skip trong DAG bằng `BashOperator`. Bước Spark cần chạy nơi có Spark và Java (container Jupyter hoặc Codespaces): quyết định ở C7.
