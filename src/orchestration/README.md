# Airflow (khung): pipeline Batch

DAG: [`dags/cta_batch_pipeline.py`](../../dags/cta_batch_pipeline.py). Logic nằm trong `src/orchestration/`; Airflow chỉ điều phối các lệnh CLI.

```
check_raw_inventory -> bronze_silver_build -> check_silver_ready -> detection ---+
                                                         \-> gold_build ---+-> record_pipeline_run
```

| Task | Trạng thái | Làm gì |
|---|---|---|
| `check_raw_inventory` | thật | Chỉ đọc footer: 67 file, 66.935.021 dòng, nhóm kiểu rate |
| `bronze_silver_build` | thật (dev 2 file) | Job Batch tuần 2 `src/batch/week2.py` (`docs/batch_week2_handoff.md`): Raw → Bronze (theo nhóm schema) → Silver + quarantine trong **một** lệnh. Chạy trong container Spark 3.5.3 (`docker exec cta-jupyter`, `python -m src.batch.week2`, `local[2]`, driver 1g, cùng cấu hình `spark-submit` trong handoff). Mỗi lượt: `--run-id af-<ts_nodash>`, output `data/batch/dev-runs/run_id=af-<ts_nodash>/` (`bronze/`, `silver/`, `quarantine/`, `manifest.json`); kiểm `_SUCCESS` của run, Silver, quarantine và thư mục Bronze. Không retry. `silver_build_mode=skip` thì bỏ qua và dùng `silver_dir` |
| `bronze_silver_build` | thật (DAG dùng dev 2 file) | Job `src/batch/week2.py`: Raw → Bronze → Silver + quarantine. DAG dùng `--scope dev` trong container Spark 3.5.3 (`local[2]`, driver 1g); output riêng theo run ID, kiểm `_SUCCESS`, không retry. `silver_build_mode=skip` dùng `silver_dir`. Job có `--scope full` chạy tuần tự 67 file; full đã hoàn tất riêng ngày 18/12/2026, không chạy qua DAG. |
| `gold_build` | thật | Job `src/batch/gold.py` đọc Silver, ghi ba bảng vào `data/gold/run_id=af-<ts_nodash>/`, kiểm tra từng tổng `flow_count` bằng số dòng Silver, Parquet readback, manifest và `_SUCCESS`. Chạy trong container Spark 3.5.3; không retry |
| `check_silver_ready` | thật | Silver (output của `bronze_silver_build`, hoặc `silver_dir` khi skip) có Parquet, đúng schema hợp đồng, `_SUCCESS` (luôn bắt buộc với Silver vừa build) |
| `detection` | thật | `python -m detection --if-exists verify`, `run_id = af-<ts_nodash>`, `processed_at = ts` (UTC); retry 1 lần, không ghi đè |
| `record_pipeline_run` | thật | Ghi `data/pipeline/runs/<run_id>.json`, kèm số dòng Bronze/Silver/quarantine theo file lấy từ `manifest.json` của job. Có task lỗi thì đánh dấu lượt chạy **failed** |

Batch full 67 file đã chạy riêng bằng `src/batch/week2.py --scope full`; cần ít nhất 20 GiB trống tại filesystem Spark. Trên Codespaces, workspace không đủ ngưỡng nên dùng scratch `/tmp` riêng. Kết quả xem [handoff Batch tuần 3](../../docs/batch_week3_handoff.md). DAG mặc định chạy dev, không chạy full.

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
$A dags test cta_batch_pipeline 2026-12-09T13:00:00+00:00                                       # Raw -> Bronze -> Silver -> Detection
$A dags test cta_batch_pipeline 2026-12-09T14:00:00+00:00 -c '{"silver_rows_per_file": 0}'      # đủ 2 file (2.000.000 dòng)
$A dags test cta_batch_pipeline 2026-12-09T15:00:00+00:00 -c '{"silver_build_mode": "skip"}'    # không cần Docker, dùng dev-v2
~/.venvs/cta-airflow/bin/python src/orchestration/tests/airflow_dag_check.py                          # cấu trúc DAG
```

`airflow dags test` chạy tuần tự trong một tiến trình, không cần scheduler hay webserver. Không chạy cùng Kafka trên máy 8 GB.

## Tham số DAG (đổi khi trigger)

| Tham số | Mặc định | Ghi chú |
|---|---|---|
| `raw_dir` | `data/BigFlow-NIDS-V2-Merged-Parquet` | Job tìm `merged_part_0/10` bằng `rglob` bên dưới, nên mỗi máy để Raw ở đâu cũng được (C8) |
| `silver_build_mode` | `docker` | `docker`: chạy job Batch trong container; `skip`: dùng `silver_dir` |
| `batch_container` | `cta-jupyter` | Container Spark 3.5.3 |
| `batch_output_root` | `data/batch/dev-runs` | Mỗi lượt ghi vào `run_id=af-<ts_nodash>/` (job từ chối ghi đè) |
| `silver_rows_per_file` | `10000` | Số dòng lấy từ `merged_part_0` và `merged_part_10`; `0` = toàn bộ (1.000.000 dòng/file) |
| `silver_dir` | `data/batch/week2/dev-v2/silver` | Chỉ dùng khi `silver_build_mode=skip` |
| `silver_require_success` | `True` | Cho `silver_dir` có sẵn; `dev-v2` có `_SUCCESS` (`dev-v1` tuần 1 thì không) |
| `detection_fixture_ids_from_raw` | `False` | Chỉ bật cho Silver chưa có `_source_row` (`dev-v1`) |
| `detection_output_root`, `pipeline_runs_dir` | `data/detection/runs`, `data/pipeline/runs` | nằm trong `data/**` (gitignored) |

Tham số đường dẫn bị giới hạn bởi regex `^[A-Za-z0-9_./-]+$` để tránh chèn lệnh shell.

## Khi Batch giao job mới

- **Full 67 file:** đã chạy riêng bằng `src/batch/week2.py --scope full`, xử lý tuần tự từng file. Cần ít nhất 20 GiB trống tại filesystem Spark; ở Codespaces, workspace không đủ ngưỡng nên dùng scratch `/tmp` riêng. Kết quả và số liệu xem [handoff Batch tuần 3](../../docs/batch_week3_handoff.md). DAG vẫn mặc định chạy dev, không chạy full.
- **Gold:** đã triển khai. Xem [handoff Batch tuần 3](../../docs/batch_week3_handoff.md) để biết schema, command và cấu trúc đầu ra.
