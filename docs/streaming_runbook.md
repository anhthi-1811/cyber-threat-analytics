# Hướng dẫn chạy và replay nhánh Streaming

Bàn giao cho cả nhóm: cách chạy một lượt replay, đầu ra nằm ở đâu, schema nào, chống trùng ra sao, metrics và restart. Tài liệu liên quan: [hợp đồng dữ liệu](streaming_contract_v1.md) · [bảng metrics chuẩn](streaming_metrics.md).

Code lõi dùng chung (notebook chỉ gọi lại): `src/streaming/` gồm `contract.py` (schema, quy tắc), `runs.py` (tập replay, lượt chạy, đường dẫn), `producer.py`, `consumer.py`, `reconcile.py`, `metrics.py`, `aggregates.py`.

## 0. Chuẩn bị (một lần)

```bash
# Codespaces hoặc máy có Docker
bash scripts/get_bigflow_sample.sh        # tải part_0, part_1, part_10 vào data/raw/bigflow/
docker compose up -d --build              # Kafka + JupyterLab/Spark, mở Jupyter ở cổng 8888
```

## 1. Tạo tập replay (chỉ làm khi cần phiên bản mới)

Notebook `notebooks/streaming/01_build_replay_set.ipynb` → Run All.
- Mặc định: 100.000 dòng đầu của `merged_part_0` và `merged_part_10` → 200.000 flow, sắp theo event time.
- Ghi vào `data/replay/<replay_version>/` và **không bao giờ ghi đè**. Muốn đổi thì tạo phiên bản mới.
- Tạo từ Silver (bản chính): đặt `SOURCE_KIND = "silver"`, `SOURCE_DIR = "data/batch/week2/run_id=two-files-handoff-v2/silver"` rồi chạy. Silver của Thành viên 1 đã có sẵn trên `main`.
- Kiểm tra nối `_event_id` về đúng dòng Silver: chạy `08_silver_lineage_check` sau khi đã chạy xong một run.

## 2. Chạy một lượt replay (một run)

| Bước | Notebook | Việc |
|---|---|---|
| 1 | `03_spark_streaming_consumer` | Chạy tới mục 3. Notebook **tạo run mới** (ghi `CURRENT_RUN`), query chờ dữ liệu |
| 2 | `02_kafka_producer` | Run All. Producer tự lấy run hiện tại, phát tập replay với header `run_id` |
| 3 | `03_spark_streaming_consumer` | Mục 4 theo dõi; khi không còn batch mới → mục 5 dừng query → mục 6 xem metrics của run |
| 4 | `04_run_reconciliation` | Run All. Đối chiếu phát / đọc / ghi / lỗi và từng `_event_id` → `reports/week4/` (run tuần 2–3 nằm ở `reports/week2/`, `reports/week3/`) |
| 5 | `06_dashboard_aggregates` | Run All. Tính lại bảng tổng hợp cho Dashboard của run |
| 6 | `05_streaming_evaluation` | Run All. Cập nhật `reports/streaming_metrics.csv` + biểu đồ |

Mỗi lần chạy lại bước 1 là một **run mới**: checkpoint mới, thư mục đầu ra mới, đọc từ offset cuối của topic lúc tạo run. Các run không lẫn vào nhau.

## 3. Đầu ra để các phần khác dùng

**Run chính để tích hợp (có sẵn trong Git, nhánh `main`):** `run-20261215-025200`, phát tập replay từ Silver `rv-20261215-silver-200k` (200.000 flow, 0 quarantine). Đối chiếu: `reports/week4/reconciliation_run-20261215-025200.csv`. Nối `_event_id` về Silver: `reports/week4/silver_lineage_run-20261215-025200.*`.

**Lưu ý `quarantine/` rỗng:** run này có 0 bản ghi lỗi, thư mục chỉ có `.gitkeep`. Đọc bằng Spark khi thư mục rỗng sẽ báo *Unable to infer schema*; hãy kiểm tra có thư mục `_batch_id=*` trước, hoặc đọc với schema `contracts/netflow_stream_quarantine_schema.json`.

```
data/streaming/runs/<run_id>/
├── run.json                    tập replay, offset bắt đầu, trạng thái, kết quả đối chiếu (PASS/FAIL)
├── valid/_batch_id=<n>/        ← bản ghi hợp lệ, dành cho Detection trên stream (sau tuần 4)
├── quarantine/_batch_id=<n>/   bản ghi lỗi + _error_reasons
├── metrics/batch_<n>.json      metrics chuẩn từng micro-batch (xem streaming_metrics.md)
├── metrics/attempts.jsonl      mỗi lần thực thi batch (thấy được batch chạy lại sau restart)
├── metrics_summary.json        metrics chuẩn của cả run
├── aggregates/                 ← bảng cho Dashboard (notebook 06)
│   ├── stream_flow_counts_by_event_time/    khung 1 giờ UTC theo event_time × Label × Attack
│   ├── stream_flow_counts_by_ingest_time/   khung 1 phút theo lúc Spark xử lý × Label (+ quarantine)
│   └── _manifest.json                      khung thời gian, thời điểm tính, kiểm tra tổng
└── producer/                   summary_<k>.json, deliveries_<k>.parquet
```

Đọc bằng Spark:
```python
import sys; sys.path.insert(0, "/home/jovyan/work/src")
from streaming import runs as R
run_id = R.current_run()                       # hoặc một run_id cụ thể
flows = spark.read.parquet(R.run_paths(run_id)["valid"])
```

Đọc bằng pandas: **không dùng `pd.read_parquet(".../valid")`**. pandas/pyarrow bỏ qua thư mục có tên bắt đầu bằng `_`, nên trả về **0 dòng mà không báo lỗi**. Dùng:
```python
import pyarrow.dataset as ds
flows = ds.dataset("data/streaming/runs/<run_id>/valid", format="parquet", partitioning="hive",
                   ignore_prefixes=[".", "_SUCCESS"]).to_table().to_pandas()
```
Với `quarantine/` cũng đọc như vậy. Các bảng trong `aggregates/` đọc bằng `pd.read_parquet` bình thường.

- **Schema:** `contracts/netflow_stream_output_schema.json` (hợp lệ), `contracts/netflow_stream_quarantine_schema.json` (lỗi).
- **Thời gian:** `event_time` (flow xảy ra, UTC), `_producer_ts` (lúc gửi), `_ingest_ts` (lúc Spark xử lý).
- **Khoá chống trùng:** `_event_id` trong một run. Khi gộp nhiều run thì dùng `(_run_id, _event_id)`.

## 4. Bảng cho Dashboard và nhịp cập nhật

- Tổng hợp bằng cách **đọc Parquet đầu ra sau replay** (batch), theo kế hoạch 4 tuần đầu. Window có trạng thái + watermark để sau tuần 4.
- **Nhịp cập nhật:** chạy notebook 06 **sau mỗi lượt replay**, hoặc chạy lại định kỳ khi query đang chạy. Mỗi lần tính lại toàn bộ và ghi đè, chỉ đọc batch đã ghi xong (có `_SUCCESS`).
- Đổi khung thời gian: `EVENT_WINDOW`, `INGEST_WINDOW` ở đầu notebook 06.

```python
import pandas as pd, sys
sys.path.insert(0, "src")
from streaming import runs as R, aggregates as AG
base = AG.aggregates_dir(R.current_run())
by_event = pd.read_parquet(f"{base}/stream_flow_counts_by_event_time")
by_ingest = pd.read_parquet(f"{base}/stream_flow_counts_by_ingest_time")
```

## 5. Restart

- **Chạy tiếp một run** (cùng checkpoint): notebook 03, đặt `RESUME_RUN_ID = "<run_id>"` rồi chạy từ đầu. Spark tiếp tục từ batch chưa hoàn tất.
- **Bài thử restart tự động:** notebook `07_restart_test`. Nó chèn lỗi cố ý làm query dừng ngay sau khi ghi một batch (trước khi batch hoàn tất), restart, dừng chủ động giữa chừng, restart lần nữa, rồi đối chiếu từng `_event_id`. Bằng chứng: `reports/week3/restart_test_run-20261130-082030.json` (tập replay từ Raw) và `reports/week4/restart_test_run-20261215-104955.json` (tập replay từ Silver).
- Vì sao không trùng: offset của batch được ghi vào checkpoint **trước** khi chạy, "commit" được ghi **sau** khi `foreachBatch` xong. Batch chưa commit sẽ được chạy lại với **đúng offset cũ**, và ghi *overwrite* vào **đúng thư mục `_batch_id` cũ**.

- Kiểm tra bản ghi lỗi vào `quarantine/` (đủ 12 quy tắc, không cần Kafka): `docker compose exec jupyter python scripts/check_quarantine_path.py`.

## 6. Benchmark nhiều tốc độ

Notebook `09_benchmark` → Run All (khoảng 10 phút). Notebook tự chạy 4 run nối tiếp trên cùng tập replay: 2.000 / 5.000 / tối đa flow/giây với giới hạn đọc 20.000 bản ghi mỗi batch, và tối đa với giới hạn 100.000. Mỗi run được đối chiếu như notebook 04. Kết quả ở `reports/week4/benchmark/`, biểu đồ ở `reports/figures/benchmark_*.png`. Đổi kịch bản: sửa `SCENARIOS` ở ô đầu.

Kịch bản demo: [streaming_demo.md](streaming_demo.md). Phần báo cáo Streaming: `reports/streaming_report_section.md`.

## 7. Một run đạt khi nào?

Notebook 04 (và phần đối chiếu của notebook 07) in **ĐẠT TOÀN BỘ** khi:
- Producer không gửi lỗi; số message trong khoảng offset của run = số Kafka xác nhận.
- Spark đọc của run = số Kafka xác nhận; valid + quarantine = số đọc.
- **Mỗi `_event_id` đã gửi xuất hiện đúng 1 lần** trong valid + quarantine, không có ID lạ.
- Partition/offset Spark ghi trùng partition/offset Kafka xác nhận cho Producer.
- ID gửi đi là phần đầu của tập replay, đúng thứ tự; `event_time = FLOW_START_MILLISECONDS`.

## 8. Lỗi thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| Notebook 02 báo "Consumer của run này chưa ở trạng thái đang chạy" | Chạy notebook 03 tới mục 3 trước |
| Notebook 04: "Spark đọc của run ≠ số Kafka xác nhận" | Query dừng sớm khi chưa xử lý hết. Chạy tiếp bằng `RESUME_RUN_ID = "<run_id>"` ở notebook 03, đợi xử lý xong rồi đối chiếu lại |
| Sau `git pull`, notebook vẫn chạy code cũ | Kernel → Restart Kernel rồi chạy lại (ô đầu mỗi notebook cũng tự `reload` module) |
| Notebook 04: "Producer gửi trùng ID" | Đã chạy Producer 2 lần trong cùng một run. Muốn phát lại thì tạo run mới (chạy lại notebook 03) |
| Notebook 04: "Kafka trên máy này không còn dữ liệu của run" | Run được chạy trên máy khác, hoặc đã xoá volume Kafka. Xem kết quả đã lưu trong `reports/` |
| Notebook 01 báo phiên bản đã tồn tại | Cố ý, để không ghi đè. Đặt `REPLAY_VERSION` khác |
