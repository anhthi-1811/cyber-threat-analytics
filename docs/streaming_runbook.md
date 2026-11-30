# Hướng dẫn chạy nhánh Streaming (Tuần 2)

Bàn giao cho cả nhóm: cách chạy một lượt replay, đầu ra nằm ở đâu, schema nào, chống trùng ra sao. Hợp đồng dữ liệu chi tiết: [`streaming_contract_v1.md`](streaming_contract_v1.md).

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
- Khi có Silver mẫu của Thành viên 1: đặt `SOURCE_KIND = "silver"`, `SOURCE_DIR = <thư mục Silver>` rồi chạy lại.

## 2. Chạy một lượt replay (một run)

| Bước | Notebook | Việc |
|---|---|---|
| 1 | `03_spark_streaming_consumer` | Run All tới mục 5. Notebook **tạo run mới** (ghi `CURRENT_RUN`), query chờ dữ liệu |
| 2 | `02_kafka_producer` | Run All. Producer tự lấy run hiện tại, phát tập replay với header `run_id` |
| 3 | `03_spark_streaming_consumer` | Mục 6 theo dõi; khi không còn batch mới → mục 7 dừng query |
| 4 | `04_run_reconciliation` | Run All. Đối chiếu phát / đọc / ghi / lỗi và từng `_event_id` → `reports/week2/` |
| 5 | `05_streaming_evaluation` | (tuỳ chọn) biểu đồ throughput / latency của các run |

Mỗi lần chạy lại bước 1 là một **run mới**: checkpoint mới, thư mục đầu ra mới, đọc từ offset cuối của topic lúc tạo run. Các run không lẫn vào nhau.

## 3. Đầu ra để các phần khác dùng

```
data/streaming/runs/<run_id>/
├── run.json                    tập replay, offset bắt đầu, trạng thái, kết quả đối chiếu (PASS/FAIL)
├── valid/_batch_id=<n>/        ← Detection / Dashboard đọc thư mục valid/
├── quarantine/_batch_id=<n>/   bản ghi lỗi + _error_reasons
├── metrics/batch_<n>.json      số liệu từng micro-batch (throughput, latency, offset)
└── producer/                   summary_<k>.json, deliveries_<k>.parquet
```

Đọc bằng Spark:
```python
import sys; sys.path.insert(0, "/home/jovyan/work/src")
from streaming import runs as R
run_id = R.current_run()                       # hoặc một run_id cụ thể
flows = spark.read.parquet(R.run_paths(run_id)["valid"])
```

- **Schema:** `contracts/netflow_stream_output_schema.json` (hợp lệ), `contracts/netflow_stream_quarantine_schema.json` (lỗi).
- **Thời gian:** `event_time` (flow xảy ra, UTC), `_producer_ts` (lúc gửi), `_ingest_ts` (lúc Spark xử lý).
- **Khoá chống trùng:** `_event_id` trong một run. Khi gộp nhiều run thì dùng `(_run_id, _event_id)`.

## 4. Một run đạt khi nào?

Notebook 04 in **ĐẠT TOÀN BỘ** khi:
- Producer không gửi lỗi; số message trong khoảng offset của run = số Kafka xác nhận.
- Spark đọc của run = số Kafka xác nhận; valid + quarantine = số đọc.
- **Mỗi `_event_id` đã gửi xuất hiện đúng 1 lần** trong valid + quarantine, không có ID lạ.
- Partition/offset Spark ghi trùng partition/offset Kafka xác nhận cho Producer.
- ID gửi đi là phần đầu của tập replay, đúng thứ tự; `event_time = FLOW_START_MILLISECONDS`.

## 5. Lỗi thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| Notebook 02 báo "Consumer của run này chưa ở trạng thái đang chạy" | Chạy notebook 03 tới mục 5 trước |
| Notebook 04: "Spark đọc của run ≠ số Kafka xác nhận" | Query dừng sớm khi chưa xử lý hết. Chạy tiếp bằng `RESUME_RUN_ID = "<run_id>"` ở notebook 03, đợi xử lý xong rồi đối chiếu lại |
| Notebook 04: "Producer gửi trùng ID" | Đã chạy Producer 2 lần trong cùng một run. Muốn phát lại thì tạo run mới (chạy lại notebook 03) |
| Notebook 01 báo phiên bản đã tồn tại | Cố ý, để không ghi đè. Đặt `REPLAY_VERSION` khác |
