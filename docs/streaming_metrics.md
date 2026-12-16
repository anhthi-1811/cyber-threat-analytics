# Bảng metrics chuẩn của nhánh Streaming

Người phụ trách: Thành viên 2 · Code: `src/streaming/metrics.py` (bảng dưới được viết ra từ chính code đó) · Notebook: `05_streaming_evaluation`

## Hai mức đo

| Mức | Một dòng = | Ghi ở đâu | Ai ghi |
|---|---|---|---|
| **Batch metrics** | một micro-batch | `data/streaming/runs/<run_id>/metrics/batch_<n>.json` | Consumer, cuối mỗi batch |
| **Run summary** | một lượt chạy (run) | `data/streaming/runs/<run_id>/metrics_summary.json` → gộp mọi run vào **`reports/streaming_metrics.csv`** | notebook 03 (mục 6), 04, 05 |

Ngoài ra `metrics/attempts.jsonl` ghi **mỗi lần thực thi** batch, kể cả lần bị ngắt và batch rỗng, để thấy batch nào đã được chạy lại.

## Định nghĩa thời gian

- **Processing latency** (`processing_time_s`): thời gian Spark xử lý một batch, tính từ lúc `foreachBatch` bắt đầu tới lúc ghi xong valid + quarantine. Đây là "Spark xử lý nhanh tới đâu".
- **End-to-end latency** (`e2e_latency_*_ms`): từ lúc **Producer gửi** (`_producer_ts_ms`) tới lúc **batch ghi xong**. Gồm thời gian nằm trong Kafka, thời gian chờ tới trigger kế tiếp (tối đa `trigger_interval_s`) và processing latency. Đây là "dữ liệu tới tay người dùng chậm bao lâu".
- **Throughput:** `throughput_processing_rps` là năng lực xử lý thuần của Spark. `throughput_overall_rps` là tốc độ cả luồng trong khoảng đo, bị giới hạn bởi tốc độ phát của Producer.
- **Khoảng đo của một run:** từ `measure_start_utc` (batch có dữ liệu đầu tiên bắt đầu) tới `measure_end_utc` (batch cuối ghi xong). Nếu run có restart, khoảng đo **gồm cả thời gian dừng**, nên latency của run restart cao hơn bình thường, và điều này là đúng.
- Percentile trong batch dùng `percentile_approx` (xấp xỉ). Percentile của run lấy từ percentile các batch (xấp xỉ, đủ để so sánh tương đối giữa các cấu hình).
- Mọi thời điểm theo **UTC**.

## Batch metrics

| Chỉ số | Đơn vị | Ý nghĩa / khoảng đo |
|---|---|---|
| `run_id` | - | Lượt chạy |
| `batch_id` | - | Micro-batch của Spark (tăng dần trong một checkpoint) |
| `attempt` | lần | Lần thực thi batch này (> 1 nghĩa là batch được chạy lại sau sự cố/restart) |
| `batch_start_utc` | ISO-8601 UTC | Lúc foreachBatch bắt đầu xử lý batch |
| `batch_end_utc` | ISO-8601 UTC | Lúc ghi xong valid + quarantine của batch |
| `records_in` | bản ghi | Số message Spark đọc từ Kafka trong batch |
| `records_this_run` | bản ghi | Số message có header run_id = run này |
| `records_valid` | bản ghi | Số bản ghi hợp lệ đã ghi |
| `records_quarantine` | bản ghi | Số bản ghi lỗi đã ghi vào quarantine |
| `records_skipped` | bản ghi | Số message không thuộc run (bị bỏ qua) |
| `processing_time_s` | giây | Processing latency của batch = batch_end - batch_start (đọc, parse, kiểm tra, ghi) |
| `throughput_rps` | bản ghi/giây | Processing throughput = records_in / processing_time_s |
| `e2e_latency_avg_ms` | ms | Độ trễ đầu-cuối trung bình: lúc Producer gửi -> lúc batch ghi xong (gồm chờ trong Kafka và chờ trigger) |
| `e2e_latency_p50_ms` | ms | Trung vị độ trễ đầu-cuối trong batch (xấp xỉ, percentile_approx) |
| `e2e_latency_p95_ms` | ms | Phân vị 95 độ trễ đầu-cuối trong batch (xấp xỉ) |
| `e2e_latency_max_ms` | ms | Độ trễ đầu-cuối lớn nhất trong batch |
| `kafka_offsets` | {partition: [min, max]} | Khoảng offset Kafka mà batch đã đọc |
| `trigger_interval_s` | giây | Chu kỳ trigger của query |
| `max_offsets_per_trigger` | bản ghi | Giới hạn số message mỗi batch |

## Run summary (`reports/streaming_metrics.csv`)

| Chỉ số | Đơn vị | Ý nghĩa / khoảng đo |
|---|---|---|
| `run_id` | - | Lượt chạy |
| `replay_version` | - | Phiên bản tập replay |
| `status` | - | Trạng thái run lúc tổng hợp |
| `run_purpose` | - | Mục đích run: `replay` (lượt replay thường) / `benchmark:<kịch bản>` / `restart_test`. Dashboard nên lấy run `replay`; run chính để tích hợp: `run-20261215-025200` |
| `reconciliation` | - | Kết quả đối chiếu (PASS/FAIL) nếu đã chạy notebook 04 |
| `producer_target_rate_rps` | bản ghi/giây | Tốc độ phát đặt cho Producer (None = tối đa) |
| `producer_achieved_rate_rps` | bản ghi/giây | Tốc độ phát thực tế = sent / thời gian Producer chạy |
| `producer_sent` | bản ghi | Tổng số message Producer gửi (mọi lần chạy Producer trong run) |
| `producer_failed` | bản ghi | Số message Kafka báo gửi lỗi |
| `batches` | batch | Số micro-batch có dữ liệu |
| `batch_executions` | lần | Tổng số lần thực thi batch (gồm cả chạy lại) |
| `query_restarts` | lần | Số lần khởi động lại query trên cùng checkpoint |
| `records_this_run` | bản ghi | Tổng bản ghi thuộc run Spark đã xử lý |
| `records_valid` | bản ghi | Tổng bản ghi hợp lệ |
| `records_quarantine` | bản ghi | Tổng bản ghi lỗi |
| `records_skipped` | bản ghi | Tổng message bị bỏ qua (không thuộc run) |
| `measure_start_utc` | ISO-8601 UTC | Khoảng đo: batch đầu tiên bắt đầu |
| `measure_end_utc` | ISO-8601 UTC | Khoảng đo: batch cuối cùng ghi xong |
| `wall_time_s` | giây | measure_end - measure_start (gồm cả thời gian chờ trigger và thời gian dừng khi restart) |
| `throughput_overall_rps` | bản ghi/giây | records_this_run / wall_time_s: tốc độ cả luồng |
| `throughput_processing_rps` | bản ghi/giây | records_this_run / tổng processing_time_s: năng lực xử lý thuần của Spark |
| `processing_time_p50_s` | giây | Trung vị processing_time_s qua các batch |
| `processing_time_p95_s` | giây | Phân vị 95 processing_time_s qua các batch |
| `e2e_latency_avg_ms` | ms | Trung bình độ trễ đầu-cuối, có trọng số theo records_valid của batch |
| `e2e_latency_p50_ms` | ms | Trung vị của e2e_latency_p50_ms các batch (xấp xỉ) |
| `e2e_latency_p95_ms` | ms | Phân vị 95 của e2e_latency_p95_ms các batch (xấp xỉ) |
| `e2e_latency_max_ms` | ms | Lớn nhất của e2e_latency_max_ms các batch |
| `trigger_interval_s` | giây | Chu kỳ trigger |
| `max_offsets_per_trigger` | bản ghi | Giới hạn message mỗi batch |

## Đọc bảng metrics

```python
import pandas as pd
metrics = pd.read_csv("reports/streaming_metrics.csv")          # mỗi dòng một run
```
Hoặc trong code: `from streaming import metrics as M; M.build_metrics_table()` (tính lại từ dữ liệu run và ghi đè CSV).
