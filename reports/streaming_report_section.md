# Phần báo cáo: Nhánh Streaming (Thành viên 2)

> Bản nháp để ghép vào báo cáo chung. Mọi số liệu lấy từ file kết quả trên nhánh `main`, đường dẫn ghi ngay dưới mỗi bảng.

## 1. Mục tiêu

Mô phỏng luồng dữ liệu mạng thời gian thực từ bộ dữ liệu lịch sử BigFlow-NIDS V2, rồi xử lý bằng Spark Structured Streaming. Đầu ra là bản ghi đã kiểm tra chất lượng, cùng metrics throughput/latency, để Dashboard hiển thị và Detection có thể dùng về sau.

Yêu cầu chính:
- Mỗi flow được xử lý **đúng một lần** và truy vết được về dòng dữ liệu gốc.
- Đo được throughput và latency ở nhiều tốc độ phát.
- Không sinh bản ghi trùng khi Spark bị dừng rồi chạy lại.

## 2. Kiến trúc

```
Tập replay cố định (Parquet, 200.000 flow lấy từ Silver)
        │  Producer (Python, confluent-kafka): mỗi flow = 1 message JSON, header run_id
        ▼
Kafka topic netflow-raw (3 partition, key = IP nguồn)
        │  Spark Structured Streaming: micro-batch 5 giây, parse theo schema định trước
        ▼
Kiểm tra 12 quy tắc chất lượng ──► valid/       bản ghi hợp lệ (dành cho Detection trên stream)
                                └─► quarantine/  bản ghi lỗi + lý do
        │
        ├─► metrics/      metrics chuẩn từng micro-batch
        └─► aggregates/   bảng tổng hợp cho Dashboard
```

Môi trường: Docker Compose trên GitHub Codespaces (4 lõi, 16 GB): Kafka 3.8.1 (1 broker, KRaft) và Spark 3.5.3 (`local[*]`).

## 3. Các quyết định thiết kế

| Vấn đề | Cách giải quyết |
|---|---|
| Dữ liệu là lịch sử, không phải luồng thật | Tạo **tập replay cố định**, có phiên bản và không bao giờ ghi đè. Bản chính `rv-20261215-silver-200k` lấy từ Silver của nhánh Batch: dòng 0–99.999 của 2 file `merged_part_0` và `merged_part_10`, sắp theo thời gian flow |
| Định danh từng flow | `_event_id = <phiên bản>:<số thứ tự 9 chữ số>`, gán một lần khi tạo tập replay. Kèm `_source_file` + `_source_row` để nối về đúng dòng Silver |
| Thống nhất dữ liệu với các phần khác | Hợp đồng dữ liệu `streaming-v1.1`: payload 58 trường (55 cột gốc + 3 metadata), schema JSON cho payload, đầu ra và quarantine. Thời gian sự kiện `event_time = FLOW_START_MILLISECONDS`, theo UTC như cả nhóm đã chốt |
| Chất lượng dữ liệu | 12 quy tắc: 8 quy tắc dữ liệu giống hệt Silver (thiếu thời gian, kết thúc trước khi bắt đầu, `Label` ngoài {0,1}, thiếu `Attack`, cổng/protocol ngoài miền, bytes/packets âm…) và 4 quy tắc riêng cho message (JSON hỏng, thiếu `_event_id`, phiên bản tập replay hoặc thời điểm gửi). Bản ghi vi phạm vào `quarantine/` kèm **mọi** lý do, không bị bỏ mất |
| Tách các lượt phát lại | Mỗi **run** có checkpoint riêng, đọc từ offset cuối của topic lúc tạo run, và chỉ nhận message có header `run_id` của mình |
| Không sinh bản trùng khi restart | Mỗi micro-batch ghi đè đúng thư mục `_batch_id=<n>` của nó. Nếu query dừng sau khi ghi nhưng trước khi xác nhận batch, lần chạy lại xử lý **đúng các offset cũ** và ghi đè thư mục cũ |

Chi tiết: `docs/streaming_contract_v1.md` (hợp đồng), `docs/streaming_runbook.md` (hướng dẫn replay), `docs/streaming_metrics.md` (định nghĩa metrics).

## 4. Kiểm chứng tính đúng

| Bài kiểm tra | Cách làm | Kết quả |
|---|---|---|
| Đối chiếu run tích hợp `run-20261215-025200` (200.000 flow) | So số Producer gửi, Kafka xác nhận, Spark đọc và ghi. Kiểm từng `_event_id` xuất hiện đúng 1 lần, đúng partition/offset | **12/12 đạt**: 200.000 hợp lệ, 0 quarantine, 0 thiếu, 0 lặp |
| Nối `_event_id` về Silver | Nối bằng tên file + `_source_row`, so 55 cột với dòng Silver | **10/10 đạt**: mỗi ID khớp đúng 1 dòng Silver, 55 cột giống hệt |
| Restart trên tập replay từ Silver (`run-20261215-104955`, 100.000 flow) | Chèn lỗi cố ý làm query dừng **sau khi ghi** batch 2 (9.998 bản ghi), **trước khi** batch được xác nhận. Khởi động lại 2 lần trên cùng checkpoint, trong lúc Producer vẫn phát | **16/16 đạt**: batch 2 chạy lại với đúng offset cũ, mỗi ID xuất hiện đúng 1 lần |
| Bản ghi lỗi qua phần ghi của Consumer (không qua Kafka) | 1 message hợp lệ và 12 message lỗi, mỗi message phạm một quy tắc | **Đạt**: 1 vào `valid/`, 12 vào `quarantine/` đúng lý do |

Nguồn: `reports/week4/quarantine_path_check.csv`, `reports/week4/reconciliation_run-20261215-025200.csv`, `reports/week4/silver_lineage_run-20261215-025200.csv`, `reports/week4/restart_test_run-20261215-104955.json`. Bài restart cũng đã đạt 16/16 ở Tuần 3 trên tập replay dựng từ Raw (`reports/week3/`).

## 5. Benchmark

Bốn kịch bản cùng phát **toàn bộ 200.000 flow của cùng một tập replay**. Mỗi kịch bản là một run riêng, trigger 5 giây.

| Kịch bản | Tốc độ phát đặt | Đọc tối đa mỗi batch | Producer đạt (flow/s) | Throughput tổng thể (flow/s) | Latency p50 (s) | Latency p95 (s) | Lỗi | Đối chiếu |
|---|---|---|---|---|---|---|---|---|
| `r2k` | 2.000 flow/s | 20.000 | 2.000 | 2.019 | 3,7 | 8,4 | 0 | Đạt |
| `r5k` | 5.000 flow/s | 20.000 | 4.999 | 3.980 | 9,7 | 22,9 | 0 | Đạt |
| `rmax` | tối đa | 20.000 | 10.438 | 3.969 | 17,9 | 35,0 | 0 | Đạt |
| `rmax-o100k` | tối đa | 100.000 | 8.599 | 8.448 | 6,1 | 11,5 | 0 | Đạt |

Cả 4 kịch bản đều xử lý đủ 200.000 flow, 0 lỗi Producer, 0 quarantine, và đối chiếu từng `_event_id` đều đạt.

Throughput tổng thể = số flow ÷ thời gian từ lúc batch đầu tiên **bắt đầu xử lý** tới lúc batch cuối ghi xong. Khoảng này không gồm lúc message chờ trước batch đầu, nên ở `r2k` con số (2.019) nhỉnh hơn tốc độ phát (2.000).

![Latency p50 theo micro-batch](figures/benchmark_latency_bench-20261215-104356.png)
![Throughput và latency p95 theo kịch bản](figures/benchmark_summary_bench-20261215-104356.png)

**Nhận xét**
- **Ở 2.000 flow/s, hệ thống theo kịp:** throughput xấp xỉ tốc độ phát. Sau vài batch đầu, latency p50 ổn định quanh 3,5–4 giây. Phần lớn độ trễ này là thời gian chờ tới lượt trigger 5 giây; mỗi batch chỉ mất khoảng 1,1 giây xử lý (trung vị).
- **Giới hạn nằm ở cấu hình đọc, không phải sức xử lý:** với tối đa 20.000 bản ghi mỗi batch và trigger 5 giây, Consumer nạp tối đa khoảng **4.000 flow/s**. Ở `r5k` và `rmax`, throughput dừng đúng ở mức này (3.980 và 3.969). Message dồn lại trong Kafka, nên latency tăng đều qua từng batch: p50 lên tới khoảng 16 giây ở `r5k` và 33 giây ở `rmax` vào batch cuối.
- **Tăng giới hạn đọc lên 100.000 thì hết nghẽn:** throughput tăng lên 8.448 flow/s, sát tốc độ Producer đạt được (8.599). Latency p95 giảm từ 35,0 xuống 11,5 giây. Khi đang chạy batch, Spark xử lý được khoảng 6.900–12.000 flow/s.
- **Không mất và không lặp dữ liệu ở mọi tốc độ:** khi bị quá tải, hệ thống chỉ chậm hơn chứ không đánh mất bản ghi nào.

Nguồn: `reports/week4/benchmark/benchmark_bench-20261215-104356.csv` và `.json`, notebook `09_benchmark`.

## 6. Bàn giao cho các phần khác

| Cho ai | Dữ liệu | Đường dẫn |
|---|---|---|
| Detection (chưa dùng, dự kiến sau tuần 4) | Bản ghi hợp lệ, có `_event_id` để nối về Silver | `data/streaming/runs/<run_id>/valid/` |
| Dashboard | Bảng tổng hợp theo giờ (thời gian flow) và theo phút (thời gian xử lý) | `data/streaming/runs/<run_id>/aggregates/` |
| Dashboard | Metrics chuẩn, mỗi run một dòng; cột `run_purpose` tách lượt replay thường với benchmark và thử restart | `reports/streaming_metrics.csv` |
| Cả nhóm | Hướng dẫn replay, kịch bản demo | `docs/streaming_runbook.md`, `docs/streaming_demo.md` |

Run chính để tích hợp: `run-20261215-025200`, có sẵn trên `main`.

## 7. Giới hạn và hướng phát triển

- **Chạy trên một máy:** Kafka 1 broker, Spark `local[*]`, Codespaces 4 lõi. Số liệu benchmark chỉ để so sánh tương đối giữa các cấu hình, không phản ánh hiệu năng cụm thật.
- **Mỗi kịch bản benchmark chạy một lần:** chưa đo độ dao động giữa các lần chạy.
- **Dữ liệu phát lại từ lịch sử:** latency đo từ lúc Producer gửi đến lúc Spark ghi xong, không phải từ lúc flow xảy ra. Flow chỉ có sau khi kết thúc, nên độ trễ phát hiện thực tế còn cộng thêm thời lượng của flow.
- **Bảng Dashboard được tính lại sau mỗi lượt replay:** chưa dùng window có trạng thái và watermark. Đây là hướng mở rộng sau tuần 4.
- **Cấu hình đọc cần chọn theo tải:** nên đặt giới hạn đọc mỗi batch ≥ tốc độ phát × trigger. Hoặc rút ngắn trigger nếu cần latency thấp hơn.
