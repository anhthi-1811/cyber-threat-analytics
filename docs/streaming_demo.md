# Kịch bản demo nhánh Streaming

Luồng cần cho xem: **Producer → Kafka → Spark Consumer → đầu ra + metrics**, sau đó là bằng chứng đối chiếu, benchmark và restart. Thời lượng khoảng **6 phút**. Cách chạy chi tiết: [hướng dẫn replay](streaming_runbook.md).

## Chuẩn bị (làm trước buổi demo 10 phút)

1. Mở Codespace và chạy `docker compose up -d`. Kiểm tra bằng `docker compose ps`: `cta-kafka` phải ở trạng thái **healthy**.
2. Mở Jupyter (tab **Cổng** của VS Code → cổng 8888).
3. Mở sẵn 4 tab notebook trong `notebooks/streaming/`: `03_spark_streaming_consumer`, `02_kafka_producer`, `04_run_reconciliation`, `09_benchmark`.
4. Trong notebook 02, đặt `MAX_RECORDS = 30_000` để demo phát trong khoảng 15 giây. Giữ `TARGET_RATE = 2_000`.
5. Lần đầu tạo SparkSession trên một container mới, Spark phải tải thư viện Kafka (cần mạng, khoảng 1 phút). Nếu codespace này đã từng chạy notebook 03 hoặc 09 thì thư viện đã có sẵn. Nếu chưa chắc, cứ demo bình thường: trong lúc mục 2 của notebook 03 chờ tải, nói phần giới thiệu kiến trúc.

## Các bước khi demo

| # | Thời gian | Làm gì | Nói gì |
|---|---|---|---|
| 1 | 0:00 | Chiếu sơ đồ ở mục 2 của phần báo cáo (`reports/streaming_report_section.md`) | Dữ liệu là flow lịch sử của BigFlow-NIDS. Một **tập replay cố định** (200.000 flow lấy từ Silver) được phát lại vào Kafka để mô phỏng luồng thời gian thực. Mỗi flow mang một `_event_id` cố định |
| 2 | 0:40 | Notebook **03**: chạy từ đầu tới hết mục 3 | Mỗi lần chạy là một **run** mới, có checkpoint riêng và đọc từ offset cuối của topic. Các run không lẫn vào nhau. Khi ô báo **Query đang chạy: True** thì Consumer đã sẵn sàng |
| 3 | 1:30 | Notebook **02**: Run All | Producer đọc tập replay và gửi vào topic `netflow-raw` (3 partition), mỗi message có header `run_id`. Cho xem bảng cuối: số message theo partition và khoảng offset |
| 4 | 2:00 | Quay lại notebook **03**, chạy mục 4 (theo dõi) | Mỗi dòng là một micro-batch: số bản ghi vào, hợp lệ, quarantine, thời gian xử lý, latency. Bản ghi sai quy tắc sẽ vào `quarantine/` kèm lý do |
| 5 | 3:00 | Khi không còn batch mới: chạy mục 5 (dừng) và mục 6 | Đầu ra nằm ở `data/streaming/runs/<run_id>/valid/`, bản ghi đã kiểm tra, dành cho Detection trên stream về sau. Dashboard đọc metrics và bảng tổng hợp. Mục 6 cho xem metrics chuẩn của run |
| 6 | 3:30 | Notebook **04**: Run All | Đối chiếu số Producer gửi, Kafka xác nhận, Spark đọc, ghi valid và quarantine. Kiểm tra **từng `_event_id` xuất hiện đúng 1 lần** và đúng partition/offset. Kết quả mong đợi: **12/12 ĐẠT** |
| 7 | 4:30 | Mở notebook **09** (đã chạy sẵn, có kết quả) | Benchmark 4 kịch bản trên cùng tập flow. Nói 2 ý chính theo mục 5 của phần báo cáo: tốc độ nào thì theo kịp, tốc độ nào thì latency tăng, và vì sao |
| 8 | 5:15 | Mở `reports/week4/restart_test_run-20261215-104955.json` hoặc notebook **07** (đã chạy sẵn) | Chèn một lỗi cố ý làm query dừng ngay sau khi ghi một batch, trước khi batch hoàn tất (tiến trình Spark vẫn chạy). Khởi động lại trên cùng checkpoint: batch đó chạy lại với **đúng offset cũ**, ghi đè thư mục cũ, nên không sinh bản sao |
| 9 | 5:45 | (Tuỳ chọn) Notebook **08** | Mỗi `_event_id` nối về đúng một dòng Silver bằng tên file + `_source_row` |

Lệnh xem offset trong Kafka (bước 3, nếu muốn cho xem trực tiếp trong Terminal):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic netflow-raw
```

## Nếu có sự cố khi demo

| Sự cố | Cách xử lý |
|---|---|
| Kafka chưa healthy, notebook báo lỗi kết nối | `docker compose restart kafka`, chờ khoảng 20 giây rồi chạy lại ô |
| Spark tải thư viện lâu hoặc mất mạng | Bỏ phần chạy trực tiếp. Mở trên GitHub các kết quả đã lưu: `reports/week4/reconciliation_run-20261215-025200.csv` (đối chiếu), `reports/streaming_metrics.csv` (metrics), notebook `09` và `07` (có sẵn output). Notebook `03`, `04` không lưu output |
| Quên chạy notebook 03 trước 02 | Notebook 02 in **CẢNH BÁO**. Chạy notebook 03 tới mục 3, rồi chạy lại notebook 02 |
| Phát nhầm vào run cũ hoặc muốn làm lại | Chạy lại notebook 03 từ đầu để tạo run mới. Run cũ vẫn nằm riêng, không ảnh hưởng |
| Notebook 04 báo thiếu ID | Thường do dừng query (mục 5) trước khi xử lý hết. Chạy notebook 03 với `RESUME_RUN_ID = "<run_id>"` để chạy tiếp trên cùng checkpoint, rồi đối chiếu lại |

## Sau buổi demo

Run tạo trong buổi demo chỉ để trình diễn, **không commit lên Git**. Kết quả chính thức đã có sẵn trên `main`: run tích hợp `run-20261215-025200`, benchmark ở `reports/week4/benchmark/`, restart ở `reports/week4/`.
