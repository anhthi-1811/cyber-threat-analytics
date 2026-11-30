# Cyber Threat Analytics Platform

Prototype phân tích dữ liệu network flow (dataset **BigFlow-NIDS**) để hỗ trợ nhận diện hoạt động mạng bất thường. Dự án gồm hai nhánh:

- **Batch:** Apache Spark xử lý dữ liệu lịch sử theo Bronze → Silver → Gold (Parquet), kèm Data Quality.
- **Streaming:** phát lại (replay) flow records lịch sử qua Kafka; Spark Structured Streaming đọc, xử lý và ghi kết quả.

Kết quả từ hai nhánh được dùng cho phần Detection & Analytics, Airflow (điều phối Batch) và Dashboard (Streamlit).

> Dữ liệu là network flow **lịch sử**, không phải PCAP hay traffic trực tiếp. Nhánh Streaming chỉ **mô phỏng** near-real-time bằng cách replay.

## Cấu trúc thư mục

```
cyber-threat-analytics/
├── docker-compose.yml            # Kafka + JupyterLab/PySpark
├── docker/jupyter/               # Dockerfile + thư viện Python thêm
├── src/streaming/contract.py     # hợp đồng dữ liệu Streaming (schema, metadata, quy tắc hợp lệ)
├── contracts/                    # schema JSON + payload mẫu để bàn giao cho nhóm
├── docs/streaming_contract_v1.md # mô tả hợp đồng dữ liệu cho cả nhóm
├── notebooks/
│   └── streaming/
│       ├── 00a_event_time_check.ipynb         # tuần 1: kiểm tra FLOW_START_MILLISECONDS
│       ├── 00b_contract_acceptance_test.ipynb # tuần 1: nghiệm thu payload -> Kafka -> Spark
│       ├── 01_kafka_producer.ipynb            # Parquet -> Kafka
│       ├── 02_spark_streaming_consumer.ipynb  # Kafka -> Spark -> Parquet
│       └── 03_streaming_evaluation.ipynb      # throughput / latency
├── data/                         # KHÔNG đưa lên GitHub (đã có trong .gitignore)
│   ├── raw/bigflow/              # đặt các file .parquet của dataset vào đây
│   └── streaming/
│       ├── flows/                # đầu ra Streaming (Parquet, chia theo _ingest_date)
│       ├── quarantine/           # message lỗi không parse được
│       └── metrics/              # số liệu từng micro-batch + từng lần chạy Producer
└── reports/                      # biểu đồ (figures/) và bằng chứng kiểm thử (week1/, ...)
```

Các phần Batch, Detection, Airflow, Dashboard sẽ được thêm vào `notebooks/<tên phần>/` khi nhóm thống nhất.

## Chạy trên GitHub Codespaces (không cần cài gì trên máy)

Dùng khi máy không cài được Docker (ví dụ máy công ty không có quyền admin).

1. Trên trang repo: **Code → Codespaces → Create codespace on main**. Repo đã có cấu hình `.devcontainer/` nên codespace tự chọn máy 4 lõi / 16 GB RAM và có sẵn Docker.
2. Khi giao diện VS Code trên trình duyệt mở xong, ở Terminal phía dưới chạy:
   ```bash
   bash scripts/get_bigflow_sample.sh   # tải dataset, giữ lại part_0, part_1, part_10 (~10 phút)
   docker compose up -d --build         # dựng Kafka + Jupyter/Spark (~5-10 phút lần đầu)
   ```
3. Mở tab **PORTS**, bấm biểu tượng quả địa cầu ở dòng **8888 (JupyterLab)** để mở Jupyter.
4. **Dùng xong thì dừng codespace** (github.com/codespaces → ... → Stop codespace) để không tốn giờ miễn phí. Codespace tự dừng sau 30 phút không dùng; dữ liệu vẫn còn khi mở lại.

## Cài đặt (một lần)

1. Cài **Docker Desktop** (Windows dùng WSL 2 backend) và mở Docker Desktop lên.
2. Clone repo:
   ```bash
   git clone https://github.com/anhthi-1811/cyber-threat-analytics.git
   cd cyber-threat-analytics
   ```
3. Tải dataset BigFlow-NIDS (bản Parquet) từ Mendeley Data: <https://data.mendeley.com/datasets/nv729tbdgz/2> (CC BY 4.0).
   Bộ đầy đủ có khoảng 67 triệu flow chia thành 67 file. Để làm Streaming **chỉ cần 1–3 file Parquet**; chép chúng vào `data/raw/bigflow/`.
4. Build và khởi động:
   ```bash
   docker compose up -d --build
   ```
   Lần đầu sẽ tải image (vài GB) nên mất một lúc. Kiểm tra: `docker compose ps` thấy `cta-kafka` (healthy) và `cta-jupyter` đang chạy.
5. Mở JupyterLab: <http://localhost:8888>

## Chạy nhánh Streaming

| Bước | Notebook | Việc làm |
|---|---|---|
| 1 | `02_spark_streaming_consumer` | Chạy tới mục 5 để khởi động query (query chờ dữ liệu) |
| 2 | `01_kafka_producer` | Chạy toàn bộ: tạo topic `netflow-raw` và replay dữ liệu |
| 3 | `02_spark_streaming_consumer` | Mục 6 theo dõi micro-batch, mục 7 dừng, mục 8 kiểm tra đầu ra |
| 4 | `03_streaming_evaluation` | Tổng hợp throughput / latency, vẽ biểu đồ |

Mở hai notebook ở hai tab khác nhau trong JupyterLab để Producer và Spark chạy song song.

### Kiểm tra hợp đồng dữ liệu (tuần 1)

Chạy `00a_event_time_check` rồi `00b_contract_acceptance_test` (Run → Run All Cells). Kết quả ĐẠT/KHÔNG ĐẠT được lưu trong `reports/week1/`. Chi tiết hợp đồng: `docs/streaming_contract_v1.md`.

### Định dạng đầu ra (để các phần khác dùng)

`data/streaming/flows/` gồm Parquet chia thư mục theo `_ingest_date=YYYY-MM-DD`. Mỗi dòng gồm:
- toàn bộ cột gốc của dataset (giữ nguyên tên cột)
- `_event_id` (`<file>:<dòng>`), `_producer_ts_ms`, `_producer_ts`: thông tin từ Producer
- `_kafka_partition`, `_kafka_offset`, `_kafka_ts`: vị trí message trong Kafka
- `_processed_ts`, `_batch_id`: thời điểm và micro-batch Spark xử lý

Ghi theo kiểu at-least-once: nếu cần, loại trùng theo `_event_id`.

## Lệnh hay dùng

```bash
docker compose ps                  # xem trạng thái container
docker compose logs -f jupyter     # xem log Jupyter/Spark
docker compose down                # dừng (giữ dữ liệu Kafka, checkpoint)
docker compose down -v             # dừng và xoá luôn dữ liệu Kafka + checkpoint Spark
```

## Lỗi thường gặp

- **Notebook 01 báo không tìm thấy file .parquet:** chưa chép dataset vào `data/raw/bigflow/`.
- **Spark báo không tải được `spark-sql-kafka`:** lần đầu cần internet để tải thư viện từ Maven; kiểm tra mạng rồi chạy lại ô tạo SparkSession (Kernel → Restart trước).
- **Spark không đọc lại dữ liệu cũ:** do checkpoint đã ghi nhớ offset; xem mục 9 trong notebook 02.
- **Cổng 8888 đã bị dùng:** tắt Jupyter khác đang chạy trên máy, hoặc đổi `127.0.0.1:8888:8888` thành `127.0.0.1:8899:8888` trong `docker-compose.yml`.
