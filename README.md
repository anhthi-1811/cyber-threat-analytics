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
├── src/batch/week1.py           # tạo lại Silver mẫu tuần 1
├── notebooks/batch/             # notebook EDA BigFlow-NIDS V2
├── docs/batch_week1_handoff.md   # hướng dẫn và kết quả bàn giao Batch tuần 1
├── contracts/                    # schema JSON + payload mẫu để bàn giao cho nhóm
├── docs/streaming_contract_v1.md # mô tả hợp đồng dữ liệu cho cả nhóm
├── notebooks/streaming/
│   ├── 00a_event_time_check.ipynb         # tuần 1: kiểm tra FLOW_START_MILLISECONDS
│   ├── 00b_contract_acceptance_test.ipynb # tuần 1: nghiệm thu payload -> Kafka -> Spark
│   ├── 01_build_replay_set.ipynb          # tuần 2: tạo tập replay cố định có _event_id
│   ├── 02_kafka_producer.ipynb            # tập replay -> Kafka (header run_id)
│   ├── 03_spark_streaming_consumer.ipynb  # Kafka -> Spark -> valid / quarantine / metrics
│   ├── 04_run_reconciliation.ipynb        # đối chiếu phát / đọc / ghi / lỗi của một run
│   ├── 05_streaming_evaluation.ipynb      # bảng metrics chuẩn + throughput / latency
│   ├── 06_dashboard_aggregates.ipynb      # tuần 3: bảng tổng hợp theo khung thời gian cho Dashboard
│   ├── 07_restart_test.ipynb              # tuần 3–4: kiểm thử restart cùng checkpoint
│   ├── 08_silver_lineage_check.ipynb      # kiểm tra nối _event_id về đúng dòng Silver
│   └── 09_benchmark.ipynb                 # tuần 4: benchmark nhiều tốc độ replay
├── src/streaming/                # code lõi dùng chung: contract, runs, producer, consumer, reconcile, metrics, aggregates
├── docs/streaming_metrics.md     # bảng metrics chuẩn: đơn vị, khoảng đo
├── docs/streaming_runbook.md     # hướng dẫn chạy + bàn giao đầu ra
├── data/
│   ├── raw/bigflow/              # dữ liệu Parquet gốc, tải riêng
│   ├── batch/week1/dev-v1/       # Silver mẫu và manifest có sẵn khi clone
│   ├── batch/week2/dev-v2/       # fixture Bronze/Silver 20.000 dòng, có _source_row
│   ├── replay/<replay_version>/  # tập replay tạo khi chạy notebook 01
│   └── streaming/runs/          # đầu ra theo lượt chạy; run chính và các run benchmark có sẵn khi clone
└── reports/                      # biểu đồ (figures/) và bằng chứng kiểm thử (week1/, ...)
```

## Dữ liệu bàn giao

- **Batch tuần 1.** Silver mẫu có 20.000 flow và 56 cột, kèm manifest. Xem đường dẫn, schema và lệnh tạo lại mẫu trong [handoff Batch tuần 1](docs/batch_week1_handoff.md).
- **Batch tuần 2.** Fixture dev có 20.000 flow từ hai file schema đại diện. Full-run Bronze/Silver/Quarantine (2.000.000 dòng) và manifest cũng được commit tại `data/batch/week2/run_id=two-files-handoff-v2/`; riêng các Parquet full-run chiếm khoảng 193,4 MiB. Kết quả đo và giới hạn tài nguyên nằm trong [handoff Batch tuần 2](docs/batch_week2_handoff.md).
- **Gold tuần 3.** `src/batch/gold.py` tạo `label_summary`, `flow_counts_by_hour` (UTC) và `protocol_port_summary` từ Silver; mỗi run có manifest, `_SUCCESS` và được đối chiếu tổng `flow_count`. Artifact Gold full 67 file được lưu tại `data/gold/run_id=gold-full-20261218/`. Airflow gọi job sau khi Silver sẵn sàng; Dashboard mặc định chọn run Gold hoàn chỉnh mới nhất. Cách chạy và schema: [handoff Batch tuần 3](docs/batch_week3_handoff.md). Số đo Batch hiện có: [báo cáo Batch](reports/batch_report.md).
- **Streaming.** Run chính `run-20261215-025200`: replay 200.000 flow từ Silver, có `valid/`, `quarantine/`, metrics và aggregates, đối chiếu 12/12 đạt. [Thư mục run chính](data/streaming/runs/run-20261215-025200/). Các run benchmark và thử restart chỉ có metrics; phân biệt bằng cột `run_purpose` trong `reports/streaming_metrics.csv`. Kịch bản demo: [docs/streaming_demo.md](docs/streaming_demo.md).
- **Dữ liệu Raw và các run mới.** Tải BigFlow-NIDS V2 vào `data/raw/bigflow/` theo hướng dẫn cài đặt bên dưới. Giữ dữ liệu Raw, tập replay và đầu ra các lần chạy mới trên máy. Để tạo lại Silver mẫu bằng script Batch tuần 1, cần đủ 67 tệp Parquet Raw.

## Chạy trên GitHub Codespaces (không cần cài gì trên máy)

Dùng khi máy không cài được Docker (ví dụ máy công ty không có quyền admin).

1. Trên trang repo: **Code → Codespaces → Create codespace on main**. Repo đã có cấu hình `.devcontainer/` nên codespace tự chọn máy 4 lõi / 16 GB RAM và có sẵn Docker.
2. Khi giao diện VS Code trên trình duyệt mở xong, ở Terminal phía dưới chạy:
   ```bash
   bash scripts/get_bigflow_sample.sh   # tải dataset, giữ lại part_0, part_1, part_10 (~10 phút)
   docker compose up -d --build         # dựng Kafka + Jupyter/Spark (~5-10 phút lần đầu)
   ```
   Để chạy **Batch đủ 67 file**, dùng `bash scripts/get_bigflow_sample.sh --all` thay cho lệnh tải mẫu. Sau đó khởi động riêng Spark bằng `docker compose up -d --no-deps jupyter` để không bật Kafka; chạy preflight và full command trong [handoff Batch tuần 3](docs/batch_week3_handoff.md).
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

Xem **[docs/streaming_runbook.md](docs/streaming_runbook.md)**. Tóm tắt:

1. `01_build_replay_set`: tạo tập replay (một lần)
2. `03_spark_streaming_consumer`: chạy tới mục 3 (tạo run, query chờ dữ liệu)
3. `02_kafka_producer`: phát tập replay
4. `03_...` mục 4 theo dõi → mục 5 dừng
5. `04_run_reconciliation`: đối chiếu, phải ra **ĐẠT TOÀN BỘ**
6. `06_dashboard_aggregates`: bảng cho Dashboard · `05_streaming_evaluation`: bảng metrics chuẩn

Kiểm thử restart: `07_restart_test`. Kiểm tra nối `_event_id` về Silver: `08_silver_lineage_check`. Benchmark: `09_benchmark`. Kịch bản demo: `docs/streaming_demo.md`.

Kiểm tra hợp đồng dữ liệu (tuần 1): `00a_event_time_check`, `00b_contract_acceptance_test`. Chi tiết hợp đồng: `docs/streaming_contract_v1.md`.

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
- **Cổng 8888 đã bị dùng:** tắt Jupyter khác đang chạy trên máy, hoặc đổi `127.0.0.1:8888:8888` thành `127.0.0.1:8899:8888` trong `docker-compose.yml`.
