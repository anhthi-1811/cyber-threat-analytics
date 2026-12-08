# Input / Output của Detection, Airflow, Dashboard

> **Một phần đã chốt.** Đã xác nhận: UTC (01/12), C1 schema, C2, khoá nhóm Gold C3 (02/12); phía Streaming: Q4, nối `_event_id` → nguồn, schema aggregates v1 (03/12). Các mục còn lại vẫn là bản nháp.

Người phụ trách: Thành viên 3 · Trạng thái: **một phần đã chốt** · Cập nhật: 2026-12-08

Tài liệu này liệt kê dữ liệu Thành viên 3 **nhận vào** từ TV1 (Batch) và TV2 (Streaming), cùng dữ liệu TV3 **giao ra**. Hợp đồng gốc của từng thành viên vẫn là nguồn chuẩn; ở đây chỉ trỏ tới, không sao chép.

Ký hiệu: **[F]** đã có trong repo · **[P]** đề xuất · **chờ** = chưa có.

## 1. Nhận từ Thành viên 2 (Streaming) [F]
Nguồn chuẩn: `docs/streaming_contract_v1.md` (v1.1, trạng thái "đề xuất, chờ nhóm chốt"), `docs/streaming_runbook.md`, `docs/streaming_metrics.md`.

| Mục | Giá trị | Dùng cho |
|---|---|---|
| Bản ghi hợp lệ | `data/streaming/runs/<run_id>/valid/_batch_id=<n>/`, chỉ đọc batch có `_SUCCESS` | Detection trên stream (sau tuần 4) |
| Schema | `contracts/netflow_stream_output_schema.json`: 55 cột nguồn + `_event_id`, `_replay_version`, `_producer_ts_ms`, `event_time`, `event_end_time`, `_producer_ts`, `_kafka_*`, `_ingest_ts`, `_run_id`, `_batch_id` | |
| Khoá chống trùng | `_event_id` trong một run; `(_run_id, _event_id)` khi gộp run | Join alert ↔ flow |
| Truy vết về nguồn | ✅ (03/12) `_event_id` → `data/replay/<version>/flows/` (có `_source_file` = tên file, `_source_row` từ 0); payload Kafka **không** mang hai cột này. Nối với Silver thì so theo tên file (hợp đồng Streaming §4) | Đối chiếu với Silver |
| Bảng Dashboard | ✅ schema v1 chốt 03/12 (hợp đồng Streaming §5.4; đổi phải báo trước): `aggregates/stream_flow_counts_by_event_time` (1 giờ UTC × Label × Attack: flows, bytes, packets) · `aggregates/stream_flow_counts_by_ingest_time` (1 phút: flows, attack/benign, quarantine) · `aggregates/_manifest.json` | Trang Streaming, Attack Analytics |
| Metrics | `reports/streaming_metrics.csv` (mỗi dòng một run) | Trang Streaming |
| Đọc bằng code | `src/streaming/runs.py::run_paths`, `current_run`; `src/streaming/aggregates.py::aggregates_dir` | |

Run mẫu `data/streaming/runs/run-20261130-082237/` (metrics, aggregates, `run.json`, không có `valid/`) đã lên `main` (03/12). Đã thử Dashboard trên run này: trang Streaming Health và phần Streaming của Attack Analytics đọc được, 200.000 flow hợp lệ.

## 2. Nhận từ Thành viên 1 (Batch)
| # | Hợp đồng cần có | Đề xuất / câu hỏi của TV3 | Trạng thái |
|---|---|---|---|
| C1 | Silver: đường dẫn, schema, kiểu `Label`, có giữ nguyên tên 55 cột | Giữ nguyên tên cột như hợp đồng Streaming đang giả định; `Label` bigint; 2 cột rate double; ±Inf → NULL | ✅ schema (02/12, TV1): 55 cột gốc + `_source_file` = 56 cột; `Label` bigint; luật quarantine thống nhất với Streaming. **Chờ:** Silver đầy đủ hơn ở tuần 2, full ở tuần 3 |
| C2 | **ID flow ổn định trong Silver** | [P] Mang theo `_source_file` + `_source_row` (vị trí dòng vật lý trong file Raw). Replay set của TV2 và notebook Detection đã dùng cặp này, nên batch và streaming join được với nhau. `flow_id = "<_source_file>:<_source_row>"` | ✅ đồng ý (02/12, TV1): `_source_row` = vị trí dòng gốc, đếm từ 0, trong từng file Raw; TV1 kiểm chứng trên 2 file đại diện khi làm Bronze → Silver dev (tuần 2). `_source_file` của Silver là đường dẫn tương đối; Detection tự chuẩn hoá về tên file khi tạo `flow_id`. **Chờ:** Silver có `_source_row` |
| C3 | Gold: `label_summary`, `flow_counts_by_hour`, `protocol_port_summary`: schema, khoá nhóm, công thức `flow_count`, UTC, Parquet mẫu | Cần trước khi dựng khung Dashboard | ✅ khoá nhóm (02/12, TV1): `label_summary` (`Label`, `Attack`); `flow_counts_by_hour` (giờ UTC của `FLOW_START_MILLISECONDS`, `Label`); `protocol_port_summary` (`PROTOCOL`, `L4_DST_PORT`, `Label`, thêm `Label` theo đề xuất TV3); `flow_count = count(*)`. **Chờ:** tên cột giờ (Dashboard đang giả định `hour_utc`) và Parquet Gold mẫu |
| C4 | Entry point job Spark để Airflow gọi | [P] Mỗi job: một lệnh `spark-submit`, tham số `--input`, `--output`, `--run-id`. Ghi vào `.../run_id=<id>/`, thành công thì có `_SUCCESS` + exit code 0, lỗi thì exit code ≠ 0 | chờ lệnh tích hợp của TV1. ✅ (08/12) DAG đã chạy thật bước Raw → Silver bằng lệnh mẫu tuần 1 `python -m src.batch.week1` trong container Spark 3.5.3: 20.000 dòng, 0 quarantine, có `_SUCCESS` + `manifest.json`, 28 giây; output mỗi lượt ở `data/batch/dev-runs/af-<ts>/` (lệnh mẫu không có `--run-id`) |
| — | Silver mẫu dev (`merged_part_0` + `merged_part_10`) kèm manifest | Kế hoạch hẹn cuối tuần 1 / đầu tuần 2 | ✅ đã giao `data/batch/week1/dev-v1/silver/` + `manifest.json` (nhánh `batch/week1-silver-handoff`): 20.000 dòng, 2 file |

## 3. TV3 giao ra
### 3.1 Bảng alert Detection [P]
Đường dẫn đề xuất: `data/detection/alerts/detection_run_id=<id>/` (Parquet).

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `flow_id` | string | Theo C2 |
| `_source_file`, `_source_row` | string, long | Truy vết về Raw/Silver |
| `_event_id`, `_run_id` | string | Chỉ có khi chấm trên Streaming |
| `event_time`, `event_end_time` | timestamp (UTC) | Từ START/END |
| `alert_time` | timestamp (UTC) | = `event_end_time` (after-flow scoring) |
| `rule_id`, `rule_version` | string | Luật nào kích hoạt |
| `score` | double, nullable | Chỉ khi luật có điểm |
| `alert` | int (0/1) | **Dự đoán của detector, không phải nhãn thật** |
| `detection_run_id`, `config_hash` | string | Lượt chạy và cấu hình (ngưỡng) đã đóng băng |

**Không chứa `Label`/`Attack`.** Đánh giá join nhãn thật theo `flow_id` vào bảng riêng `data/detection/evaluation/detection_run_id=<id>/`, gồm confusion matrix, metric tổng và recall theo loại.

### 3.2 Danh sách đầu vào Dashboard: khoá Gold đã chốt (02/12), các trang khác còn phác thảo
| Trang | Nguồn | Cột bắt buộc |
|---|---|---|
| Tổng quan nhãn (ground truth) | Gold `label_summary` | `Label`, `Attack`, `flow_count` |
| Theo thời gian | Gold `flow_counts_by_hour` | `hour_utc`, `Label`, `flow_count` |
| Protocol / cổng đích | Gold `protocol_port_summary` | `PROTOCOL`, `L4_DST_PORT`, `Label`, `flow_count` |
| Detection alerts | 3.1 + evaluation | `alert_time`, `rule_id`, `alert`; metric từ evaluation |
| Streaming | aggregates + `streaming_metrics.csv` | xem mục 1 |

Trang ground truth và trang alert được **tách riêng và ghi nhãn rõ ràng** để không nhầm "flow được gán nhãn tấn công" với "flow bị detector cảnh báo".

### 3.3 Trả lời câu hỏi §6 Q4 trong hợp đồng Streaming: ✅ TV2 ghi nhận (03/12)
- Detection/Dashboard cần: 55 cột nguồn (Label/Attack chỉ để đánh giá và hiển thị ground truth), `_event_id`, `_run_id`, `event_time`, `event_end_time`, `_ingest_ts`.
- Mặc định đọc **một `_run_id`** (run được chọn hoặc `CURRENT_RUN`) để mỗi flow xuất hiện một lần. Chỉ gộp nhiều run khi so sánh hiệu năng, và khi đó khoá là `(_run_id, _event_id)`.
- Mọi bảng theo giờ dùng **UTC** (§6 Q5): ✅ (01/12/2026) **cả nhóm thống nhất** dùng UTC cho mọi timestamp.

## 4. Câu hỏi mở
| # | Câu hỏi | Ai | Trạng thái |
|---|---|---|---|
| C7 | Phiên bản Airflow, chạy ở đâu (container mới trong `docker-compose.yml` hay máy riêng), gọi Spark thế nào. Thêm service vào compose là sửa hạ tầng chung | Cả nhóm | TV3 đã áp dụng (08/12), chờ nhóm biết: Airflow 2.10.5 chạy trên máy (venv riêng), gọi Spark bằng `docker exec cta-jupyter` vào service `jupyter` có sẵn (`docker compose up -d --no-deps jupyter`); **không sửa** `docker-compose.yml`. Xem `DECISIONS.md` D14 |
| C8 | Quy ước đường dẫn Raw: `data/raw/bigflow/` (README) hay `data/BigFlow-NIDS-V2-Merged-Parquet/` (giải nén đầy đủ) | Cả nhóm | mở |
| Q9 | Validation theo từng giai đoạn/nguồn hay giữ thiết kế hiện tại (xem `DECISIONS.md` D8) | TV3 đề xuất, cả nhóm chốt | mở |
| Q10 | Chạy full 67 file ở đâu (máy TV3 chỉ còn ~9,5 GiB đĩa trống, 8 GB RAM) | Cả nhóm | mở |
