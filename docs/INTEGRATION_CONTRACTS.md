# Input / Output của Detection, Airflow, Dashboard

> **Một phần đã chốt.** Đã xác nhận: UTC (01/12), C1 schema, C2, khoá nhóm Gold C3 (02/12); phía Streaming: Q4, nối `_event_id` → nguồn, schema aggregates v1 (03/12); C4 (09/12); bảng alert Detection §3.1, đường dẫn Raw C8 (10/12). Các mục còn lại vẫn là bản nháp.

Người phụ trách: Thành viên 3 · Trạng thái: **một phần đã chốt** · Cập nhật: 2026-12-27

Tài liệu này liệt kê dữ liệu Thành viên 3 **nhận vào** từ TV1 (Batch) và TV2 (Streaming), cùng dữ liệu TV3 **giao ra**. Hợp đồng gốc của từng thành viên vẫn là nguồn chuẩn; ở đây chỉ trỏ tới, không sao chép.

Ký hiệu: **[F]** đã có trong repo · **[P]** đề xuất · **chờ** = chưa có.

## 1. Nhận từ Thành viên 2 (Streaming) [F]
Nguồn chuẩn: `docs/streaming_contract_v1.md` (v1.1, trạng thái **đã thống nhất với TV1 và TV3**), `docs/streaming_runbook.md`, `docs/streaming_metrics.md`.

| Mục | Giá trị | Dùng cho |
|---|---|---|
| Bản ghi hợp lệ | `data/streaming/runs/<run_id>/valid/_batch_id=<n>/`, chỉ đọc batch có `_SUCCESS` | Detection trên stream (sau tuần 4) |
| Schema | `contracts/netflow_stream_output_schema.json`: 55 cột nguồn + `_event_id`, `_replay_version`, `_producer_ts_ms`, `event_time`, `event_end_time`, `_producer_ts`, `_kafka_*`, `_ingest_ts`, `_run_id`, `_batch_id` | |
| Khoá chống trùng | `_event_id` trong một run; `(_run_id, _event_id)` khi gộp run | Join alert ↔ flow |
| Truy vết về nguồn | ✅ (03/12) `_event_id` → `data/replay/<version>/flows/` (có `_source_file` = tên file, `_source_row` từ 0); payload Kafka **không** mang hai cột này. Nối với Silver thì so theo tên file (hợp đồng Streaming §4). ✅ **Đã kiểm thật (15/12, TV2):** tập replay `rv-20261215-silver-200k` dựng từ Silver `two-files-handoff-v2`; run `run-20261215-025200`: 200.000/200.000 `_event_id` nối đúng 1 dòng Silver bằng tên file + `_source_row`, 55 cột giống hệt, 10/10 phép kiểm tra ĐẠT (`reports/week4/silver_lineage_run-20261215-025200.*`). Dashboard hiển thị kết quả này ở trang Streaming Health | Đối chiếu với Silver |
| Bảng Dashboard | ✅ schema v1 chốt 03/12 (hợp đồng Streaming §5.4; đổi phải báo trước): `aggregates/stream_flow_counts_by_event_time` (1 giờ UTC × Label × Attack: flows, bytes, packets) · `aggregates/stream_flow_counts_by_ingest_time` (1 phút: flows, attack/benign, quarantine) · `aggregates/_manifest.json` | Trang Streaming, Attack Analytics |
| Metrics | `reports/streaming_metrics.csv` (mỗi dòng một run) | Trang Streaming |
| Đọc bằng code | `src/streaming/runs.py::run_paths`, `current_run`; `src/streaming/aggregates.py::aggregates_dir` | |

Run chính từ 15/12 (Dashboard mở mặc định từ 27/12: run `run_purpose = replay` mới nhất, theo `docs/streaming_metrics.md`): `data/streaming/runs/run-20261215-025200/` (replay từ Silver, có `valid/`, `quarantine/`, metrics, aggregates; reconciliation 12/12 PASS) trên `main`. Đã chạy Dashboard trên run này (15/12): đọc được metrics, reconciliation, flow counts, batch metrics, aggregates (200.000 flow, UTC); không cần sửa code hay schema. Run mẫu cũ `data/streaming/runs/run-20261130-082237/` (metrics, aggregates, `run.json`, không có `valid/`) đã lên `main` (03/12). Đã thử Dashboard trên run này: trang Streaming Health và phần Streaming của Attack Analytics đọc được, 200.000 flow hợp lệ.

## 2. Nhận từ Thành viên 1 (Batch)
| # | Hợp đồng cần có | Đề xuất / câu hỏi của TV3 | Trạng thái |
|---|---|---|---|
| C1 | Silver: đường dẫn, schema, kiểu `Label`, có giữ nguyên tên 55 cột | Giữ nguyên tên cột như hợp đồng Streaming đang giả định; `Label` bigint; 2 cột rate double; ±Inf → NULL | ✅ schema (02/12, TV1): 55 cột gốc + `_source_file` = 56 cột; `Label` bigint; luật quarantine thống nhất với Streaming. ✅ Silver full (18/12, TV1): 67 file, 66.935.021 dòng; Bronze = Silver = 66.935.021, quarantine = 0. Chi tiết trong [handoff tuần 3](batch_week3_handoff.md) |
| C2 | **ID flow ổn định trong Silver** | [P] Mang theo `_source_file` + `_source_row` (vị trí dòng vật lý trong file Raw). Replay set của TV2 và notebook Detection đã dùng cặp này, nên batch và streaming join được với nhau. `flow_id = "<_source_file>:<_source_row>"` | ✅ đồng ý (02/12, TV1): `_source_row` = vị trí dòng gốc, đếm từ 0, trong từng file Raw; TV1 kiểm chứng trên 2 file đại diện khi làm Bronze → Silver dev (tuần 2). `_source_file` của Silver là đường dẫn tương đối; Detection tự chuẩn hoá về tên file khi tạo `flow_id`. ✅ (09/12, TV3 kiểm chứng trên Silver tuần 2 `run_id=two-files-handoff-v2`): `_source_row` int64, mỗi file 1.000.000 giá trị liên tục 0..999.999; adapter tạo `flow_id` kiểu `source_row`; trên 20.000 dòng fixture `dev-v2`, `flow_id`, `event_time` và prediction trùng khớp hoàn toàn với run tuần 1 (ID tạm đã đối chiếu Raw) |
| C3 | Gold: `label_summary`, `flow_counts_by_hour`, `protocol_port_summary`: schema, khoá nhóm, công thức `flow_count`, UTC, Parquet mẫu | ✅ Job, Dashboard adapter và run dev đã kiểm chứng | ✅ khóa nhóm (02/12, TV1): `label_summary` (`Label`, `Attack`); `flow_counts_by_hour` (giờ UTC của `FLOW_START_MILLISECONDS`, `Label`); `protocol_port_summary` (`PROTOCOL`, `L4_DST_PORT`, `Label`); `flow_count = count(*)`. ✅ schema job: `hour_utc` là timestamp đầu giờ UTC. Job `src/batch/gold.py` publish ba bảng riêng từng run dưới `data/gold/run_id=<id>/`; manifest có schema/counts/bytes/runtime. Gold full (18/12, TV1): cả ba bảng có tổng `flow_count` = 66.935.021; Dashboard full hiển thị đúng tổng và phân bố nhãn. DAG → Gold → Dashboard cũng được xác nhận trên dev 20.000 dòng. Chi tiết trong [handoff tuần 3](batch_week3_handoff.md). ✅ (20/12, TV3) tính lại ba bảng bằng PyArrow, độc lập với Spark, từ Silver hai file đầy đủ (2.000.000 dòng) và dev (20.000 dòng): số nhóm và tổng khớp báo cáo (19/223/101.842 và 3/4/1.601). ✅ (21/12, TV3) nhận run `gold-full-20261218`, đếm lại ba bảng từ 67 file Raw bằng PyArrow: 32 / 514 / 184.383 nhóm, khớp từng nhóm; Dashboard mặc định chọn run này. Script: `scripts/check_gold_vs_raw.py`, kết quả `reports/gold/gold_vs_raw_gold-full-20261218.csv` (chạy lại 27/12: 4/4 PASS). `hour_utc` được Spark lưu kiểu INT96 (pandas đọc ra không có múi giờ); giá trị là giờ UTC, Dashboard gắn UTC khi đọc. Dashboard chọn run theo `DECISIONS.md` D17. |
| C4 | Entry point job Spark để Airflow gọi | [P] Mỗi job: một lệnh `spark-submit`, tham số `--input`, `--output`, `--run-id`. Ghi vào `.../run_id=<id>/`, thành công thì có `_SUCCESS` + exit code 0, lỗi thì exit code ≠ 0 | ✅ (09/12) TV1 giao lệnh tuần 2 trong `docs/batch_week2_handoff.md`: `spark-submit src/batch/week2.py --input <raw> --output data/batch/week2/run_id=<id> --run-id <id>`; `run_id` chỉ gồm chữ, số, `_`, `-`; output phải tên `run_id=<id>`; từ chối ghi đè; có `manifest.json` + `_SUCCESS`. ✅ (09/12) DAG đã gọi job tuần 2 (task `bronze_silver_build`): 10.000 dòng/file → Bronze 20.000 = Silver 20.000 + quarantine 0; Silver trùng khớp fixture `dev-v2` của TV1 (mọi cột trừ đường dẫn `_source_file`); Detection 14 alert, `flow_id` từ `_source_row`; cả DAG 17 giây. Trước đó (08/12) DAG đã chạy thật bước Raw → Silver bằng lệnh mẫu tuần 1 `python -m src.batch.week1` trong container Spark 3.5.3: 20.000 dòng, 0 quarantine, có `_SUCCESS` + `manifest.json`, 28 giây; output mỗi lượt ở `data/batch/dev-runs/af-<ts>/` (lệnh mẫu không có `--run-id`) |
| — | Silver mẫu dev (`merged_part_0` + `merged_part_10`) kèm manifest | Kế hoạch hẹn cuối tuần 1 / đầu tuần 2 | ✅ đã giao `data/batch/week1/dev-v1/silver/` + `manifest.json` (nhánh `batch/week1-silver-handoff`): 20.000 dòng, 2 file |

## 3. TV3 giao ra
### 3.1 Bảng alert Detection: ✅ chốt v1 (10/12, theo đầu ra thật của `src/detection/pipeline.py`)
Mỗi lượt chạy là một thư mục `data/detection/runs/<detection_run_id>/` (Parquet, publish nguyên tử, chỉ đọc khi có `_SUCCESS`):

| Thư mục | Nội dung |
|---|---|
| `predictions/` | Một dòng cho mỗi flow đầu vào, cột `prediction` (0/1) |
| `alerts/` | Chỉ các flow có `prediction = 1` |
| `ground_truth/` | `detection_run_id`, `flow_id`, `Label`, `Attack`; **chỉ dùng cho evaluation** |
| `_manifest.json` | Số dòng, rule, `config_sha256`, `processed_at_utc` |

Cột của `alerts/` (đã kiểm tra trên run `af-20261209T130000`):

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `detection_run_id` | string | Lượt chạy |
| `flow_id`, `flow_id_kind` | string | Theo C2; `flow_id_kind = source_row` khi Silver có `_source_row` |
| `source_file_name`, `source_row`, `_source_file` | string, int64, string | Truy vết về Raw/Silver (nối theo tên file, C8) |
| `event_time`, `event_end_time` | timestamp (UTC) | Từ START/END |
| `alert_time` | timestamp (UTC) | = `event_end_time` (after-flow scoring, D3) |
| `processed_at_utc` | timestamp (UTC) | Thời điểm xử lý, **không** phải event time |
| `rule_id`, `rule_version`, `config_sha256` | string | Luật nào kích hoạt, cấu hình đã đóng băng |
| `score` | double, nullable | NULL với luật ngưỡng hiện tại |
| `feature_<tên>` | double | Giá trị feature mà luật dùng (để giải thích alert) |

**Không chứa `Label`/`Attack`** (có assert trong code). Evaluation join `ground_truth/` theo `flow_id`. Thêm cột mới thì giữ tương thích ngược; đổi tên hoặc bỏ cột phải báo trước cho nhóm.

### 3.2 Danh sách đầu vào Dashboard: khoá Gold đã chốt (02/12), các trang khác còn phác thảo
| Trang | Nguồn | Cột bắt buộc |
|---|---|---|
| Tổng quan nhãn (ground truth) | Gold `label_summary` | `Label`, `Attack`, `flow_count` |
| Theo thời gian | Gold `flow_counts_by_hour` | `hour_utc` (timestamp đầu giờ UTC), `Label`, `flow_count` |
| Protocol / cổng đích | Gold `protocol_port_summary` | `PROTOCOL`, `L4_DST_PORT`, `Label`, `flow_count` |
| Detection alerts | 3.1 + evaluation | `alert_time`, `rule_id`, `flow_id`; metric từ evaluation |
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
| C8 | Quy ước đường dẫn Raw: `data/raw/bigflow/` (README) hay `data/BigFlow-NIDS-V2-Merged-Parquet/` (giải nén đầy đủ) | Cả nhóm | [P] TV3 đề xuất đóng (09/12): job tuần 2 tìm file bằng `rglob` dưới `--input`, nên đường dẫn Raw chỉ là tham số mỗi máy. `_source_file` là đường dẫn tương đối nên khác nhau giữa các máy (máy TV1: `BigFlow-NIDS-V2-Merged-Parquet/BigFlow-NIDS-V2-Merged-Parquet/merged_part_0.parquet`); Detection và Streaming đều nối bằng **tên file**. ✅ Đóng (10/12, TV3): **không cần thống nhất** đường dẫn. Job tuần 2 đã chạy được với `data/raw/bigflow/...` (máy TV1) và `data/BigFlow-NIDS-V2-Merged-Parquet/` (máy TV3, qua Airflow 09/12). Ràng buộc duy nhất: Raw phải nằm trong thư mục repo, vì container chỉ thấy repo (mount vào `/home/jovyan/work`); DAG nhận đường dẫn tương đối qua tham số `raw_dir` |
| Q9 | Validation theo từng giai đoạn/nguồn hay giữ thiết kế hiện tại (xem `DECISIONS.md` D8) | TV3 đề xuất, cả nhóm chốt | mở |
| Q10 | Chạy full 67 file ở đâu (máy TV3 chỉ còn ~9,5 GiB đĩa trống, 8 GB RAM) | Cả nhóm | ✅ Đã giải quyết (18/12, TV1): chạy trên Codespaces 4 CPU/16 GB RAM. Workspace thiếu khoảng 0,81 GiB so với ngưỡng preflight 20 GiB, nên dùng filesystem `/tmp` riêng làm Spark scratch; 67 file hoàn tất, 66.935.021 dòng. Xem [handoff tuần 3](batch_week3_handoff.md) |
