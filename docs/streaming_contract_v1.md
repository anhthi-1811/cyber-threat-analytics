# Hợp đồng dữ liệu nhánh Streaming, v1

Người phụ trách: Thành viên 2 (Streaming) · Trạng thái: **đề xuất, chờ nhóm chốt** · Phiên bản code: `src/streaming/contract.py` (`CONTRACT_VERSION = "streaming-v1"`)

Tài liệu này mô tả dữ liệu nhánh Streaming **nhận vào** (message trong Kafka) và **giao ra** (Parquet cho Detection/Dashboard). Mọi định nghĩa nằm trong một file code duy nhất, `src/streaming/contract.py`. Producer, Consumer và notebook kiểm thử đều dùng chung file đó.

Bằng chứng kiểm chứng:
- `notebooks/streaming/00a_event_time_check.ipynb`: xác minh đơn vị và ý nghĩa `FLOW_START_MILLISECONDS` → `reports/week1/event_time_check*.csv`
- `notebooks/streaming/00b_contract_acceptance_test.ipynb`: payload mẫu → Kafka → Spark, kiểm tra từng trường → `reports/week1/contract_acceptance.csv`

> Dữ liệu là network flow **lịch sử** được phát lại (replay) để mô phỏng near-real-time, không phải traffic trực tiếp.

## 1. Kafka

| Mục | Giá trị |
|---|---|
| Topic chính | `netflow-raw` |
| Số partition | 3 |
| Key | `IPV4_SRC_ADDR` (cùng IP nguồn → cùng partition → giữ thứ tự theo IP nguồn) |
| Value | JSON UTF-8, **mỗi message = 1 flow** |
| Topic kiểm thử | `netflow-contract-test` (chỉ dùng trong notebook 00b) |

## 2. Payload (message JSON)

Gồm **58 trường**: 55 cột nguồn + 3 trường metadata của Producer.

**55 cột nguồn:** giữ **nguyên tên** như BigFlow-NIDS V2, kiểu theo quy tắc Silver trong kế hoạch nhóm:
- `SRC_TO_DST_SECOND_BYTES`, `DST_TO_SRC_SECOND_BYTES`: luôn **double** (dataset lưu bigint ở 14 file, double ở 53 file).
- `L7_PROTO`: double (như nguồn).
- `IPV4_SRC_ADDR`, `IPV4_DST_ADDR`, `Attack`: string.
- Các cột còn lại, kể cả `Label`: số nguyên 64-bit (long).
- `+Infinity`, `-Infinity`, `NaN` → **`null`** (theo quy tắc Silver: chuyển +Infinity thành NULL, giữ flow).

**3 trường metadata (bắt buộc):**

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `_event_id` | string | ID cố định của bản ghi trong tập replay, dạng `<replay_version>:<9 chữ số>`, ví dụ `rv-20261201:000000042` |
| `_replay_version` | string | Phiên bản tập replay chứa bản ghi |
| `_producer_ts_ms` | long | Thời điểm Producer **gửi** (epoch ms, UTC). **Không phải** event time |

Ví dụ đầy đủ: `contracts/samples/netflow_payload_example.json` · Mẫu nhiều dòng: `contracts/samples/netflow_payload_sample.jsonl` · Schema máy đọc: `contracts/netflow_payload_schema.json`

## 3. Thời gian

| Khái niệm | Nguồn | Ghi chú |
|---|---|---|
| **Event time** (flow xảy ra lúc nào) | `event_time = FLOW_START_MILLISECONDS` hiểu là epoch **mili-giây UTC** | Chốt sau khi notebook 00a xác nhận. Kết thúc flow: `event_end_time = FLOW_END_MILLISECONDS` |
| **Thời điểm gửi** | `_producer_ts_ms` | Giữ riêng, dùng để đo độ trễ |
| **Thời điểm xử lý** | `_ingest_ts` | Spark gắn khi xử lý micro-batch |

Mọi timestamp lưu và hiển thị theo **UTC** (`spark.sql.session.timeZone = UTC`). Lệch 1 ms giữa `FLOW_END − FLOW_START` và `FLOW_DURATION_MILLISECONDS` được **giữ nguyên**, theo kế hoạch.

## 4. Tập replay và `_event_id` (dựng ở tuần 2)

```
data/replay/<replay_version>/
├── flows/          Parquet: 55 cột nguồn (kiểu Silver) + _event_id, _replay_version, _source_file, _source_row
└── manifest.json   phiên bản, thời điểm tạo, file nguồn, số dòng mỗi file, phiên bản hợp đồng
```

- `_event_id` được cấp **một lần khi tạo tập**, theo thứ tự (file nguồn, dòng), **kể cả với các dòng giống hệt nhau**. Theo EDA, dataset có khoảng 2,46 triệu dòng trùng, và kế hoạch giữ chúng.
- Producer **đọc lại** ID đã lưu chứ không tự sinh, nên hai lần replay cùng phiên bản có cùng ID.
- Nguồn của tập replay là Silver mẫu do Thành viên 1 giao. Trong lúc chờ, tập được dựng từ file gốc theo đúng quy tắc Silver ở mục 2, và có ghi rõ nguồn trong `manifest.json`.

## 5. Đầu ra của Spark

### 5.1 Bản ghi hợp lệ
Gồm 58 trường payload, thêm các cột:

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `event_time`, `event_end_time` | timestamp | Xem mục 3 |
| `_producer_ts` | timestamp | `_producer_ts_ms` dạng timestamp |
| `_kafka_key`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_ts` | | Vị trí message trong Kafka, dùng để truy vết và đối chiếu |
| `_ingest_ts` | timestamp | Thời điểm Spark xử lý |
| `_run_id` | string | Lượt chạy streaming. **Mỗi lần chủ động replay = 1 run riêng** |
| `_batch_id` | long | Micro-batch của Spark |

Schema máy đọc: `contracts/netflow_stream_output_schema.json` · Parquet mẫu: `data/streaming/contract_test/valid/` (tạo khi chạy notebook 00b)

### 5.2 Quarantine (bản ghi lỗi)
Cột: `_kafka_key`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_ts`, `_event_id` (có thể null), `_raw_json` (message gốc), `_error_reasons` (array\<string\>), `_ingest_ts`, `_run_id`, `_batch_id`. Mỗi bản ghi chỉ vào quarantine **một lần**, mọi lý do được liệt kê trong `_error_reasons`.

| Mã lỗi | Điều kiện |
|---|---|
| `invalid_json` | Message không parse được theo schema |
| `missing_event_id` / `missing_replay_version` / `missing_producer_ts` | Thiếu metadata bắt buộc |
| `missing_flow_start` / `missing_flow_end` | Thiếu timestamp |
| `flow_end_before_start` | `FLOW_END_MILLISECONDS < FLOW_START_MILLISECONDS` |
| `label_out_of_domain` | `Label` thiếu hoặc ∉ {0, 1} |
| `attack_missing` | `Attack` thiếu hoặc rỗng |
| `port_out_of_range` | `L4_SRC_PORT` / `L4_DST_PORT` thiếu hoặc ∉ [0, 65535] |
| `protocol_out_of_range` | `PROTOCOL` thiếu hoặc ∉ [0, 255] |
| `negative_bytes_or_pkts` | `IN_BYTES`, `OUT_BYTES`, `IN_PKTS`, `OUT_PKTS` âm |

Các quy tắc bám theo quy tắc chất lượng tối thiểu của Silver trong kế hoạch, để Batch và Streaming đánh giá dữ liệu cùng một chuẩn.

### 5.3 Đường dẫn (áp dụng từ tuần 2)
```
data/streaming/runs/<run_id>/
├── valid/          Parquet bản ghi hợp lệ (Detection/Dashboard đọc ở đây)
├── quarantine/     Parquet bản ghi lỗi
└── metrics/        số liệu từng micro-batch
```
Checkpoint của Spark: mỗi run một thư mục riêng. Mục tiêu nghiệm thu ở tuần 3–4: **mỗi `_event_id` của tập replay xuất hiện đúng một lần** trong `valid + quarantine` của cùng run, kể cả khi restart.

## 6. Cần nhóm xác nhận

| # | Câu hỏi | Ai |
|---|---|---|
| 1 | Silver có **giữ nguyên tên 55 cột** như nguồn không? Hợp đồng đang giả định là có. | Thành viên 1 |
| 2 | Kiểu của `Label` trong Silver là bigint hay int? Hợp đồng đang dùng bigint (long). | Thành viên 1 |
| 3 | Quy tắc quarantine ở mục 5.2 có khớp quy tắc Silver không? Có cần thêm/bớt quy tắc nào? | Thành viên 1 |
| 4 | Detection/Dashboard cần những cột nào từ đầu ra Streaming? Đọc theo `run_id` mới nhất hay gộp các run? | Thành viên 3 |
| 5 | Mọi bảng tổng hợp theo giờ đều dùng **UTC**? | Cả nhóm |

## 7. Rà soát 3 notebook hiện có (tuần 1)

| Hạng mục | Hiện trạng (notebook 01–03) | Thay đổi ở tuần 2 |
|---|---|---|
| Đường dẫn đầu vào | `data/raw/bigflow/*.parquet` | Đọc từ tập replay `data/replay/<version>/` |
| Schema parse | Tự suy từ file Parquet đầu tiên, nên kiểu có thể đổi tuỳ file đọc trước | Dùng schema định trước `contract.payload_schema()` (đã nghiệm thu ở 00b) |
| `_event_id` | Sinh lúc gửi (`<file>:<dòng>`), không lưu lại | Cấp khi tạo tập replay, lưu trong Parquet, Producer đọc lại |
| Event time | Chưa có | Thêm `event_time`, `event_end_time` |
| Kiểm tra hợp lệ | Chỉ kiểm tra `_event_id` có parse được | Dùng đủ quy tắc ở mục 5.2 |
| Checkpoint | Một thư mục cố định cho mọi lần chạy | Mỗi run một thư mục |
| Đầu ra | Append vào `data/streaming/flows/` cho mọi lần chạy; có thể ghi lặp nếu bị ngắt giữa chừng | Ghi theo `runs/<run_id>/`, mỗi micro-batch ghi idempotent theo `_batch_id` |
| Metrics | CSV theo lần chạy Spark + `producer_runs.csv` | Chuẩn hoá bảng metrics (tuần 3) |
