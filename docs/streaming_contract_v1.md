# Hợp đồng dữ liệu nhánh Streaming, v1.1

Người phụ trách: Thành viên 2 (Streaming) · Trạng thái: **đã thống nhất với Thành viên 1 và 3** (xem mục 6) · Phiên bản code: `src/streaming/contract.py` (`CONTRACT_VERSION = "streaming-v1.1"`)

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
| Header `run_id` | Lượt chạy streaming mà message thuộc về (v1.1). Consumer chỉ nhận message có `run_id` trùng run của mình |
| Header `replay_version` | Phiên bản tập replay (trùng `_replay_version` trong payload) |
| Topic kiểm thử | `netflow-contract-test` (chỉ dùng trong notebook 00b) |

v1.1 chỉ **thêm header**, payload giữ nguyên 58 trường như v1.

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

Đối chiếu tài liệu dữ liệu: [BigFlow-NIDS](https://data.mendeley.com/datasets/nv729tbdgz/2) được gộp từ bốn bộ NetFlow v3; [bài báo về các bộ v3](https://arxiv.org/pdf/2503.04404) ghi thời điểm bắt đầu/kết thúc flow là mili-giây từ 1/1/1970 theo UTC.

Mọi timestamp lưu và hiển thị theo **UTC** (`spark.sql.session.timeZone = UTC`). Lệch 1 ms giữa `FLOW_END − FLOW_START` và `FLOW_DURATION_MILLISECONDS` được **giữ nguyên**, theo kế hoạch.

## 4. Tập replay và `_event_id` (đã triển khai: notebook 01)

```
data/replay/<replay_version>/
├── flows/          Parquet: 55 cột nguồn (kiểu Silver) + _event_id, _replay_version, _source_file, _source_row
└── manifest.json   phiên bản, thời điểm tạo, file nguồn, số dòng mỗi file, phiên bản hợp đồng
```

- `_event_id` được cấp **một lần khi tạo tập**, theo thứ tự (`FLOW_START_MILLISECONDS`, file nguồn, dòng), **kể cả với các dòng giống hệt nhau**. Theo EDA, dataset có khoảng 2,46 triệu dòng trùng, và kế hoạch giữ chúng.
- Producer **đọc lại** ID đã lưu chứ không tự sinh, nên hai lần replay cùng phiên bản có cùng ID.
- Nguồn của tập replay là Silver do Thành viên 1 giao. **Phiên bản chính từ 15/12: `rv-20261215-silver-200k`**, tạo từ Silver `data/batch/week2/run_id=two-files-handoff-v2/silver/`, lấy `_source_row` 0–99.999 của `merged_part_0` và `merged_part_10`. Phiên bản cũ `rv-20261130-raw-200k` dựng từ Raw theo quy tắc Silver, chỉ giữ để so sánh; cùng dòng nguồn với bản Silver.
- Kiểm tra nối `_event_id` về đúng dòng Silver: notebook `08_silver_lineage_check` → `reports/week4/silver_lineage_<run_id>.*`.
- Với Silver (`SOURCE_KIND = "silver"`): notebook 01 đọc mọi file Parquet trong thư mục Silver, chọn dòng theo **cột `_source_file` của Silver** (so theo tên file, ví dụ `merged_part_0.parquet`), và giữ `_source_row` của Silver (vị trí dòng trong Raw) nếu Silver có cột này.

**Nối `_event_id` về dòng gốc** (Detection, đối chiếu với Silver/Batch):

| Cột trong `data/replay/<version>/flows/` | Ý nghĩa |
|---|---|
| `_event_id` | ID của flow trong tập replay (khoá nối với đầu ra Streaming) |
| `_source_file` | **Tên** file Raw, không kèm thư mục, ví dụ `merged_part_0.parquet` |
| `_source_row` | Vị trí dòng trong file Raw đó, **bắt đầu từ 0** (cùng định nghĩa với Batch) |

```python
replay = spark.read.parquet("data/replay/<replay_version>/flows").select("_event_id", "_source_file", "_source_row")
flows  = spark.read.parquet("data/streaming/runs/<run_id>/valid").join(replay, "_event_id")
# nối với Silver: so theo tên file vì Silver lưu đường dẫn tương đối
silver = silver.withColumn("_source_file", F.element_at(F.split("_source_file", "/"), -1))
```
Payload Kafka **không** mang `_source_file`/`_source_row`, để hợp đồng v1.1 giữ nguyên 58 trường; muốn có thì nối qua tập replay như trên.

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

### 5.3 Đường dẫn (đã triển khai: notebook 03)
```
data/streaming/runs/<run_id>/
├── run.json        thông tin run: tập replay, offset bắt đầu, trạng thái, kết quả đối chiếu
├── valid/_batch_id=<n>/       Parquet bản ghi hợp lệ (dành cho Detection trên stream, sau tuần 4)
├── quarantine/_batch_id=<n>/  Parquet bản ghi lỗi
├── metrics/batch_<n>.json     số liệu từng micro-batch
├── producer/                  summary_<k>.json + deliveries_<k>.parquet (event_id → partition, offset)
└── aggregates/                bảng tổng hợp cho Dashboard (tuần 3, xem streaming_runbook.md mục 4)
```
`_batch_id` nằm ở **tên thư mục**. Spark tự thêm thành cột khi đọc `valid/`, với kiểu suy ra là `int` (schema ghi `long`); cần `long` thì cast. **pandas/pyarrow mặc định bỏ qua thư mục này và trả về 0 dòng**, cách đọc đúng ở [runbook mục 3](streaming_runbook.md). Mỗi batch được ghi *overwrite* vào thư mục riêng, nên Spark chạy lại batch sau khi bị ngắt sẽ không sinh bản sao. Checkpoint của Spark: `/home/jovyan/checkpoints/<run_id>`, mỗi run một thư mục riêng. Đường dẫn run hiện tại nằm trong file `data/streaming/runs/CURRENT_RUN`.

**Khoá chống trùng:** trong một run, `_event_id` là duy nhất. Khi gộp nhiều run (nhiều lần replay cùng tập), khoá là `(_run_id, _event_id)`. Muốn lấy mỗi flow một lần thì lọc theo một `_run_id`. Mục tiêu nghiệm thu ở tuần 3–4: **mỗi `_event_id` của tập replay xuất hiện đúng một lần** trong `valid + quarantine` của cùng run, kể cả khi restart.

### 5.4 Bảng tổng hợp cho Dashboard: schema v1 (chốt 03/12)

Đường dẫn: `data/streaming/runs/<run_id>/aggregates/<bảng>/` (Parquet) + `_manifest.json`. Tính lại toàn bộ sau mỗi lượt replay (notebook 06). Đổi schema phải báo Thành viên 3 trước.

**`stream_flow_counts_by_event_time`**: một dòng = (khung event_time, Label, Attack)

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `window_start_utc`, `window_end_utc` | timestamp (UTC) | Khung thời gian theo `event_time`, mặc định 1 giờ |
| `window_size` | string | Ví dụ `1 hour` |
| `Label` | bigint | 0 / 1 |
| `Attack` | string | Loại tấn công / `Benign` |
| `flows` | bigint | Số flow (`count(*)`) |
| `bytes` | bigint | Tổng `IN_BYTES + OUT_BYTES` |
| `packets` | bigint | Tổng `IN_PKTS + OUT_PKTS` |
| `_run_id` | string | Lượt chạy |

**`stream_flow_counts_by_ingest_time`**: một dòng = một khung thời gian xử lý

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `window_start_utc`, `window_end_utc` | timestamp (UTC) | Khung theo `_ingest_ts`, mặc định 1 phút |
| `window_size` | string | Ví dụ `1 minute` |
| `flows`, `attack_flows`, `benign_flows` | bigint | Số flow hợp lệ Spark xử lý trong khung (tổng / Label=1 / Label=0) |
| `quarantined` | bigint | Số bản ghi vào quarantine trong khung |
| `_run_id` | string | Lượt chạy |

## 6. Câu hỏi với nhóm

| # | Câu hỏi | Ai | Trả lời / trạng thái |
|---|---|---|---|
| 1 | Silver có **giữ nguyên tên 55 cột** như nguồn không? | Thành viên 1 | ✅ (01/12) Giữ nguyên **tên và thứ tự** 55 cột nguồn, thêm `_source_file` để truy vết → Silver có 56 cột. Khớp hợp đồng |
| 2 | Kiểu của `Label` trong Silver? | Thành viên 1 | ✅ (01/12) `bigint`. Khớp hợp đồng (`long`) |
| 3 | Quy tắc quarantine ở mục 5.2 có khớp quy tắc Silver không? | Thành viên 1 | ✅ (01/12) Có, với các quy tắc kiểm tra flow và bộ nhãn `0/1` hiện tại: timestamp thiếu hoặc kết thúc trước bắt đầu, `Label` thiếu/sai miền, `Attack` thiếu/rỗng, port/protocol thiếu/ngoài miền, byte/packet âm. Streaming kiểm tra thêm JSON và metadata Kafka. **Nếu sau này đổi mã nhãn, hai bên phải đối chiếu lại** |
| 4 | Detection/Dashboard cần những cột nào từ đầu ra Streaming? Đọc theo `run_id` mới nhất hay gộp các run? | Thành viên 3 | ✅ (03/12) Detection cần 55 cột nguồn + `_event_id`, `_run_id`, `event_time`, `event_end_time`, `_ingest_ts` (+ `_batch_id`): **đã có đủ** trong `valid/`. Dashboard dùng metrics hiện có, **đọc từng run riêng**; Protocol lấy từ Gold. Schema bảng tổng hợp chốt ở mục 5.4 |
| 5 | Mọi bảng tổng hợp theo giờ đều dùng **UTC**? | Cả nhóm | ✅ Batch chạy với timezone UTC (manifest `two-files-handoff-v2`), Detection ghi kết quả theo UTC (TV3, 03/12), Streaming dùng UTC |
| 6 | Đường dẫn và bố cục thư mục Silver mẫu (part_0 + part_10), thời điểm giao | Thành viên 1 | ✅ (03/12) Nhánh `main`, `data/batch/week1/dev-v1/silver/` (10.000 dòng mỗi file, 56 cột). Đã đối chiếu: 55 cột **đúng tên, thứ tự, kiểu** như hợp đồng. `_source_row` sẽ có ở Silver dev tuần 2 |
| 7 | `_event_id` có nối được về `_source_file` + `_source_row` không? | Thành viên 3 | ✅ Có, qua tập replay (mục 4). Khoá nguồn ổn định = **(tên file Raw không kèm thư mục, `_source_row` = vị trí dòng trong file Raw, từ 0)**. Silver lưu `_source_file` dạng đường dẫn tương đối nên khi nối với Silver thì so theo **tên file** (`basename`) |

## 7. Rà soát 3 notebook hiện có (tuần 1)

| Hạng mục | Hiện trạng tuần 1 (notebook cũ) | Đã thay đổi ở tuần 2 |
|---|---|---|
| Đường dẫn đầu vào | `data/raw/bigflow/*.parquet` | Đọc từ tập replay `data/replay/<version>/` |
| Schema parse | Tự suy từ file Parquet đầu tiên, nên kiểu có thể đổi tuỳ file đọc trước | Dùng schema định trước `contract.payload_schema()` (đã nghiệm thu ở 00b) |
| `_event_id` | Sinh lúc gửi (`<file>:<dòng>`), không lưu lại | Cấp khi tạo tập replay, lưu trong Parquet, Producer đọc lại |
| Event time | Chưa có | Thêm `event_time`, `event_end_time` |
| Kiểm tra hợp lệ | Chỉ kiểm tra `_event_id` có parse được | Dùng đủ quy tắc ở mục 5.2 |
| Checkpoint | Một thư mục cố định cho mọi lần chạy | Mỗi run một thư mục |
| Đầu ra | Append vào `data/streaming/flows/` cho mọi lần chạy; có thể ghi lặp nếu bị ngắt giữa chừng | Ghi theo `runs/<run_id>/`, mỗi micro-batch ghi idempotent theo `_batch_id` |
| Metrics | CSV theo lần chạy Spark + `producer_runs.csv` | Chuẩn hoá bảng metrics (tuần 3) |
