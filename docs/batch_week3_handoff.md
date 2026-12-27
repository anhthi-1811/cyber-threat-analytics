# Bàn giao Batch tuần 3 — Gold aggregates

## Phạm vi và hợp đồng

Job `src/batch/gold.py` đọc một thư mục Silver Parquet đã hoàn tất và tạo ba bảng Gold. Mỗi bảng giữ toàn bộ flow trong phạm vi input; `flow_count = count(*)`, và tổng `flow_count` của từng bảng được đối chiếu với số dòng Silver trước khi publish.

| Bảng | Khóa nhóm | Cột đầu ra | Múi giờ |
|---|---|---|---|
| `label_summary` | `Label`, `Attack` | `Label`, `Attack`, `flow_count` | Không áp dụng |
| `flow_counts_by_hour` | `hour_utc`, `Label` | `hour_utc` (timestamp đầu giờ), `Label`, `flow_count` | UTC, từ `FLOW_START_MILLISECONDS` |
| `protocol_port_summary` | `PROTOCOL`, `L4_DST_PORT`, `Label` | `PROTOCOL`, `L4_DST_PORT`, `Label`, `flow_count` | Không áp dụng |

## Đầu ra và chạy lại

Mỗi lần chạy ghi vào thư mục mới `data/gold/run_id=<id>/`, chứa ba thư mục Parquet, `manifest.json` và `_SUCCESS`. Manifest ghi run ID, input Silver, số dòng, schema/khóa nhóm/kích thước từng bảng, Spark version, UTC và thời gian chạy. Job từ chối ghi đè output đã tồn tại; dùng run ID mới khi chạy lại.

Trong container Spark của repo, lệnh mẫu:

```bash
source /usr/local/bin/before-notebook.d/10spark-config.sh
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell'
RUN_ID="gold-dev-$(date -u +%Y%m%dT%H%M%S)"
python -m src.batch.gold \
  --input data/batch/week2/dev-v2/silver \
  --output "data/gold/run_id=$RUN_ID" \
  --run-id "$RUN_ID"
```

Mỗi lần chạy cần `RUN_ID` mới; job từ chối ghi đè run đã tồn tại. Các thư mục thực thi dưới `data/` thường là dữ liệu local/Codespaces; artifact Gold full `gold-full-20261218` là ngoại lệ được giữ trong Git để có thể khôi phục sau khi Codespace bị xoá.

Airflow DAG gọi cùng job sau bước `check_silver_ready`, với output `data/gold/run_id=af-<ts_nodash>/`. Dashboard mặc định đọc `data/gold/` và chọn run mới nhất có `_SUCCESS`, manifest cùng đủ ba bảng. Có thể đặt `CTA_GOLD_DIR` trỏ trực tiếp đến một run cụ thể để ghim phiên bản.

## Kiểm tra và đo lường

Trước khi publish, job kiểm tra cột đầu vào cần thiết, đếm Silver, ghi từng bảng, đọc lại Parquet, kiểm tra schema/census và xác nhận tổng `flow_count` bằng số dòng Silver. Lỗi khiến job dừng và không tạo `_SUCCESS` ở output cuối.

### Kết quả run dev

Đã chạy ngày 17/12/2026 bằng Spark 3.5.3 trong container `cta-jupyter`, cấu hình `local[2]`, driver `1g`, Kafka không chạy. Input là fixture `data/batch/week2/dev-v2/silver` (20.000 flow; 10.000 dòng từ mỗi file đại diện). Output: `data/gold/run_id=gold-dev-v1/`.

| Bảng | Số nhóm | Tổng `flow_count` | Thư mục bảng bytes* | Schema chính |
|---|---:|---:|---:|---|
| `label_summary` | 3 | 20.000 | 1.113 | `Label: long`, `Attack: string`, `flow_count: long` |
| `flow_counts_by_hour` | 4 | 20.000 | 1.084 | `hour_utc: timestamp`, `Label: long`, `flow_count: long` |
| `protocol_port_summary` | 1.601 | 20.000 | 9.794 | `PROTOCOL: long`, `L4_DST_PORT: long`, `Label: long`, `flow_count: long` |

Tổng kích thước ba thư mục bảng theo manifest là 11.991 bytes; run folder chiếm 64 KiB theo `du`. Runtime đo trong job là **11,031 giây** (gồm đọc/đếm Silver, aggregate, ghi và readback; không gồm khởi động Spark session/container). Run có `_SUCCESS`. Dashboard Gold adapter đọc được cả ba bảng với trạng thái `ok` và số dòng nhóm tương ứng như trên.

Đây là phép đo trên fixture nhỏ, không phải benchmark full; không dùng để ngoại suy thời gian hoặc kích thước Gold trên full. Kết quả full thực tế được ghi ở các phần sau.

### Kết quả trên Silver đầy đủ hai file đại diện

Để có phép đo sát hơn trước khi quyết định Batch full, đã chạy thêm trên `data/batch/week2/run_id=two-files-handoff-v2/silver` (2.000.000 flow; hai file đại diện đầy đủ), cùng Spark 3.5.3, `local[2]`, driver `1g`, Kafka tắt. Output: `data/gold/run_id=gold-two-files-v1/`.

| Bảng | Số nhóm | Tổng `flow_count` | Thư mục bảng bytes* |
|---|---:|---:|---:|
| `label_summary` | 19 | 2.000.000 | 1.390 |
| `flow_counts_by_hour` | 223 | 2.000.000 | 2.942 |
| `protocol_port_summary` | 101.842 | 2.000.000 | 566.875 |

Runtime Gold là **14,338 giây**, tổng kích thước ba thư mục bảng theo manifest là 571.207 bytes; toàn bộ run folder chiếm 573.945 bytes, gồm manifest. Runtime không gồm khởi động Spark session/container. Cả ba tổng đều bằng 2.000.000. Dashboard adapter chọn run này theo `created_at_utc`, trạng thái `ok`, và đọc lại được các tổng 2.000.000.

\* `bytes` trong manifest tính tất cả file trong từng thư mục bảng, gồm Parquet, `_SUCCESS` và checksum metadata của Hadoop/Spark; đây không phải riêng kích thước Parquet.

Để tách chi phí ghi khỏi thời gian aggregate, đã chạy lại cùng input với `gold-two-files-timing-v1`. Tổng job **19,003 giây**, gồm đọc/đếm Silver **6,816 giây**. Timing theo từng bảng:

| Bảng | Aggregate + đối chiếu (giây) | Ghi (giây) | Đọc lại + đối chiếu (giây) |
|---|---:|---:|---:|
| `label_summary` | 3,503 | 1,460 | 0,673 |
| `flow_counts_by_hour` | 2,126 | 0,719 | 0,252 |
| `protocol_port_summary` | 2,005 | 0,950 | 0,198 |

Tổng thời gian ghi đo được là **3,129 giây**. Đây là thời gian ghi trên một run 2 triệu dòng trong môi trường local; không dùng để dự đoán thời gian full. Dashboard adapter tiếp tục chọn run có `created_at_utc` mới nhất, đọc được 19, 223 và 101.842 nhóm tương ứng, mỗi bảng có tổng `flow_count` 2.000.000.

### Quyết định và kết quả Batch đủ 67 file

**Quyết định:** chạy full trên Codespaces 4 CPU, 16 GB RAM, 32 GB storage; không chạy full trên WSL. Raw được đặt tại `data/raw/bigflow/` và không commit lên Git.

Preflight đầu tiên trên filesystem workspace bị thiếu khoảng 0,81 GiB so với ngưỡng 20 GiB: còn 20.601.446.400 bytes, yêu cầu 21.474.836.480 bytes. `/tmp` của Codespace nằm trên filesystem riêng 118 GB, còn khoảng 109 GB trống. Vì vậy đã chạy bằng container Spark tạm, mount repo tại `/home/jovyan/work` và `/tmp/cta-batch-full` tại `/scratch`; chỉ container Spark/Jupyter chạy, không có Kafka hay replay Streaming đồng thời trong Codespace. Preflight trên `/scratch` đạt với 116.505.858.048 bytes trống.

Full run hoàn tất ngày 18/12/2026 bằng Spark 3.5.3, `local[2]`, driver `1g`, run ID `full-20261218`. Output cuối được lưu tại `data/batch/week3/full-runs/run_id=full-20261218/` (ban đầu ghi trên `/scratch`, sau đó copy vào repo). Kết quả manifest và Parquet footer:

| Kiểm tra | Kết quả |
|---|---:|
| Raw files | 67 |
| Raw rows | 66.935.021 |
| Schema groups | 14 file `bigint`, 53 file `double` |
| Bronze rows | 66.935.021 |
| Silver rows | 66.935.021 |
| Quarantine rows | 0 |
| Parquet footer Bronze / Silver / quarantine | 66.935.021 / 66.935.021 / 0 |

Run có `_SUCCESS`; tổng output theo manifest là 6.585.206.756 bytes (khoảng 6,13 GiB / 6,59 GB). Sau khi copy vào workspace, `df` báo còn khoảng 14 GB trống. Tổng Bronze = Silver + quarantine.

Manifest Batch của run full được lưu tại [reports/week3/batch_full_manifest_run-20261218.json](../reports/week3/batch_full_manifest_run-20261218.json). Runtime ghi trong manifest là **1.522,638 giây** (25 phút 22,638 giây): Bronze index/write **432,609 giây**, Silver transform/write **1.089,818 giây**; đây là runtime trong job, không gồm khởi động Spark/container. Sau chuẩn hóa, cả `SRC_TO_DST_SECOND_BYTES` và `DST_TO_SRC_SECOND_BYTES` có **1.174.598 NULL** mỗi cột, khớp số tham chiếu EDA. Quarantine 0 nên count trước khi tách quarantine bằng count trong Silver.

Nếu cần chạy lại full, dùng thư mục `/tmp` riêng của Codespace làm scratch (filesystem workspace không đạt ngưỡng preflight 20 GiB). Raw 67 file phải còn trong `data/raw/bigflow/`; nếu image Spark chưa có, build riêng service Jupyter bằng `docker compose build jupyter` (không khởi động Kafka). Trên host Codespaces, khởi chạy container tạm với image:

```bash
mkdir -p /tmp/cta-batch-rerun
docker run --rm -it --name cta-batch-rerun \
  -v "$PWD:/home/jovyan/work" \
  -v /tmp/cta-batch-rerun:/scratch \
  -w /home/jovyan/work \
  --entrypoint bash \
  cta-jupyter-spark:3.5.3
```

Trong container, đặt scratch cho Spark, chạy preflight và chỉ chạy full nếu trạng thái là `preflight_ok`:

```bash
source /usr/local/bin/before-notebook.d/10spark-config.sh
export SPARK_LOCAL_IP=127.0.0.1
mkdir -p /scratch/spark_local
export SPARK_LOCAL_DIRS=/scratch/spark_local
export PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell'
RUN_ID="full-rerun-$(date -u +%Y%m%dT%H%M%S)"
python -m src.batch.week2 \
  --scope full --preflight-only \
  --input data/raw/bigflow \
  --output "/scratch/batch/week3/full-runs/run_id=$RUN_ID" \
  --run-id "$RUN_ID"
# Chỉ tiếp tục nếu preflight trả về preflight_ok:
python -m src.batch.week2 \
  --scope full \
  --input data/raw/bigflow \
  --output "/scratch/batch/week3/full-runs/run_id=$RUN_ID" \
  --run-id "$RUN_ID"
```

Sau khi hoàn tất, output mới nằm trên `/tmp/cta-batch-rerun/batch/week3/full-runs/run_id=<id>/`; chỉ copy vào workspace nếu còn đủ disk. Scratch không thay thế bản nghiệm thu đã lưu dưới `data/batch/week3/full-runs/run_id=full-20261218/`. Không commit Raw hay output Parquet lên Git. Mỗi lượt phải dùng run ID mới.

### Gold trên Silver full và Dashboard

Gold full được tạo tại `data/gold/run_id=gold-full-20261218/`; manifest có `_SUCCESS`, `input_rows=66.935.021`, timezone UTC. Cả ba bảng đều đối chiếu bằng Silver:

| Bảng | Số nhóm | Tổng `flow_count` |
|---|---:|---:|
| `label_summary` | 32 | 66.935.021 |
| `flow_counts_by_hour` | 514 | 66.935.021 |
| `protocol_port_summary` | 184.383 | 66.935.021 |

Dashboard adapter đọc cả ba bảng với trạng thái `ok`. Trang Traffic Overview hiển thị 66.935.021 flow, gồm 36.596.560 Benign và 30.338.461 Attack (45,3%); tổng hai nhãn bằng tổng flow. Run Gold full chiếm khoảng 1,2 MB.

Artifact Gold full (ba bảng Parquet, `_SUCCESS` và `manifest.json`) được lưu tại `data/gold/run_id=gold-full-20261218/` để giữ kết quả khi Codespace bị xoá. Manifest ghi runtime job Gold **57,157 giây**, gồm đọc/đếm Silver, aggregate, ghi và readback; không gồm khởi động Spark/container. Tổng bytes các bảng theo manifest là 1.105.178 bytes. Các file checksum `.crc` của Hadoop không cần thiết để đọc Parquet và không được lưu cùng artifact Git.

### Nghiệm thu DAG → Gold → Dashboard

Airflow 2.10.5 chạy trong container tạm có Docker socket; DAG `cta_batch_pipeline` được test ngày 18/12/2026 với `raw_dir=data/raw/bigflow`. Run ID Airflow là `manual__2026-12-18T12:00:00+00:00`; logical date được đặt sau giờ chạy thực tế nên log có `run_duration` âm, không ảnh hưởng trạng thái task.

Tất cả task `check_raw_inventory`, `bronze_silver_build`, `check_silver_ready`, `gold_build`, `detection` và `record_pipeline_run` đều `success`; không task nào bị skip. DAG dùng chế độ dev mặc định: 10.000 dòng từ mỗi file `merged_part_0.parquet` và `merged_part_10.parquet`. Batch cho 20.000 Bronze = 20.000 Silver + 0 quarantine. Gold run `data/gold/run_id=af-20261218T120000/` có các tổng `flow_count` đều bằng 20.000; lần lượt có 3, 4 và 1.601 nhóm.

Dashboard mặc định chọn run Gold mới nhất. Sau khi tải lại trang Traffic Overview, giao diện chuyển sang run DAG dev và hiển thị tổng 20.000, Benign 7.937, Attack 12.063 (60,3%). Như vậy luồng tích hợp DAG → Gold → Dashboard đã được xác nhận trên dev; kết quả Gold full riêng vẫn được giữ nguyên để đối chiếu và trình bày.

Để chạy lại DAG dev trong cùng Codespace, Airflow runner cần thấy Docker socket và container `cta-jupyter` phải healthy. Trong runner Airflow 2.10.5, chọn logical date mới và dùng Raw path `data/raw/bigflow`:

```bash
RUN_AT="$(date -u +%Y-%m-%dT%H:%M:%S+00:00)"
airflow dags test cta_batch_pipeline "$RUN_AT" \
  -c '{"raw_dir":"data/raw/bigflow"}'
```

DAG lấy 10.000 dòng/file theo mặc định, không chạy full 67 file. Mỗi lượt tạo run ID mới. Dashboard tự chọn run Gold mới nhất; để ghim lại full, đặt `CTA_GOLD_DIR=data/gold/run_id=gold-full-20261218` khi khởi chạy Dashboard.
