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
python -m src.batch.gold \
  --input data/batch/week2/dev-v2/silver \
  --output data/gold/run_id=gold-dev-v1 \
  --run-id gold-dev-v1
```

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

Đây là phép đo trên fixture nhỏ, không phải benchmark full. Trước khi xử lý đủ 67 file cần Silver full sẵn sàng và đủ disk headroom; dùng tuần 2 làm mốc lập kế hoạch (ít nhất 20 GiB trống cho full Batch, Kafka tắt). Thời gian Gold trên full chưa được đo, nên ghi nhận như phần benchmark tiếp theo thay vì ngoại suy từ 20.000 dòng.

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

### Quyết định về Batch đủ 67 file

**Không chạy 67 file trên WSL hiện tại; chạy trên Codespaces của repo (4 CPU, 16 GB RAM, 32 GB storage) sau khi preflight đạt.** WSL hiện có khoảng 5,8 GiB RAM tổng và 3,0 GiB khả dụng; dung lượng đĩa 941 GiB thì đủ, nhưng RAM full chưa được chứng minh an toàn. Ngưỡng lập kế hoạch theo handoff tuần 2 là ít nhất 20 GiB trống trước khi chạy, dừng nếu còn dưới 8 GiB.

### Cách thực hiện quyết định

1. **Job full:** `src/batch/week2.py` hiện có `--scope full`. Job kiểm kê footer/schema của đúng 67 file (66.935.021 dòng), đánh số `_source_row` bằng PyArrow, rồi xử lý lần lượt từng file: Bronze theo nhóm kiểu rate → đọc lại Bronze → Silver và quarantine. Job không union/cache cả 67 file cùng lúc. Output được staging rồi publish atomically; trước khi publish kiểm tra footer đầu ra, tổng Bronze = Silver + quarantine và manifest. Lệnh mặc định `--scope dev` và DAG vẫn dùng hai file đại diện.
2. **Pilot đã chạy:** nhánh xử lý tuần tự chạy thành công trên `merged_part_0` và `merged_part_10` (2.000.000 dòng): Bronze 2.000.000, Silver 2.000.000, quarantine 0; Gold tạo tiếp từ Silver pilot và ba tổng `flow_count` đều bằng 2.000.000. Output Batch pilot là `data/batch/week3/run_id=full-pilot-two-files-v1/`; output Gold là `data/gold/run_id=gold-full-pilot-two-files-v1/`. Runtime Batch pilot là 81,878 giây với `local[2]`, driver `1g`; đây là run hai file trên nhánh code tuần tự, chưa phải benchmark 67 file. Kiểm kê đầy đủ trước pilot đã xác nhận 67 file, 66.935.021 dòng, 14 file nhóm `bigint` và 53 nhóm `double`.
3. **Chuẩn bị Codespaces:** cập nhật/push nhánh chứa code này lên GitHub rồi tạo Codespace từ nhánh đó. Dataset Raw bị `.gitignore`; Codespace mới không tự có dữ liệu Raw ở WSL. Tại root repo trong Codespace, chạy `bash scripts/get_bigflow_sample.sh --all` để tải archive có checksum, giải nén đủ 67 file vào `data/raw/bigflow/` và xóa archive sau khi giải nén. Dữ liệu được giữ trong Codespace, không commit lên Git.
4. **Preflight trong container:** từ Terminal Codespaces, build và bật riêng Jupyter/Spark, không bật Kafka, rồi vào container:

   ```bash
   docker compose up -d --no-deps --build jupyter
   docker compose ps
   docker exec -it -w /home/jovyan/work cta-jupyter bash
   ```

   Trong shell container chạy lệnh chỉ đọc dưới đây. Chỉ tiếp tục nếu thấy 67 file, 66.935.021 dòng, đủ nhóm schema và ít nhất 20 GiB trống:

   ```bash
   source /usr/local/bin/before-notebook.d/10spark-config.sh
   python -m src.batch.week2 \
     --scope full --preflight-only \
     --input data/raw/bigflow \
     --output data/batch/week3/full-runs/run_id=full-20261217 \
     --run-id full-20261217
   ```

5. **Full run:** nếu preflight đạt, Kafka vẫn tắt. Chạy với `local[2]`, driver `1g`, `SPARK_LOCAL_DIRS` trên filesystem repo và output/run ID mới:

   ```bash
   export SPARK_LOCAL_IP=127.0.0.1
   export SPARK_LOCAL_DIRS=/home/jovyan/work/data/batch/week3/_spark_local
   export PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell'
   python -m src.batch.week2 \
     --scope full \
     --input data/raw/bigflow \
     --output data/batch/week3/full-runs/run_id=full-20261217 \
     --run-id full-20261217
   ```

   Theo dõi `docker stats` và `df -h`; dừng nếu disk còn dưới 8 GiB, RAM sát giới hạn kéo dài, swap tăng liên tục hoặc Spark báo lỗi bộ nhớ.
6. **Nghiệm thu:** kiểm `manifest.json`, `_SUCCESS`, inventory 67 file/66.935.021 dòng, Bronze footer = 66.935.021, Silver + quarantine = Bronze. Sau đó chạy Gold từ Silver full:

   ```bash
   python -m src.batch.gold \
     --input data/batch/week3/full-runs/run_id=full-20261217/silver \
     --output data/gold/run_id=gold-full-20261217 \
     --run-id gold-full-20261217
   ```

   Xác nhận tổng `flow_count` của cả ba bảng bằng `silver_rows` trong manifest Batch; Dashboard adapter phải đọc run Gold và hiển thị đúng tổng.

**Khi chạy được:** sau khi code full này có trên nhánh GitHub của Codespace, đủ Raw 67 file được tải lên đó và preflight xác nhận ít nhất 20 GiB trống. Pilot tuần tự hai file đã chạy; full 67 file chưa chạy. Codespace cấu hình 32 GB storage nhưng dung lượng trống sau khi tạo container, checkout và tải dữ liệu phải được đo bằng preflight, không giả định là đủ.
