# Bàn giao Batch tuần 2 — dev hai file đại diện

## Phạm vi

Job tuần 2 được chạy trên toàn bộ `merged_part_0.parquet` và `merged_part_10.parquet` (1.000.000 dòng mỗi file). Đây là dev theo kế hoạch, chưa phải Batch full 67 file.

- Raw: `data/raw/bigflow/BigFlow-NIDS-V2-Merged-Parquet/BigFlow-NIDS-V2-Merged-Parquet/`
- Full-run Silver: `data/batch/week2/run_id=two-files-handoff-v2/silver/`
- Full-run Bronze: `data/batch/week2/run_id=two-files-handoff-v2/bronze/`
- Full-run quarantine: `data/batch/week2/run_id=two-files-handoff-v2/quarantine/`
- Full-run manifest: `data/batch/week2/run_id=two-files-handoff-v2/manifest.json`
- Fixture chia sẻ trên branch: `data/batch/week2/dev-v2/` (10.000 dòng/file, gồm Bronze, Silver, quarantine và manifest).
- Bằng chứng tài nguyên: `reports/week2/batch_resource_two_files_full.json`

Fixture `dev-v2` phù hợp để kiểm tra nhanh schema/lineage. Theo yêu cầu bàn giao, full-run Bronze/Silver/Quarantine và manifest cũng được commit để thành viên có thể đọc toàn bộ kết quả hai file đại diện. Các Parquet full-run chiếm khoảng 193,4 MiB trong Git; Raw và các run mới vẫn để local.

## Quy tắc và đối chiếu

- Bronze giữ hai nhóm schema nguồn riêng: `merged_part_0` có hai rate columns kiểu `bigint`; `merged_part_10` có hai rate columns kiểu `double`. Bronze lưu `_source_file`, `_source_row`, `_run_id` và `_ingest_ts_utc`.
- `_source_row` được đánh số tuần tự từ 0 bằng PyArrow `iter_batches` trước khi lọc, cùng định nghĩa/đọc thứ tự với replay notebook. Đã kiểm tra toàn bộ Silver của từng file: 1.000.000 dòng có 1.000.000 giá trị `_source_row` duy nhất, liên tục từ 0 đến 999.999.
- Silver đọc Parquet đã ghi ở Bronze, cast hai rate columns sang `double`, chuẩn hóa NaN/vô cực thành NULL, giữ duration nguồn và duplicates, rồi áp dụng quy tắc quarantine đã thống nhất.
- Hai run đầy đủ đều có 2.000.000 Bronze rows, 2.000.000 Silver rows, 0 quarantine rows. Mỗi file thỏa `Bronze = Silver + Quarantine`.
- Sau chuẩn hóa, mỗi rate column có 3.129 NULL trên phạm vi hai file. Tám ca quarantine tổng hợp đã khớp mã lý do dự kiến; dữ liệu thật của hai file không có dòng bị quarantine.
- Số liệu giá trị gốc trước chuẩn hóa, lấy từ manifest của run `two-files-handoff-v2`:

  | File | Cột | Raw NULL | NaN | +Inf | -Inf |
  |---|---|---:|---:|---:|---:|
  | `merged_part_0.parquet` | `SRC_TO_DST_SECOND_BYTES` | 0 | 0 | 0 | 0 |
  | `merged_part_0.parquet` | `DST_TO_SRC_SECOND_BYTES` | 0 | 0 | 0 | 0 |
  | `merged_part_10.parquet` | `SRC_TO_DST_SECOND_BYTES` | 1.934 | 0 | 1.195 | 0 |
  | `merged_part_10.parquet` | `DST_TO_SRC_SECOND_BYTES` | 0 | 0 | 3.129 | 0 |

  Vì cả NaN và -Inf đều bằng 0, 3.129 NULL sau chuẩn hóa ở mỗi cột là tổng NULL gốc và +Inf được chuyển thành NULL.
- Rerun dùng `run_id` mới và thư mục output độc lập, có `_SUCCESS`; Silver output bytes và counts nhất quán. Bronze bytes thay đổi nhẹ do `_run_id`/`_ingest_ts_utc` là metadata theo run.

## Cấu hình và chạy lại

Image dự án dùng Spark 3.5.3, Java 17, cấu hình đo `local[2]`, driver `1g`, timezone UTC. Kafka được dừng khi đo Batch.

```bash
# Gọi từ container cta-jupyter, tại root repo.
export SPARK_HOME=/usr/local/spark-3.5.3-bin-hadoop3
export PYTHONPATH="/home/jovyan/work:$SPARK_HOME/python/lib/pyspark.zip:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip"
export PYSPARK_PYTHON=/opt/conda/bin/python
export SPARK_LOCAL_IP=127.0.0.1
export SPARK_LOCAL_DIRS=/home/jovyan/work/data/batch/week2/_spark_local_measurement
export PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell'
spark-submit --master 'local[2]' --driver-memory 1g src/batch/week2.py \
  --input data/raw/bigflow \
  --output data/batch/week2/run_id=two-files-review-rerun \
  --run-id two-files-review-rerun
```

Job từ chối output đã tồn tại, yêu cầu output theo `run_id=<id>`, ghi manifest và `_SUCCESS` khi hoàn tất. Run `two-files-handoff-v2` đã có trong Git; dùng `run_id` mới cho rerun.

## Giới hạn và bước tiếp

Peak RAM/disk trong JSON là giá trị lấy mẫu khi chạy; khoảng lấy mẫu tối đa 6 giây nên không bảo đảm bắt mọi đỉnh ngắn. Spark local/spill dir được đặt trên filesystem repo để disk polling bao gồm vùng đó. Docker được cấp khoảng 5,787 GiB; peak container quan sát được trong run đo là 2,02 GiB. WSL filesystem còn tối thiểu khoảng 1.009.234.751.488 byte trong các mẫu của lượt đo; đây là dung lượng trống quan sát được của môi trường này, không thay cho kiểm tra dung lượng trên máy nhóm khác.

### Ước lượng sơ bộ cho full dataset

Đây là phép ngoại suy tuyến tính từ 2.000.000 dòng lên 66.935.021 dòng (hệ số 33,47), dùng để lập kế hoạch chạy có giám sát; không phải cam kết dung lượng hay benchmark full. Hai file mẫu cân bằng một file mỗi schema group, trong khi dataset có tỷ lệ group khác; số file đầu ra, compression và spill cũng có thể đổi khi chạy đủ 67 file.

- Bronze dự kiến khoảng **3,42 GB**, Silver khoảng **3,42 GB**, tổng Parquet hai tầng khoảng **6,84 GB**.
- Peak filesystem delta ngoại suy từ lượt đo khoảng **10,97 GB (10,22 GiB)**, đã gồm output và phần staging/temp quan sát trong lượt đo. Để chừa headroom cho sai số và cấu trúc nhiều file hơn, chỉ bắt đầu full run khi filesystem chứa `SPARK_LOCAL_DIRS` còn ít nhất **20 GiB trống**; đặt ngưỡng dừng nếu dung lượng trống xuống dưới **8 GiB**.
- Runtime ngoại suy từ hai run đủ hai file là khoảng **42–50 phút**, chưa tính startup container. Thời gian thực tế có thể khác theo cache, tốc độ SSD và tỷ lệ schema group.
- Không ngoại suy RAM theo số dòng. Mức 2,02 GiB là peak lấy mẫu khi Docker có 5,787 GiB và Spark chạy `local[2]`, driver `1g`. Cấu hình này là ứng viên hợp lý để thử full trên máy 8 GB khi Kafka tắt, nhưng chưa được chứng minh an toàn cho full; dừng nếu container sát giới hạn RAM, hệ thống swap kéo dài hoặc job báo lỗi bộ nhớ.

Ở thời điểm bàn giao tuần 2, filesystem repo còn khoảng 940 GB trống, cao hơn ngưỡng disk dự kiến. Điều đó chỉ xác nhận disk capacity; RAM/runtime full vẫn cần chạy thực tế. Chưa đo Gold và chưa thu Spark UI task/shuffle/spill counters tại thời điểm đó.

### Cập nhật tuần 3 (17/12/2026)

Job Gold và số đo dev nằm trong [handoff tuần 3](batch_week3_handoff.md). Tại thời điểm handoff tuần 2, `src/batch/week2.py` đã có `--scope full` xử lý tuần tự 67 file; inventory/schema đã preflight đủ 67 file, và nhánh tuần tự đã pilot trên hai file đại diện (2.000.000 dòng). Sau đó Batch full hoàn tất ngày 18/12/2026; runtime và số NULL thực đo được lưu trong [manifest Batch full](../reports/week3/batch_full_manifest_run-20261218.json) và kết quả được tổng hợp ở handoff tuần 3.
