# Bàn giao Batch tuần 2 — dev hai file đại diện

## Phạm vi

Job tuần 2 được chạy trên toàn bộ `merged_part_0.parquet` và `merged_part_10.parquet` (1.000.000 dòng mỗi file). Đây là dev theo kế hoạch, chưa phải Batch full 67 file.

- Raw: `data/raw/bigflow/BigFlow-NIDS-V2-Merged-Parquet/BigFlow-NIDS-V2-Merged-Parquet/`
- Full-run Silver (local, không commit): `data/batch/week2/run_id=two-files-bronze-readback-v1/silver/`
- Full-run Bronze (local, không commit): `data/batch/week2/run_id=two-files-bronze-readback-v1/bronze/`
- Full-run quarantine (local, không commit): `data/batch/week2/run_id=two-files-bronze-readback-v1/quarantine/`
- Full-run manifest (local, không commit): `data/batch/week2/run_id=two-files-bronze-readback-v1/manifest.json`
- Fixture chia sẻ trên branch: `data/batch/week2/dev-v2/` (10.000 dòng/file, gồm Bronze, Silver, quarantine và manifest).
- Bằng chứng tài nguyên: `reports/week2/batch_resource_two_files_full.json`

Fixture `dev-v2` được đưa lên Git để các thành viên có thể clone và kiểm tra schema/lineage mà không cần tải full-run output. Raw và full-run output vẫn nằm local theo quy ước repo.

## Quy tắc và đối chiếu

- Bronze giữ hai nhóm schema nguồn riêng: `merged_part_0` có hai rate columns kiểu `bigint`; `merged_part_10` có hai rate columns kiểu `double`. Bronze lưu `_source_file`, `_source_row`, `_run_id` và `_ingest_ts_utc`.
- `_source_row` được đánh số tuần tự từ 0 bằng PyArrow `iter_batches` trước khi lọc, cùng định nghĩa/đọc thứ tự với replay notebook. Các vị trí lấy mẫu đầu, giữa và cuối mỗi file đã khớp Raw với Silver.
- Silver đọc Parquet đã ghi ở Bronze, cast hai rate columns sang `double`, chuẩn hóa NaN/vô cực thành NULL, giữ duration nguồn và duplicates, rồi áp dụng quy tắc quarantine đã thống nhất.
- Hai run đầy đủ đều có 2.000.000 Bronze rows, 2.000.000 Silver rows, 0 quarantine rows. Mỗi file thỏa `Bronze = Silver + Quarantine`.
- Sau chuẩn hóa, mỗi rate column có 3.129 NULL trên phạm vi hai file. Tám ca quarantine tổng hợp đã khớp mã lý do dự kiến; dữ liệu thật của hai file không có dòng bị quarantine.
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
  --output data/batch/week2/run_id=two-files-bronze-readback-v1 \
  --run-id two-files-bronze-readback-v1
```

Job từ chối output đã tồn tại, yêu cầu output theo `run_id=<id>`, ghi manifest và `_SUCCESS` khi hoàn tất. Dùng `run_id` mới cho rerun.

## Giới hạn và bước tiếp

Peak RAM/disk trong JSON là giá trị lấy mẫu khi chạy; khoảng lấy mẫu tối đa 6 giây nên không bảo đảm bắt mọi đỉnh ngắn. Spark local/spill dir được đặt trên filesystem repo để disk polling bao gồm vùng đó. Docker được cấp khoảng 5,787 GiB; peak container quan sát được trong run đo là 2,02 GiB. WSL filesystem còn tối thiểu khoảng 1.009.234.751.488 byte trong các mẫu của lượt đo; đây là dung lượng trống quan sát được của môi trường này, không thay cho kiểm tra dung lượng trên máy nhóm khác.

Chưa đo Gold vì job Gold chưa có. Chưa có Spark UI task/shuffle/spill counters. Hai-file result chưa đủ để khẳng định full 67 file chạy được trên máy 8 GB; trước full run cần xem lại dung lượng WSL/Docker thực tế và chạy có giám sát theo từng chặng.
