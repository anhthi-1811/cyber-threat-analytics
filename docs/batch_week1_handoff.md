# Bàn giao Batch tuần 1

## Rà soát EDA và kiểm kê nguồn

- [Báo cáo EDA BigFlow-NIDS V2](../reports/week1/batch_eda.md) tổng hợp đủ 17 mục, từ khảo sát tệp mẫu đến chất lượng, phân bố nhãn, chia theo thời gian và trùng lặp trên toàn bộ dữ liệu. [Notebook EDA](../notebooks/batch/01_bigflow_eda.ipynb) lưu các phép kiểm tra.
- [Manifest](../data/batch/week1/dev-v1/manifest.json) ghi phiên bản BigFlow-NIDS V2, DOI, đường dẫn tương đối, dung lượng, số dòng và nhóm schema của từng tệp. Đã đối chiếu **67 tệp, 66.935.021 dòng**.
- Spark đọc được hai tệp đại diện theo kiểu gốc. Hai cột tốc độ là `bigint` trong `merged_part_0.parquet` và `double` trong `merged_part_10.parquet`.

## Quy ước Silver đã thống nhất

| Hạng mục | Trạng thái | Quy ước |
| --- | --- | --- |
| Timestamp | Nhóm đã chốt | Dùng UTC. Silver giữ `FLOW_START_MILLISECONDS` và `FLOW_END_MILLISECONDS` ở dạng epoch mili-giây. Phiên Spark đặt múi giờ UTC. |
| Tên cột và nhãn | Thành viên 2 và 3 đã xác nhận schema | Giữ nguyên tên và thứ tự 55 cột nguồn. `Label` là `bigint` với `0` = Benign, `1` = Attack. `Attack` giữ chuỗi nguồn, kể cả chữ hoa và chữ thường. |
| Metadata | Đã áp dụng trên mẫu | Thêm `_source_file` kiểu `string`, chứa đường dẫn tương đối đến tệp nguồn. Không dùng `Label`, `Attack` hay `_source_file` làm đặc trưng Detection. |
| Chất lượng Silver | Thành viên 3 đã xác nhận | Chuẩn hóa hai cột tốc độ về `double`. Đổi `NaN` và vô cực ở các cột `double` thành `NULL`. Giữ thời lượng nguồn, flow thời lượng 0 và bản ghi trùng. |
| Quarantine | Thành viên 3 đã xác nhận | Cách ly nếu timestamp thiếu hoặc kết thúc trước bắt đầu, `Label` thiếu hoặc ngoài miền, `Attack` thiếu hoặc rỗng, port/protocol thiếu hoặc ngoài miền, hoặc byte/packet âm. Mỗi dòng cách ly một lần và lưu toàn bộ lý do trong `_error_reasons`. Các kiểm tra cấp flow khớp với Streaming khi dùng mã nhãn 0/1. Streaming kiểm tra thêm JSON và metadata bản tin. |
| Đường dẫn bàn giao | Thành viên 2 và 3 đã đọc mẫu | `data/batch/week1/dev-v1/` |

### Khóa nhóm Gold đã thống nhất với Thành viên 3

| Bảng | Khóa nhóm |
| --- | --- |
| `label_summary` | `Label`, `Attack` |
| `flow_counts_by_hour` | `hour_utc` (giờ UTC từ `FLOW_START_MILLISECONDS`), `Label` |
| `protocol_port_summary` | `PROTOCOL`, `L4_DST_PORT`, `Label` |

Mỗi bảng dùng `flow_count = count(*)`. Tổng `flow_count` của từng bảng cần khớp với số dòng Silver trong cùng phạm vi. Triển khai các bảng Gold theo kế hoạch tuần 3.

## Silver mẫu để bàn giao

| Tệp nguồn | Đầu vào mẫu | Silver | Quarantine |
| --- | ---: | ---: | ---: |
| `merged_part_0.parquet` | 10.000 | 10.000 | 0 |
| `merged_part_10.parquet` | 10.000 | 10.000 | 0 |
| Tổng | 20.000 | 20.000 | 0 |

- [Silver Parquet](../data/batch/week1/dev-v1/silver/) chứa **20.000 dòng** và **56 cột**. Spark đọc cả thư mục. Mẫu đã được đọc lại để kiểm tra schema và số dòng.
- [Manifest của mẫu](../data/batch/week1/dev-v1/manifest.json) ghi schema chi tiết, vị trí Silver và quarantine, số dòng theo tệp và số đếm theo nhãn. Mẫu có 7.937 Benign, 8.705 `DDOS_attack-HOIC` và 3.358 `scanning`.
- Nhánh `batch/week1-silver-handoff` đã chứa Silver và manifest. Manifest cũng mô tả đầu ra `quarantine/` do job tạo. Mẫu có 0 dòng cách ly, nên nhánh chỉ bàn giao dữ liệu Silver và manifest.
- Để kiểm tra trong phiên PySpark đang chạy từ thư mục gốc của repo, dùng lệnh sau. Kết quả mong đợi là 20.000 dòng và 56 cột. Thành viên 2 đã đối chiếu tên, thứ tự và kiểu của 55 cột nguồn với hợp đồng Streaming. Thành viên 3 đã đối chiếu mẫu với Raw và chạy thử Detection trên mẫu.

```python
silver = spark.read.parquet("data/batch/week1/dev-v1/silver")
print(silver.count(), len(silver.columns))
```

## Khóa nối giữa Silver và Streaming

- Thành viên 2 xác nhận tra được `_event_id` qua tập replay để lấy khóa `(tên tệp Raw, _source_row)`. Khi nối, lấy tên tệp từ đường dẫn tương đối `_source_file` của Silver để so với tên tệp trong replay. Xem [hợp đồng Streaming, mục 4](streaming_contract_v1.md).
- Trong tuần 2, Batch sẽ kiểm chứng cách giữ `_source_row` là vị trí dòng gốc tính từ 0 trong từng tệp Raw, trước khi lấy mẫu hoặc lọc, trên hai tệp đại diện. Silver `dev-v1` hiện có `_source_file`. Khi Silver tuần 2 có `_source_row`, Thành viên 2 dự kiến tạo lại tập replay từ Silver.
- Theo xác nhận của Thành viên 2, run mẫu cho Dashboard nằm trên `main` tại `data/streaming/runs/run-20261130-082237/`, gồm `metrics/`, `aggregates/`, `metrics_summary.json` và `run.json`. Schema aggregates v1 đã chốt ở mục 5.4 của hợp đồng Streaming.

## Giao diện job Batch cho Airflow tuần 2

- Job dự kiến chạy trong image Jupyter Spark 3.5.3, nhận `--input`, `--output` và `--run-id`. Khi ghi đủ đầu ra của run, job tạo `_SUCCESS` và trả mã thoát 0. Khi lỗi, job trả mã thoát khác 0.
- Sau khi chạy thử Bronze → Silver trên dev, Batch gửi Thành viên 3 lệnh chạy, đường dẫn đầu vào và đầu ra, số dòng đối chiếu, số `NaN` và vô cực đã xử lý theo cột, cùng kết quả kiểm thử quarantine.

## Môi trường cho phép đo tuần 2

| Hạng mục | Ghi nhận |
| --- | --- |
| RAM WSL | `.wslconfig` đặt `memory=6GB`. WSL báo khoảng **5,8 GiB RAM tổng** và **2,0 GiB swap**. |
| RAM Docker | Chưa đo được trong phiên này vì WSL chưa truy cập được Docker Desktop. Ghi RAM Docker báo khi chạy phép đo tuần 2. |
| Đĩa trống | Khoảng **943 GiB** trên filesystem chứa repo khi kiểm tra ngày 01/12/2026. |
| Spark cho tuần 2 | Image Jupyter trong repo khai báo **Spark 3.5.3**, Java 17, Scala 2.12. Cấu hình đo đề xuất là `local[2]`, driver `1g`, múi giờ `UTC`. Ghi lại cấu hình thực tế khi chạy. |
| Spark đã dùng cho mẫu | Chạy thành công bằng **Spark 3.5.7 local trên WSL**. |

## Tạo lại mẫu tuần 1 khi cần

Thành viên dùng mẫu bàn giao có thể đọc trực tiếp Parquet. Lệnh dưới đây dùng để tạo lại mẫu từ thư mục gốc của repo với Java 17 và PySpark 3.5.x.

```bash
PYSPARK_PYTHON="$(command -v python)" SPARK_LOCAL_IP=127.0.0.1 \
  PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell' \
  python -m src.batch.week1 --output-dir data/batch/week1/dev-rebuild
```

`--source-dir` mặc định là `data/raw/bigflow`. `--output-dir` mặc định là `data/batch/week1/dev-v1`. Chọn một đường dẫn đầu ra mới khi chạy lại để giữ phiên bản mẫu đã bàn giao.
