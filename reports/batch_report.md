# Báo cáo Batch: Bronze, Silver và Gold

## Phạm vi

Báo cáo tổng hợp số đo Batch hiện còn trong repo. Kết quả pilot và Gold dùng các input khác nhau, nên không xem thời gian giữa các dòng là benchmark đối đầu trực tiếp. Môi trường đã ghi nhận: Spark 3.5.3, `local[2]`, driver `1g`; Kafka tắt.

## Runtime đã đo

| Job / tầng | Input | Runtime (giây) | Ghi chú |
|---|---:|---:|---|
| Bronze (pilot full-path) | 2.000.000 flow, 2 file đại diện | 31,617 | Index `_source_row` và ghi Bronze tuần tự theo file |
| Silver + quarantine (pilot full-path) | 2.000.000 flow | 50,221 | Đọc Bronze đã persist, chuẩn hóa và ghi Silver/quarantine |
| Bronze → Silver + quarantine | 2.000.000 flow | 81,878 | Tổng pilot, từ manifest `full-pilot-two-files-v1` |
| Gold dev | 20.000 flow | 11,031 | Đọc/đếm Silver, tổng hợp, ghi và readback |
| Gold hai file | 2.000.000 flow | 14,338 | Run `gold-two-files-v1` |
| Gold full | 66.935.021 flow | 57,157 | Run `gold-full-20261218`; không gồm startup Spark/container |

Pilot Bronze/Silver ghi khoảng 204.365.120 bytes ở ba thư mục output (Bronze, Silver, quarantine). Gold full có 32 nhóm `label_summary`, 514 nhóm `flow_counts_by_hour` và 184.383 nhóm `protocol_port_summary`; tổng `flow_count` từng bảng là 66.935.021. Artifact và manifest Gold ở `data/gold/run_id=gold-full-20261218/`.

Nguồn runtime Bronze/Silver pilot là manifest `data/batch/week3/run_id=full-pilot-two-files-v1/manifest.json` trong workspace chạy pilot; thư mục run này chưa nằm trong Git. Runtime Gold dev và hai file được ghi trong [handoff tuần 3](../docs/batch_week3_handoff.md); Gold full lấy trực tiếp từ manifest artifact phía trên.

Full Raw → Bronze → Silver đã hoàn tất trên 67 file, tổng 66.935.021 dòng, quarantine 0 và output khoảng 6,2 GB. Manifest run full được lưu tại [`batch_full_manifest_run-20261218.json`](week3/batch_full_manifest_run-20261218.json). Runtime thực đo trong job là **1.522,638 giây** (25 phút 22,638 giây), gồm Bronze index/write 432,609 giây và Silver transform/write 1.089,818 giây; không gồm khởi động Spark/container. Không dùng ước lượng 42–50 phút từ handoff tuần 2 làm runtime thực tế.

## NULL ở hai cột tốc độ

Manifest full xác nhận **1.174.598 NULL ở mỗi cột** `SRC_TO_DST_SECOND_BYTES` và `DST_TO_SRC_SECOND_BYTES`, đúng số EDA dự kiến. EDA phân rã trạng thái nguồn thành 723.823 `+Infinity` ở cả hai chiều; thêm 450.775 NULL ở chiều nguồn → đích và `+Infinity` ở chiều đích → nguồn. Vì quarantine full bằng 0, count này được giữ trong Silver. Manifest hai file đại diện ghi 3.129 NULL mỗi cột; đây là input khác và không dùng để ngoại suy full.

## Spark UI và shuffle

Đã chạy Gold trên Silver hai file đại diện (2.000.000 flow), Spark 3.5.3, `local[2]`, driver `1g`. Bằng chứng lấy từ Spark UI REST API của app `gold-ui-review-20261227-02`; dữ liệu stage đầy đủ nằm trong [`gold_spark_ui_gold-ui-review-20261227-02.json`](week4/gold_spark_ui_gold-ui-review-20261227-02.json).

| Chỉ số | Kết quả |
|---|---:|
| Stages tổng / hoàn tất / skipped | 61 / 36 / 25 |
| Tasks ở stages hoàn tất | 56; cả 56 task hoàn tất |
| Tasks tối đa trong một stage hoàn tất | 3 |
| Input bytes cộng qua stages hoàn tất | 45.958.205 |
| Shuffle read bytes cộng qua stages hoàn tất | 5.590.879 |
| Shuffle write bytes cộng qua stages hoàn tất | 5.590.879 |
| Memory / disk spill | 0 / 0 bytes |

Đây là số cộng qua các stages hoàn tất của run 2 triệu flow; không đại diện cho Gold full 66.935.021 flow. Không cộng các stages `SKIPPED`. UI chạy trong container nhưng cổng forwarding của Codespace trả 502, nên đã lấy cùng các trường qua REST API nội bộ; không có ảnh UI đính kèm.

## Test Bronze → Silver và quarantine

`src/batch/tests/test_week2.py` dựng hai Parquet nhỏ với hai schema rate, chạy pipeline thật qua Bronze đã persist, rồi kiểm tra:

- Bronze = Silver + quarantine;
- rate columns được cast thành `double`, `+Infinity` thành NULL;
- `_source_file` và `_source_row` còn trong Silver;
- lỗi port và byte âm được đưa vào quarantine đúng mã lý do.

Chạy trong môi trường có PySpark, PyArrow và pytest:

```bash
python3 -m pytest src/batch/tests/test_week2.py -q
```

Test đã được thêm nhưng chưa chạy trong lượt cập nhật này.
