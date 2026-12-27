# Báo cáo Batch: Bronze, Silver và Gold

## Phạm vi

Báo cáo tổng hợp số đo Batch hiện còn trong repo. Benchmark Bronze/Silver được lặp hai lần trên cùng input 2.000.000 flow; Gold có hai lần đo trên cùng Silver đó. Kết quả Gold full là phạm vi riêng 66.935.021 flow. Môi trường đã ghi nhận: Spark 3.5.3, `local[2]`, driver `1g`; Kafka tắt.

## Runtime đã đo

| Input / run | Bronze (giây) | Silver + quarantine (giây) | Gold (giây) | Output Bronze / Silver / quarantine (bytes) |
|---|---:|---:|---:|---:|
| 2.000.000 flow, `two-files-bronze-readback-v1` | 41,039 | 48,771 | — | 102.189.379 / 102.164.649 / 6.102 |
| 2.000.000 flow, `two-files-bronze-readback-rerun-v1` | 30,450 | 45,314 | — | 102.190.711 / 102.164.649 / 6.102 |
| 2.000.000 flow, Gold `gold-two-files-v1` | — | — | 14,338 | — |
| 2.000.000 flow, Gold `gold-two-files-timing-v1` | — | — | 19,003 | — |
| 20.000 flow, Gold `gold-dev-v1` | — | — | 11,031 | — |
| 66.935.021 flow, Gold `gold-full-20261218` | — | — | 57,157 | — |

Hai run Bronze/Silver lặp lại trên cùng input; runtime tổng lần lượt **89,816 giây** và **75,766 giây**. Số đo từng tầng và output size lấy từ `reports/week2/batch_resource_two_files_full.json`. Hai run Gold 2 triệu cũng dùng cùng Silver; lần đo chi tiết `gold-two-files-timing-v1` ghi input read/count 6,816 giây và tổng job 19,003 giây. Runtime Gold dev và full được ghi trong [handoff tuần 3](../docs/batch_week3_handoff.md) và Gold manifest. Gold full có 32 nhóm `label_summary`, 514 nhóm `flow_counts_by_hour`, 184.383 nhóm `protocol_port_summary`; tổng `flow_count` từng bảng là 66.935.021. Artifact và manifest Gold ở `data/gold/run_id=gold-full-20261218/`.

Pilot tuần 3 `full-pilot-two-files-v1` cũng đo 31,617 giây Bronze và 50,221 giây Silver/quarantine (81,878 giây tổng), nhưng dùng nhánh chạy full tuần tự theo file nên được giữ riêng, không trộn với hai lần đo dev phía trên.

Full Raw → Bronze → Silver đã hoàn tất trên 67 file, tổng 66.935.021 dòng, quarantine 0 và output 6.585.206.756 bytes (khoảng **6,13 GiB / 6,59 GB**). Manifest run full được lưu tại [`batch_full_manifest_run-20261218.json`](week3/batch_full_manifest_run-20261218.json). Runtime thực đo trong job là **1.522,638 giây** (25 phút 22,638 giây), gồm Bronze index/write 432,609 giây và Silver transform/write 1.089,818 giây; không gồm khởi động Spark/container. Không dùng ước lượng 42–50 phút từ handoff tuần 2 làm runtime thực tế.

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

Đã chạy trong container Codespace `cta-jupyter` sau khi rebuild image với PySpark 3.5.3, PyArrow và pytest:

```bash
docker exec cta-jupyter bash -lc 'cd /home/jovyan/work && python -m pytest src/batch/tests/test_week2.py -q -rs'
```

Kết quả ngày 27/12/2026: **1 passed in 22.05s**; test không bị skip.
