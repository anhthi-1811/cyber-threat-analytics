# Phần báo cáo: Detection, Airflow và Dashboard (Thành viên 3)

> Bản nháp để ghép vào báo cáo chung. Nguồn số liệu ghi dưới mỗi bảng.

## 1. Mục tiêu

- **Detection:** thử xem các luật ngưỡng đơn giản trên từng flow có tách được flow tấn công khỏi flow bình thường không, theo một quy trình đánh giá công bằng.
- **Airflow:** tự động chạy chuỗi Raw → Bronze → Silver → Gold và Detection bằng một DAG, có kiểm tra từng bước và biên bản cho mỗi lượt chạy.
- **Dashboard:** hiển thị kết quả của cả ba nhánh ở một nơi, luôn ghi rõ phạm vi dữ liệu.

## 2. Kiến trúc

```
Airflow DAG cta_batch_pipeline
  check_raw_inventory → bronze_silver_build → check_silver_ready ─┬─► detection  ─┬─► record_pipeline_run
                                                                  └─► gold_build ─┘
Dashboard (Streamlit, chỉ đọc)
  Gold ───────────────────► Traffic Overview, Attack Analytics
  Metrics, aggregates ────► Streaming Health, Attack Analytics
  Kết quả đánh giá rule ──► Detection
```

Streaming chạy thành query riêng, không nằm trong DAG.

## 3. Detection

### 3.1 Cách đánh giá

| Vấn đề | Cách giải quyết |
|---|---|
| Đơn vị đánh giá | Từng flow, nhị phân theo `Label`. Chấm điểm **sau khi flow kết thúc**, vì tổng byte, packet và thời lượng chỉ biết lúc đó |
| Tránh lộ đáp án | `Label`, `Attack`, địa chỉ IP và timestamp tuyệt đối không được dùng làm feature. Bảng alert không chứa nhãn thật |
| Chia tập | Theo thời gian. Mốc chia được suy ra chỉ từ timestamp rồi cố định trước khi thử luật |
| Sinh luật | Ngưỡng lấy từ phân vị trên Train, theo 3 giả thuyết: lưu lượng (H1), TCP SYN kết hợp phản hồi (H2), kích thước gói và bất đối xứng (H3). Tối đa 3 điều kiện mỗi luật |
| Tiêu chí chọn | FPR ≤ 1% và Recall ≥ 10% trên Validation; FPR ≤ 5% với mỗi file nguồn có từ 100 flow Benign. Khoá ngày 11/12/2026 **trước** khi chạy; không luật nào đạt thì báo kết quả âm |

Tiêu chí trên là mức tối thiểu nhóm tự đặt cho đồ án, không phải tiêu chuẩn triển khai thực tế.

### 3.2 Dữ liệu

Phạm vi: Silver của **2/67 file** (`merged_part_0`, `merged_part_10`), 2.000.000 flow.

| Tập | Thời gian (UTC) | Số flow | Attack |
|---|---|---|---|
| Train | trước 2019-04-24 03:33:10 | 1.599.999 | 167.763 (10,5%), 16 nhãn |
| Validation | từ mốc trên đến trước 2019-04-25 21:09:31 | 400.001 | 154.178 (38,5%), 4 nhãn |
| Test | từ 2019-04-25 21:09:31 | 0 trong 2 file này | không chấm |

Không có flow nào vắt qua mốc chia. Trong 154.178 flow Attack của Validation, 78.634 (51%) mang tên nhãn chưa có trong Train (`DDoS`, `injection`).

Nguồn: `notebooks/detection/split_v2.json`, `notebooks/detection/v2_select_20261211/report.json`.

### 3.3 Kết quả: không có luật nào đạt

Trong 48 ứng viên (46 luật và 2 mốc tham chiếu), **0 ứng viên đạt tiêu chí chính**, nên không chọn luật nào. Hai mức phụ được khai báo trước, chỉ để báo cáo:

| Mức | Số luật đạt | Luật tốt nhất | FPR | Recall | Precision | F1 |
|---|---|---|---|---|---|---|
| **Chính:** FPR ≤ 1%, Recall ≥ 10% | **0** | không có | | | | |
| Phụ 1: FPR ≤ 2%, Recall ≥ 10% | 4 | `longest_packet ≥ 424` và `response_ratio ≥ 0,882` | 1,92% | 14,8% | 82,9% | 25,1% |
| Phụ 2: FPR ≤ 1%, Recall ≥ 5% | 2 | `tcp_syn ≥ 1`, `response_ratio ≥ 0,789`, `in_bytes_per_packet ≥ 107,2` | 0,28% | 7,7% | 94,6% | 14,3% |

Confusion matrix trên Validation:

| Luật | TP | FP | FN | TN |
|---|---|---|---|---|
| Phụ 1 | 22.772 | 4.711 | 131.406 | 241.112 |
| Phụ 2 | 11.909 | 680 | 142.269 | 245.143 |

Recall theo từng nhãn có mặt trong Validation:

| Nhãn | Số flow | Có trong Train | Phụ 1 | Phụ 2 |
|---|---|---|---|---|
| `scanning` | 58.555 | Có | 0,1% | 0,3% |
| `DDoS` | 46.832 | Không | 3,5% | 2,5% |
| `injection` | 31.802 | Không | 66,2% | 33,1% |
| `DoS` | 16.989 | Có | 0,1% | 0,1% |

Nguồn: `notebooks/detection/v2_select_20261211/report.json` và `validation_results.csv`.

**Nhận xét**
- **Luật gần đạt nhất vẫn hụt:** luật có FPR thấp nhất trong số đạt Recall ≥ 10% có FPR 1,17% (Recall 14,0%). Nhóm không nới tiêu chí sau khi đã xem kết quả.
- **Luật hầu như không bắt được nhãn đã có trong Train:** `scanning` và `DoS` chỉ đạt 0,1–0,3%. Phần bắt được chủ yếu là `injection`, nên nới FPR lên 2% cũng không cho một detector đáng tin.
- **Precision cao không nên suy rộng:** Attack chiếm 38,5% Validation nhưng chỉ 10,5% Train. Ở tập có ít Attack hơn, cùng luật đó sẽ có Precision thấp hơn.
- **Không mở Test:** Test dùng để đánh giá luật đã chọn, mà ở đây không có luật nào được chọn.

Bản v1 trước đó (mẫu 100.000 dòng trên Raw) cũng cho kết quả âm: luật được chọn chỉ đạt Recall 0,05%. Nguyên nhân là tiêu chí khi đó không đặt Recall tối thiểu, nên v2 đã bổ sung.

## 4. Airflow

| Task | Việc làm |
|---|---|
| `check_raw_inventory` | Đọc footer Raw: đủ 67 file và 66.935.021 dòng |
| `bronze_silver_build` | Chạy job Batch Raw → Bronze → Silver + quarantine trong container Spark 3.5.3 |
| `check_silver_ready` | Silver phải đúng schema hợp đồng và có `_SUCCESS` |
| `gold_build` | Tạo 3 bảng Gold, đối chiếu tổng flow với Silver |
| `detection` | Chạy đường ống Detection, ghi predictions và alerts. Tự thử lại 1 lần, không ghi đè kết quả cũ |
| `record_pipeline_run` | Ghi biên bản: trạng thái từng task, số dòng từng tầng. Có task lỗi thì đánh dấu cả lượt là lỗi |

Task `detection` dùng **luật tham chiếu v1** để kiểm tra đường ống chạy thông. Alert sinh ra không phải cảnh báo có giá trị sử dụng.

Các lượt chạy thật, mỗi lượt 20.000 flow (10.000 dòng từ mỗi file):

| Ngày | Nơi chạy | Kết quả |
|---|---|---|
| 09/12/2026 | Máy cá nhân (Airflow 2.10.5, 8 GB RAM) | 17 giây. Bronze 20.000 = Silver 20.000 + quarantine 0. Detection chạy thành công; Gold được bỏ qua vì lúc đó chưa có job |
| 18/12/2026 | Codespaces (Thành viên 1 chạy) | Cả 6 task thành công, không task nào bị bỏ qua. Ba bảng Gold đều có tổng 20.000 flow |

Nguồn: `docs/batch_week3_handoff.md`; biên bản lượt 09/12 nằm trên máy cá nhân (`data/pipeline/runs/`, không đưa lên Git).

Lượt xử lý đủ 67 file được chạy bằng lệnh riêng ngoài DAG, vì cần nhiều đĩa hơn và thời gian dài hơn.

## 5. Dashboard

| Trang | Nội dung |
|---|---|
| Streaming Health | Throughput, latency, đối chiếu từng run, kết quả restart và nối về Silver |
| Traffic Overview | Tổng flow, tỷ lệ Benign/Attack, flow theo giờ, protocol và cổng đích |
| Attack Analytics | Phân bố loại tấn công theo **nhãn thật** của dataset |
| Detection | Kết quả âm của v2 và bản v1 lịch sử, kèm hạn chế |

Nguyên tắc thiết kế:
- **Không hiển thị số giả.** Nguồn thiếu, rỗng hoặc sai schema thì trang báo đúng tình trạng.
- **Tách nhãn thật khỏi dự đoán.** Hai loại nằm ở hai trang khác nhau.
- **Luôn ghi phạm vi.** Mặc định hiển thị run Gold đủ 67 file mới nhất; run một phần luôn kèm cảnh báo. Nhờ vậy chạy DAG thử nghiệm không làm thay đổi số trình bày.
- **Thời gian theo UTC**, kể cả trục biểu đồ. Dữ liệu gồm các đợt rời nhau (2015, 2018, 2019) nên biểu đồ theo giờ hiển thị từng đợt.

Đối chiếu Dashboard với Gold:

| Run Gold | Tổng flow | Benign | Attack | Trạng thái |
|---|---|---|---|---|
| Thử nghiệm (2 file, mỗi file 10.000 dòng) | 20.000 | 7.937 | 12.063 | Khớp |
| 2 file đầy đủ | 2.000.000 | 1.678.059 | 321.941 | Khớp |
| Đủ 67 file (`gold-full-20261218`) | 66.935.021 | 36.596.560 | 30.338.461 | Khớp. Dashboard chọn run này làm mặc định |

Hai dòng đầu dùng bảng Gold tính lại bằng PyArrow, độc lập với job Spark; số nhóm của cả ba bảng khớp với báo cáo của job Spark (3 / 4 / 1.601 và 19 / 223 / 101.842). Với run đủ 67 file, ba bảng Gold của Spark được đếm lại trực tiếp từ 67 file Raw bằng PyArrow (Silver full có 0 dòng quarantine nên cùng tập dòng): 32 / 514 / 184.383 nhóm, **không lệch nhóm nào**, kể cả giờ UTC.

## 6. Giới hạn và hướng phát triển

- **Detection mới thử trên 2/67 file**, 3 nhóm giả thuyết và tối đa 3 điều kiện mỗi luật. Kết quả âm không chứng minh mọi luật hay mọi phương pháp đều thất bại.
- **Validation chỉ gồm 4 nhãn của một file trong khoảng 2 ngày.** Kết quả không đại diện cho toàn dataset.
- **Không có đánh giá trên Test.** Trước khi có v2, nhóm đã xem một phần thống kê nhãn của vùng Test trong lúc khảo sát dữ liệu. Không dữ liệu Test nào được dùng để sinh ngưỡng hay chọn luật.
- **Nhãn có thể có nhiễu (giả thuyết, chưa xác minh):** nhiều flow Benign tháng 04/2019 chỉ có gói SYN và không có phản hồi, giống lưu lượng quét.
- **DAG chưa chạy đủ 67 file** và đang được kích hoạt thủ công.
- **Hướng tiếp theo:** gộp flow theo cửa sổ thời gian để phát hiện quét và DDoS, vốn khó thấy trên từng flow riêng lẻ; thử mô hình học máy với cùng quy trình chia tập; lấy mẫu Train và Validation từ nhiều file hơn.
