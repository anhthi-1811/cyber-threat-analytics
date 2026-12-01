# Báo cáo khảo sát dữ liệu BigFlow-NIDS V2

Báo cáo tổng hợp toàn bộ 17 mục đã thực hiện trong [notebook EDA](../../notebooks/batch/01_bigflow_eda.ipynb). Mục 1–8 khảo sát trọn một triệu dòng của `merged_part_0.parquet` trên Spark 3.5.3. Mục 9–16 mở rộng các phép phân tích lên 67 tệp với **66.935.021 dòng**, riêng mục 15 kiểm tra các tệp lưu hai cột tốc độ dưới dạng `bigint`. Mục 17 ghi quy tắc Silver rút ra từ các phép đo.

Nguồn là **BigFlow-NIDS V2**, DOI `10.17632/nv729tbdgz.2`. Phiên bản, dung lượng, số dòng và nhóm schema theo từng tệp có trong [manifest kiểm kê](../../data/batch/week1/dev-v1/manifest.json).

## Khảo sát một triệu dòng trên tệp mẫu

| Mục notebook | Kết quả |
| --- | --- |
| **1. Khả năng đọc và schema** | Spark đọc được 1.000.000 dòng và 55 cột. Cả 55 cột khai báo `nullable = true`. `Label` và hai timestamp là `long`, `Attack` là `string`. |
| **2. Phân bố nhãn** | `Label = 0` có 790.797 Benign. `Label = 1` có 209.203 dòng, gồm `DDoS` 46.832, `DoS` 16.989, `injection` 31.802 và `scanning` 113.580. Bảng đếm không có nhãn thiếu. |
| **3. NULL** | Cả 55 cột đều có 0 giá trị `NULL` trên tệp này. |
| **4. NaN và vô cực** | `L7_PROTO` có 0 `NaN`, 0 `+Infinity` và 0 `-Infinity`. |
| **5. Timestamp** | Cả hai cột có khoảng từ `1556028590632` đến `1556217811298` epoch ms. Có 0 flow kết thúc trước bắt đầu và 770.854 flow có hai mốc bằng nhau. |
| **6. Thời lượng** | Cả một triệu flow có thời lượng nguồn dương. Có 872.016 flow lệch đúng 1 ms so với `end - start`, gồm 770.854 flow có hai timestamp bằng nhau và 101.162 flow có hai timestamp khác nhau. |
| **7. Dòng trùng** | Đối chiếu đủ 55 cột cho kết quả 0 dòng dư do trùng hoàn toàn. |
| **8. Miền giá trị** | Có 0 port nguồn hoặc đích ngoài 0–65.535, 0 protocol ngoài 0–255 và 0 giá trị âm ở bốn cột byte/packet vào và ra. |

## Phân bố nhãn và thời gian trên 67 tệp

**9. Phân bố nhãn.** Có **36.596.560 Benign (54,68%)** và **30.338.461 Attack (45,32%)**. Cột `Attack` có 32 giá trị gồm Benign và 31 loại tấn công. Hai nhóm có nhiều flow tấn công nhất là `DDoS` (11.292.138) và `DoS` (8.243.626). Nhóm ít nhất là `Worms` (158). Khi đánh giá đa lớp, cần báo cáo macro-F1 và số mẫu từng lớp.

**10. Phân bố giữa các tệp.** Cả 67 tệp đều có hai nhãn nhị phân. Tỷ lệ Attack theo tệp thấp nhất **4,38%**, trung vị **42,28%** và cao nhất **99,98%**. `Worms` xuất hiện ở 13 tệp. Bốn loại chỉ xuất hiện ở 12 tệp là `DDOS_attack-LOIC-UDP`, `DoS_attacks-GoldenEye`, `DoS_attacks-SlowHTTPTest` và `injection`. Khi chia theo tệp, cần đối chiếu tỷ lệ nhãn và độ phủ loại ở cả hai tập.

**11. Khoảng thời gian giữa các tệp.** Khi sắp tệp theo timestamp bắt đầu nhỏ nhất, 66/67 tệp chồng lấn với ít nhất một tệp đứng trước. Có 0 tệp chỉ chạm ranh giới thời gian. Cách chia thử nghiệm vì vậy dùng thời điểm bắt đầu của từng flow.

**12. Phân bố khi chia theo thời gian.** Phân vị xấp xỉ 80% của `FLOW_START_MILLISECONDS` cho điểm cắt thử **`1556226571343` epoch ms**. Flow bắt đầu trước điểm cắt thuộc train, từ điểm cắt trở đi thuộc test.

| Tập | Benign | Attack | Tỷ lệ Attack |
| --- | ---: | ---: | ---: |
| Train | 30.510.634 | 23.016.435 | 43,0% |
| Test | 6.085.926 | 7.322.026 | 54,6% |

## Chất lượng và độ phủ trên toàn bộ dữ liệu

**13. Schema và Data Quality.** Hai cột `SRC_TO_DST_SECOND_BYTES` và `DST_TO_SRC_SECOND_BYTES` cùng là `bigint` ở 14 tệp và `double` ở 53 tệp. EDA đọc theo nhóm kiểu gốc, cast sang `double`, rồi gộp theo tên cột để kiểm tra. Hai tệp đại diện là `merged_part_0.parquet` (30.955.249 byte, `bigint`) và `merged_part_10.parquet` (63.244.684 byte, `double`), mỗi tệp một triệu dòng.

- Có **41.651.191** flow có thời lượng nguồn lệch đúng 1 ms so với hiệu hai timestamp. Chênh lệch lớn nhất là 1 ms.
- Có **1.174.598** flow thời lượng 0. Trong số đó, **723.823** flow có `+Infinity` ở cả hai chiều và **450.775** flow có `NULL` ở chiều nguồn → đích, `+Infinity` ở chiều đích → nguồn. Các trạng thái này đồng xuất hiện trong EDA. Công thức tính tốc độ của nguồn chưa được xác nhận.
- Tỷ lệ thời lượng 0 khác nhau theo loại, chẳng hạn **41,12% Reconnaissance**, **75,78% Generic** và **0,33% Benign**. Cả **1.174.598** flow thời lượng 0 nằm trong train tại điểm cắt thử. Kế hoạch giữ các flow này trong Silver và bỏ cờ thời lượng 0 khỏi bộ đặc trưng baseline.

**14. Độ phủ loại tấn công tại điểm cắt thử.** Có **25/31** loại chỉ ở train, **4/31** chỉ ở test và **2/31** ở cả hai. Hai loại chung là `Backdoor` và `DDoS`. Bốn loại chỉ có ở test là `mitm`, `password`, `ransomware` và `xss`. Khi đánh giá baseline nhị phân, cần báo cáo số mẫu và recall theo loại có mặt trong tập test, ghi riêng các loại chưa xuất hiện trong train và kiểm tra lại độ phủ sau khi chốt điểm cắt trên Silver.

**15. Độ chính xác khi chuyển kiểu.** Trên các tệp lưu dạng `bigint`, cả hai cột tốc độ có 0 giá trị ngoài khoảng số nguyên biểu diễn chính xác bằng `double`. Chuyển kiểu giữ được các giá trị nguyên đã kiểm tra và thống nhất schema với nhóm tệp chứa số thập phân.

**16. Trùng lặp toàn bộ.** Sau khi chuẩn hóa kiểu và so đủ 55 cột, có **64.475.595 dòng phân biệt** và **2.459.426 dòng dư** (3,67%). Cộng số dòng phân biệt của từng tệp cho **66.431.316 dòng**. Theo cách đối chiếu này, có **503.705 dòng dư trong cùng tệp** và **1.955.721 dòng dư giữa các tệp**. Loại trùng giảm 50% số dòng ở `DDOS_attack-LOIC-UDP`, `DoS_attacks-GoldenEye`, `DoS_attacks-Slowloris`, `FTP-BruteForce` và `SSH-Bruteforce`, đồng thời giảm 5,06% Benign. Vì vậy Silver giữ bản ghi trùng theo mặc định.

## Quy tắc Silver đề xuất và đối chiếu sau khi ghi

| Mục 17 trong notebook | Xử lý đề xuất | Kiểm tra trên dữ liệu toàn bộ |
| --- | --- | --- |
| Hai kiểu gốc ở hai cột tốc độ | Đọc theo nhóm schema gốc, cast sang `double` rồi gộp. | Đọc lại Parquet và kiểm tra cả hai cột là `double`. |
| Giá trị tốc độ không hữu hạn | Giữ flow thời lượng 0, chuyển `+Infinity` thành `NULL` và giữ `NULL` có sẵn. | Sau chuẩn hóa và trước khi tách quarantine, kỳ vọng mỗi cột có 1.174.598 giá trị `NULL` và 0 `+Infinity`. Đếm lại trên Silver sau cách ly. |
| Chênh lệch thời lượng 1 ms | Giữ `FLOW_DURATION_MILLISECONDS` theo nguồn. Chênh lệch 1 ms không kích hoạt cách ly. | Đối chiếu 41.651.191 dòng chênh lệch trước khi tách quarantine. |
| Trùng hoàn toàn trên 55 cột | Giữ các bản ghi. Thử loại trùng riêng khi chuẩn bị Detection. | Đối chiếu tổng đầu vào bằng Silver cộng quarantine. |

Bảng trên ghi các giá trị cần đối chiếu khi xử lý toàn bộ. Kết quả chạy Silver 20.000 dòng và đường dẫn mẫu nằm trong [tài liệu bàn giao](../../docs/batch_week1_handoff.md).

## Phụ lục số dòng theo từng giá trị Attack

| Giá trị Attack | Số dòng |
| --- | ---: |
| `Benign` | 36.596.560 |
| `DDoS` | 11.292.138 |
| `DoS` | 8.243.626 |
| `xss` | 2.834.435 |
| `Reconnaissance` | 1.712.206 |
| `password` | 1.594.777 |
| `scanning` | 1.358.977 |
| `DDOS_attack-HOIC` | 1.032.311 |
| `FTP-BruteForce` | 386.720 |
| `injection` | 381.777 |
| `DDoS_attacks-LOIC-HTTP` | 288.589 |
| `Backdoor` | 208.043 |
| `Bot` | 207.703 |
| `SSH-Bruteforce` | 188.474 |
| `Infilteration` | 188.152 |
| `DoS_attacks-SlowHTTPTest` | 105.550 |
| `DoS_attacks-Hulk` | 100.076 |
| `DoS_attacks-GoldenEye` | 61.300 |
| `Exploits` | 42.748 |
| `DoS_attacks-Slowloris` | 36.040 |
| `Fuzzers` | 33.816 |
| `Generic` | 19.651 |
| `mitm` | 6.013 |
| `ransomware` | 3.971 |
| `DDOS_attack-LOIC-UDP` | 3.450 |
| `Shellcode` | 2.381 |
| `Brute_Force_-Web` | 1.618 |
| `Theft` | 1.615 |
| `Analysis` | 1.226 |
| `Brute_Force_-XSS` | 480 |
| `SQL_Injection` | 440 |
| `Worms` | 158 |
