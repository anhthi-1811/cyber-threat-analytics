# Detection: mục tiêu, phương pháp và giới hạn

Người phụ trách: Thành viên 3 · Trạng thái: **POC trên Raw đã đóng; baseline v1 cho kết quả âm (lưu lịch sử); v2 trên Silver dev cũng cho kết quả âm, không chọn rule (§5.3, D16); Test đã chấm một lần cho 2 rule mức phụ, kết luận âm không đổi (§5.4, D18)** · Cập nhật: 2026-12-27

Ký hiệu: **[F]** đã kiểm chứng từ repo/dữ liệu · **[A]** giả định cần kiểm chứng · **[P]** đề xuất chờ nhóm chốt.

## 1. Mục tiêu
- Dựng **rule-based baseline** phát hiện flow tấn công ở **cấp flow**, bài toán **nhị phân** (`Label` 0/1), có thể kiểm chứng bằng nhãn thật.
- **After-flow scoring:** chấm điểm sau khi flow đã được quan sát đầy đủ (cần tổng byte/packet/duration). Đây **không** phải detector real-time ở đầu flow.
- Đầu vào chính thức: **Silver** (`data/silver/network_flows_clean/`, chờ TV1). Raw chỉ dùng cho POC EDA.
- Đầu ra: bảng alert (xem `INTEGRATION_CONTRACTS.md` mục 3.1) và bảng metric đánh giá.
- Ngoài phạm vi 4 tuần: Spark MLlib, multi-class. Không đổi dữ liệu bằng dedup; chỉ chạy dedup như **phép kiểm tra độ nhạy** của metric (mục 6).

## 2. Ranh giới dữ liệu và chống leakage
1. **Ground truth tách khỏi alert.** `Label`, `Attack` chỉ dùng để đánh giá. Không xuất hiện trong logic dự đoán, không nằm trong bảng alert.
2. **Feature theo allowlist** (mục 4), không tự động lấy mọi cột số, vì Label, timestamp và ID cũng là số.
3. **Tách test trước khi profiling.** Không xem feature, nhãn hay phân bố của test cho tới khi config detector đã đóng băng.
4. **Chọn ngưỡng trên validation**, rồi cố định trước khi chạy test. Không dùng test để chỉnh luật hay chọn điểm cắt thuận lợi.
5. **Purge theo END:** flow bắt đầu trước ranh giới nhưng kết thúc tại hoặc sau ranh giới bị loại khỏi phía trước, vì tại thời điểm cắt flow chưa được quan sát đầy đủ.
6. Exact observation trùng giữa tập có thể gây leakage nếu là cùng sự kiện bị sao chép. Vector hành vi lặp hoặc khác nhãn không tự chứng minh leakage/nhãn sai; không tự dedup/group split theo common vector. Audit chỉ kiểm tra Train/Validation; chưa mở Test.
   - [F] EDA Batch trên toàn bộ dữ liệu (`reports/week1/batch_eda.md` mục 16): so đủ 55 cột có **2.459.426 dòng dư (3,67%)**, trong đó **1.955.721 dòng dư nằm giữa các file**; loại trùng giảm 50% số dòng ở 5 loại tấn công và 5,06% Benign. Silver giữ bản ghi trùng; việc thử loại trùng được giao cho Detection.
   - [P] v2 đếm số vector trùng hoàn toàn giữa phần phát triển và Test (chỉ đếm, không xem nhãn Test trước khi đóng băng), và báo thêm metric trên bản đã bỏ trùng.
7. Holdout không hoàn toàn "sạch": EDA toàn bộ trong kế hoạch đã thống kê nhãn ở vùng test. Báo cáo cuối phải nêu điều này.

## 3. Thiết kế chia tập
| Tập | Định nghĩa | Nguồn |
|---|---|---|
| Test | `FLOW_START_MILLISECONDS ≥ 1556226571343` (2019-04-25 21:09:31 UTC) | [F] điểm cắt trong kế hoạch; là phương án đánh giá, không phải ngưỡng detection |
| Vùng phát triển | START < cutoff **và** END < cutoff | [F] notebook 00 |
| Validation v1 | Mốc 80% START được suy ra từ mẫu lịch sử, nay cố định `1556083366577` (2019-04-24 05:22:46.577 UTC) | [F] `notebooks/detection/split_v1.json`; không suy ra lại để thay split |
| Train | trước mốc validation, END < mốc validation | [F] notebook 00 |
| **Validation v2 (đóng băng 09/12/2026)** | START ≥ `1556076790373` (2019-04-24 03:33:10.373 UTC), END < test cutoff; Train v2 = START và END trước mốc này | [F] `notebooks/detection/split_v2.json` (D15), từ Silver tuần 2 (`merged_part_0` + `merged_part_10`): Train 1.599.999, Validation 400.001 (chỉ `merged_part_0`), Test 0, purge 0. Validation 38,5% Attack, 4 exact label (`scanning`, `DDoS`, `injection`, `DoS`); 51% Attack validation là exact label không có trong Train (D15, 10/12) |

Không chia ngẫu nhiên và không chia theo file: [F] khoảng thời gian của 66/67 file chồng lấn, và tỷ lệ Attack theo file dao động từ 4,38% đến 99,98% (kế hoạch).

**Rủi ro chính, cần kiểm chứng [A]:** tên các loại tấn công gợi ý BigFlow gộp nhiều dataset NIDS gốc thuộc các giai đoạn khác nhau (2015 / 2018-02→03 / 2019-04). Nếu đúng, chia theo thời gian ≈ chia theo dataset nguồn:
- [F] Theo kế hoạch, tại điểm cắt: 25/31 loại chỉ có ở train, 4/31 chỉ có ở test, 2/31 có ở cả hai. Test chứa 6 loại: Backdoor, DDoS, mitm, password, ransomware, xss; 4 loại cuối chưa xuất hiện ở train.
- [F] EDA Batch dùng **cùng điểm cắt** `1556226571343` (mục 12): Train 30.510.634 Benign / 23.016.435 Attack (43,0%), Test 6.085.926 Benign / 7.322.026 Attack (54,6%).
- [F] Tính từ phụ lục EDA Batch: 4 loại chỉ có ở test (xss 2.834.435, password 1.594.777, mitm 6.013, ransomware 3.971) cộng lại 4.439.196 / 7.322.026, tức **khoảng 60,6% flow Attack của Test là loại chưa có ở train**. Recall nhị phân trên Test vì vậy chủ yếu đo khả năng bắt loại mới; phải báo cùng Recall theo loại.
- [F] Ở quy mô Test, FPR 1% tương ứng khoảng 60.900 alert nhầm (1% × 6.085.926 Benign).
- [F] Trên mẫu POC, validation nằm hoàn toàn trong 2019-04-24..25, tức một giai đoạn duy nhất.
- Diễn giải cần thu hẹp: có nguy cơ confounding theo giai đoạn/nguồn; file và tháng chưa chứng minh benchmark provenance. Không khẳng định Test đo generalization giữa dataset hoặc Validation khớp đúng một nguồn khi chưa truy vết được. Xem notebook EDA mục 9–14; D8 vẫn là đề xuất chưa áp dụng.

## 4. Feature
### 4.1 Ứng viên được phép nghiên cứu ([F] notebook 00, trạng thái `research_only`)
- Volume: `IN_BYTES`, `OUT_BYTES`, `IN_PKTS`, `OUT_PKTS`, `FLOW_DURATION_MILLISECONDS`
- Kích thước gói: `LONGEST_FLOW_PKT`, `SHORTEST_FLOW_PKT`, `MIN_IP_PKT_LEN`, `MAX_IP_PKT_LEN`, `NUM_PKTS_*_BYTES` (5 cột)
- TCP: `RETRANSMITTED_IN_PKTS`, `RETRANSMITTED_OUT_PKTS`, `TCP_WIN_MAX_IN`, `TCP_WIN_MAX_OUT`, `TCP_FLAGS`, `CLIENT_TCP_FLAGS`, `SERVER_TCP_FLAGS` (bitmask: FIN=1, SYN=2, RST=4, ACK=16; chỉ giải mã khi `PROTOCOL=6`)
- Phân loại: `PROTOCOL`, `L4_DST_PORT` (biến phân loại, không coi là liên tục)
- Dẫn xuất nghiên cứu: `total_bytes`, `total_packets`, `in_bytes_per_packet`, `out_to_in_packet_ratio` (mẫu số 0 → NaN)

### 4.2 Loại khỏi logic dự đoán
| Cột | Lý do |
|---|---|
| `Label`, `Attack` | Ground truth |
| `IPV4_SRC_ADDR`, `IPV4_DST_ADDR` | Dễ ghi nhớ máy trong kịch bản thu thập; chỉ dùng truy vết |
| `FLOW_START/END_MILLISECONDS` | Timestamp tuyệt đối mã hoá giai đoạn và nguồn |
| Mọi cột `_*` (`_event_id`, `_source_file`, `_run_id`, Kafka metadata…) | Metadata truy vết |
| `*_IAT_*`, `*_AVG_THROUGHPUT`, `*_SECOND_BYTES` | Chưa xác minh đơn vị/công thức; có NULL/+Infinity |

### 4.3 Cảnh báo về shortcut
- Port/protocol/TTL/TCP window có thể mã hoá **môi trường thu thập** thay vì hành vi tấn công. Ví dụ [F]: trên train POC, `L4_DST_PORT=80` có 7.028 Attack so với 2.023 Benign.
- [F] Toàn bộ 1.174.598 flow duration=0 nằm ở train (kế hoạch), nên **không dựa vào cờ duration=0**. Theo EDA Batch mục 13, tỷ lệ duration=0 rất khác theo loại: 75,78% Generic, 41,12% Reconnaissance, 0,33% Benign. Điều kiện kiểu "duration rất ngắn" cũng phải kiểm tra theo file/loại trước khi dùng.
- NULL/Infinity có thể phản ánh công cụ thu thập, không mặc định là dấu hiệu tấn công.
- Mọi luật phải được phân tích tách theo file/nguồn để phát hiện source bias.

## 5. H1–H3 sau audit: giả thuyết, không phải luật được xác nhận
| # | Phạm vi nghiên cứu | Bằng chứng và giới hạn |
|---|---|---|
| H1 | Volume/packet/duration theo từng attack/context | Median pooled khác nhau nhưng duration AUC đổi hướng theo file/tháng/protocol; bỏ giả định duration ngắn |
| H2 | TCP flags kết hợp response trong context | 11.497/29.421 Benign TCP là SYN-only, tất cả không có OUT_PKTS; standalone SYN/no-response chưa đủ. Xem rủi ro nhãn ở 5.1 |
| H3 | Packet size và bất đối xứng | LONGEST_FLOW_PKT = MAX_IP_PKT_LEN trên 49.239 Train; không xem là hai tín hiệu độc lập; packet nhỏ chưa được xác nhận |

### 5.1 Rủi ro chất lượng nhãn: SYN-only Benign [A], chưa xác minh
- [F] Trong các file giai đoạn 2019-04 của Train, khoảng 64% Benign TCP là SYN-only (part_0: 5.029/7.821; part_39: 5.048/7.826): 1 gói, khoảng 44 byte, không phản hồi. 10.590/11.497 Benign SYN-only của Train nằm trong 2019-04.
- [F] Cổng đích phổ biến nhất của nhóm này: 23, 443, 3128, 22, 8545, 80, 1322, 5555, 8888, 5080; trong top 15 còn 81, 2323, 8080.
- [A] Giả thuyết: một phần "Benign" có thể là lưu lượng quét nền không được gán nhãn (label noise). Cũng có thể là kết nối thất bại hợp lệ. **Chưa xác minh**; không sửa nhãn, không loại dòng.
- Hệ quả nếu đúng: FPR/precision đo trên giai đoạn 2019-04 (chứa toàn bộ Validation v1 và Test) có trần do nhãn. Báo cáo cuối phải nêu đây là giới hạn.

### 5.2 Baseline v1: kết quả âm, không phù hợp triển khai
- [F] 57 cấu hình (trivial, single-feature, AND 2–3 điều kiện) chọn trên Validation v1 với FPR ≤1% và FPR ≤5% mỗi file đủ Benign. 15 cấu hình đạt cap; 14 trong số đó có 0 TP.
- [F] Rule được chọn `total_bytes ≥ 30.691,78`: TP=3, FN=6.233, FP=18, TN=6.057 → Recall 0,05%, FPR 0,30%. Trên thực tế tương đương Always Benign. Nguyên nhân trực tiếp: tiêu chí chọn chỉ yêu cầu TP>0, không có Recall tối thiểu.
- [F] Rule AND bytes/packet + IN_PKTS + SYN: Precision 90,1%, Recall 10,4% nhưng FPR 1,17% > cap, nên bị loại. Chỉ là hướng tham khảo, đã nhìn trên Validation v1.
- Kết luận: **không có detector v1 dùng được.** Đây là kết quả âm của một grid hữu hạn trên mẫu POC, không chứng minh mọi per-flow rule đều thất bại và không đủ lý do chuyển sang ML. Không chạy lại hay chọn thêm threshold trên Validation v1.

### 5.3 Detection v2: kết quả âm ở mức chính (11/12/2026)
- [F] Chạy `select` **một lần** (`data/detection/v2/v2-select-20261211/`), tiêu chí đã khoá ở commit `11cb7e4` (protocol sha256 `93e918b1…`), split `split_v2.json`, Silver `two-files-handoff-v2` (2/67 file). 48 ứng viên (H1 10, H2 13, H3 23, 2 tham chiếu). Không đọc dòng Test (2 file này không có dòng Test).
- [F] **Mức chính (FPR ≤ 1%, Recall ≥ 10%): 0 ứng viên đạt → kết quả âm, không có rule được chọn.**
- [F] Mức phụ (chỉ báo cáo):

  | Mức | Rule tốt nhất | FPR | Recall | Precision |
  |---|---|---|---|---|
  | Phụ 1 (FPR ≤ 2%) | H3: `longest_packet ≥ 424` và `response_ratio ≥ 0,882` | 1,92% | 14,8% | 82,9% |
  | Phụ 2 (Recall ≥ 5%) | H2: `tcp_syn ≥ 1`, `response_ratio ≥ 0,789`, `in_bytes_per_packet ≥ 107,2` | 0,28% | 7,7% | 94,6% |

- [F] Đường đánh đổi: Recall cao nhất khi FPR ≤ 1% là 7,7%; FPR thấp nhất khi Recall ≥ 10% là 1,17% (H3, Recall 14,0%). Khoảng cách tới mức chính nhỏ nhưng **không nới tiêu chí** (D13).
- [F] Recall gần như chỉ đến từ exact label **chưa có trong Train**: rule Phụ 1 bắt 66% `injection`, 3,5% `DDoS`, nhưng chỉ 0,1% `scanning` và 0,1% `DoS` (hai nhãn có trong Train). Recall trên nhãn đã thấy: 0,10% (Phụ 1), 0,28% (Phụ 2).
- Diễn giải: rule ngưỡng chọn từ Train không bắt được nhãn đã học (`scanning`, `DoS`) ở giai đoạn 04/2019; phần bắt được là `injection`, tức trùng hợp với giả thuyết H2/H3 hơn là học từ Train. Precision cao (83–95%) chịu ảnh hưởng class prevalence shift (Validation 38,5% Attack), không suy ra cho Test.
- Kết luận: **không có detector v2 đạt tiêu chí của đồ án trên Silver dev.** Theo D13 không fallback, không tạo v3/v4; chuyển trọng tâm sang tích hợp. Test vẫn đóng (không có rule để đánh giá).

### 5.4 Chấm Test một lần cho 2 rule mức phụ (27/12/2026, D18)
- [F] Ghi D18 và commit (`0468e8f`) **trước** khi đọc dòng Test. Lệnh `evaluate-test` lấy đúng 2 rule mức phụ từ `report.json`, kiểm sha256 protocol và split khớp lượt `select`, từ chối chạy lần hai. Kết quả: `data/detection/v2-test/v2-test-20261227/`, bản sao `notebooks/detection/v2_test_20261227/`.
- [F] Test đọc từ **Raw** (Silver full không có trên máy TV3). Trước đó lệnh so Raw với Silver tuần 2 trên 2.000.000 dòng (tên file + `_source_row`): 13 cột đọc, 11 feature, dự đoán 2 rule giống **từng dòng** (PASS). Silver full có 0 quarantine.
- [F] Test: 13.407.952 flow từ 26 file; 6.085.926 Benign / 7.322.026 Attack (54,6%), **khớp đúng** số EDA Batch tại cùng điểm cắt (§3). 6 nhãn; chỉ `Backdoor` có trong Train.

  | Rule | Validation: FPR / Recall / Precision | Test: FPR / Recall / Precision | FPR file tệ nhất (Test) | Đạt mức của nó trên Test |
  |---|---|---|---|---|
  | Phụ 1 (H3) | 1,92% / 14,8% / 82,9% | **3,36% / 16,5% / 85,5%** | 6,6% | không |
  | Phụ 2 (H2) | 0,28% / 7,7% / 94,6% | **0,97% / 8,4% / 91,3%** | 2,2% | có |

- [F] Recall theo nhãn trên Test (Phụ 1 / Phụ 2): `password` 49,0% / 0,07%; `xss` 9,0% / 15,7%; `DDoS` 6,3% / 6,3%; `mitm` 3,8% / 2,6%; `ransomware` 5,2% / 2,0%; `Backdoor` (có trong Train) 0,07% / 0,04%.
- Diễn giải: Recall giữ được so với Validation, FPR tăng (1,75 lần và 3,5 lần). Phần bắt được vẫn là loại chưa học, chủ yếu tấn công web (`password`, `xss`, như `injection` ở Validation); nhãn đã học (`Backdoor`) gần như không bắt. Củng cố kết luận §5.3: rule không học được từ Train.
- Kết luận: **D16 không đổi** (âm ở mức chính). Phụ 2 đạt mức phụ của nó trên Test nhưng Recall 8,4% < 10% của mức chính, và theo D18 Test không dùng để nâng rule.

## 6. Giao thức đánh giá (theo kế hoạch)
- Confusion matrix, Precision, Recall, F1, **FPR trên Benign**. PR-AUC chỉ khi baseline có score phù hợp.
- **Recall theo từng loại tấn công thực sự có mặt trong test**, kèm số mẫu. Đánh dấu các loại chưa thấy ở train. Không gán recall=0 cho loại không có mẫu.
- Bảng metric ghi rõ: dùng Silver full hay tập dự phòng, điểm cắt, độ phủ nhãn mỗi phía, số mẫu theo nhãn, số flow bị purge.
- Precision phụ thuộc tỷ lệ Attack của tập; mẫu chọn theo file không có tỷ lệ đại diện, nên không suy rộng precision trên mẫu.
- [P] Kiểm tra độ nhạy với trùng lặp: báo metric trên dữ liệu gốc (giữ trùng) và trên bản bỏ trùng 55 cột; nếu chênh lớn thì nêu trong giới hạn.

## 7. Hiện trạng EDA (POC trên Raw)
Nguồn: `notebooks/detection/00_raw_detection_eda.ipynb` (output đã thực thi), `01_detection_baseline.ipynb` và `baseline_config.json` (v1 lịch sử). EDA chỉ chẩn đoán Train; metric Detection cũ là tuning-validation trên mẫu, không phải Test/generalization. Xem mục 12–14 của EDA để đối chiếu history, protocol v2 đề xuất và quyết định kỹ thuật.

Tái lập (D10): tham số sampling/split v1 nằm trong `split_v1.json` (trích từ `baseline_config.json`, sha256 `56062f6e…`). Notebook 00 và 01 cùng đọc file này; không notebook nào kiểm tra hash file `.ipynb` của notebook kia. Notebook 01 chỉ chạy lại khi đặt `CTA_REPRODUCE_BASELINE_V1=1` và không ghi đè `baseline_config.json`.

## 8. Phụ thuộc còn mở
Silver (C1), ID flow ổn định (C2), entry point Spark cho Airflow (C4): xem `INTEGRATION_CONTRACTS.md`.

## 9. Protocol và quyết định sau correction [P]
- V1 giữ nguyên config/seed/row positions/split; Test đóng; không dùng lại Validation v1 làm holdout hoặc tối ưu tiếp.
- V2 chỉ là đề xuất tại EDA mục 13: timestamp cố định trước tuning, purge END, development trước test cutoff, provenance/manifest, ngân sách ≤100k dòng và batch 16.384. Có thể pilot 12–16 file theo strata metadata nếu IO cho phép; chưa chạy hoặc đổi split. Đọc timestamp-only để lấy positions development, ghi inclusion probabilities/exposure history. Không khẳng định đại diện toàn bộ dataset.
- **Tiêu chí v2 chốt tạm ngày 08/12/2026** (D13): FPR ≤ 1% toàn validation, FPR ≤ 5% mỗi file có ≥ 100 Benign, Recall nhị phân ≥ 10%; ưu tiên Recall → Precision → ít điều kiện; không đạt thì báo kết quả âm. Báo thêm 2 mức phụ khai báo trước (FPR ≤ 2%; Recall ≥ 5%) chỉ để báo cáo, không dùng chọn baseline. Được thử nhiều rule; chỉ được đổi tiêu chí **trước** khi chạy v2 trên validation. Không chỉnh tiêu chí sau khi xem kết quả.
- [F] **Khung v2 đã có (09/12/2026, D15):** `src/detection/v2/` + `notebooks/detection/protocol_v2.json`. Gồm đóng băng split chỉ từ timestamp, sinh ứng viên H1–H3 từ quantile Train, chọn theo 3 mức D13, kiểm tra trùng, và Recall theo loại/theo file. Đã kiểm thử trên Silver giả lập (15 test). **Split v2 đã đóng băng trên Silver tuần 2 (§3). `select` đã chạy một lần 11/12 (§5.3).
- Nếu làm behavior-specific per-flow POC: tối đa một hành vi có matched Benign/context **và** separability Train đủ ở vùng FPR thấp. Báo cả nhị phân toàn phạm vi và recall hành vi, không chỉ chọn category đẹp.
- **Scanning per-flow không phải hướng ưu tiên** (D12): [F] trong matched context 2019-04/TCP (part_0, 39, 62), TPR tại FPR ≤1% chỉ 0–2,6% với `total_bytes`, `duration_ms`, `in_bytes_per_packet`, `LONGEST_FLOW_PKT`; median `total_bytes` của Benign và Attack đều 44. Đây là bằng chứng yếu trên một tập feature hữu hạn, **không** khẳng định mọi rule đều bất khả thi. Scanning phù hợp hơn với hướng aggregate khi có Silver.
- Aggregate-based chỉ xem xét khi có Silver đủ flow của các cửa sổ thời gian liên tục; không dựng rate/fan-out từ mẫu điểm 1,25%. IP chỉ là grouping key nếu hợp đồng cho phép; đánh giá window và flow là hai đơn vị khác nhau.
- Nếu không đủ support/Silver/Validation mới trong 4 tuần: bàn giao negative baseline cùng bằng chứng và giới hạn; không nới FPR cap để hợp thức hóa kết quả. Chi tiết kế hoạch tại EDA mục 14.
