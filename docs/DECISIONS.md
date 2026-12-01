# Quyết định kỹ thuật: Detection / Airflow / Dashboard

Người phụ trách: Thành viên 3 · Cập nhật: 2026-11-30

Trạng thái: **đã chốt** (nhóm hoặc kế hoạch đã thống nhất) · **đề xuất** (TV3 đề xuất, chờ nhóm) · **thay thế** (bị quyết định sau thay thế).

| # | Quyết định | Trạng thái |
|---|---|---|
| D1 | Mọi timestamp lưu và hiển thị theo UTC | đã chốt (cả nhóm, 01/12/2026) |
| D2 | Silver là đầu vào chính thức của Detection; Raw chỉ cho POC EDA | đã chốt (kế hoạch) |
| D3 | After-flow scoring; `alert_time = event_end_time` | đề xuất |
| D4 | `Label`/`Attack` chỉ dùng để đánh giá, không nằm trong bảng alert | đã chốt (kế hoạch) + đề xuất về schema |
| D5 | Tạm loại IAT / `*_AVG_THROUGHPUT` / `*_SECOND_BYTES` khỏi luật | đề xuất |
| D6 | Chia theo thời gian, purge theo END, validation nằm sau train | đã chốt (kế hoạch) |
| D7 | Làm việc trên mẫu/dev trước vì giới hạn phần cứng | đề xuất |
| D8 | Kiểm chứng "chia thời gian ≈ chia nguồn" trước khi chốt validation | đề xuất |
| D9 | ID flow = `_source_file` + `_source_row` | đề xuất (cần TV1) |
| D10 | Tham số sampling/split v1 đóng băng trong `split_v1.json`; không kiểm tra hash file `.ipynb` | đã áp dụng (TV3) |
| D11 | Baseline v1 là kết quả âm, không triển khai; không tối ưu tiếp trên Validation v1 | đã áp dụng (TV3) |
| D12 | Scanning per-flow không phải hướng ưu tiên | đề xuất |
| D13 | Evaluation v2 chỉ chạy khi nhóm đã chốt trước tiêu chí Recall và FPR | đề xuất, chờ nhóm |

---

### D1. UTC cho mọi timestamp
- **Trạng thái:** ✅ cả nhóm thống nhất ngày 01/12/2026 (TV1 Batch/Gold, TV2 Streaming, TV3 Detection/Dashboard). Tương ứng §6 Q5 trong `docs/streaming_contract_v1.md` (file của TV2).
- **Lý do:** hợp đồng Streaming đã dùng `spark.sql.session.timeZone=UTC`. `FLOW_START_MILLISECONDS` là epoch ms (đã xác minh ở `reports/week1/event_time_check_verdict.csv`). Dùng giờ địa phương sẽ làm lệch khung giờ giữa Gold, Streaming và Dashboard.
- **Áp dụng:** Spark session UTC, pandas `pd.to_datetime(..., unit="ms", utc=True)`, Dashboard ghi "UTC" trên trục thời gian.

### D2. Silver là đầu vào Detection
- **Lý do:** Silver chuẩn hoá kiểu (2 cột rate bigint/double), xử lý ±Infinity và quarantine bản ghi lỗi. Detection trên Raw sẽ khác Batch/Streaming về dữ liệu đầu vào và không tái lập được.
- **Hệ quả:** kết quả notebook `00_raw_detection_eda` chỉ là tạo giả thuyết; mọi số liệu cần chạy lại trên Silver.

### D3. After-flow scoring, `alert_time = event_end_time`
- **Lý do:** các feature (tổng byte/packet, duration, flags tích luỹ) chỉ biết khi flow kết thúc. Gắn alert vào `event_time` (START) sẽ ngầm cho rằng detector biết trước tương lai.
- **Hệ quả:** không gọi hệ thống là "detector real-time ở đầu flow". Trên Streaming, độ trễ phát hiện ≥ duration của flow.

### D4. Tách ground truth khỏi alert
- **Lý do:** tránh leakage (nhãn lọt vào logic dự đoán) và tránh nhầm lẫn khi trình bày ("flow có nhãn Attack" khác "flow bị cảnh báo").
- **Áp dụng:** bảng alert không có `Label`/`Attack`; đánh giá join theo `flow_id` vào bảng riêng; Dashboard tách trang ground truth và trang alert.

### D5. Tạm loại IAT / throughput / second-bytes
- **Lý do:** chưa xác minh độc lập đơn vị và công thức. Hai cột `*_SECOND_BYTES` có kiểu khác nhau giữa các file và chứa NULL/+Infinity ([F] notebook 00). Không mặc định `_SECOND_BYTES = IN_BYTES / duration`.
- **Điều kiện mở lại:** tìm được tài liệu nguồn của dataset hoặc kiểm chứng công thức trên dữ liệu.

### D6. Chia theo thời gian, purge theo END
- **Lý do:** khoảng thời gian của các file chồng lấn và tỷ lệ Attack theo file rất lệch (4,38%–99,98%), nên chia ngẫu nhiên hay chia theo file đều cho kết quả lạc quan giả tạo. Flow vắt qua ranh giới chưa quan sát đầy đủ tại thời điểm cắt nên bị loại.
- **Tham số v1 (POC trên Raw, đã đóng băng, D10):** test START ≥ `1556226571343` ms (2019-04-25 21:09:31.343 UTC); validation START ≥ `1556083366577` ms (2019-04-24 05:22:46.577 UTC). Mốc validation ban đầu là quantile 80% START trên mẫu v1, nay là hằng số; không suy ra lại. Split của v2/Silver sẽ chốt riêng bằng timestamp cố định trước khi tuning.

### D7. Làm việc trên mẫu/dev trước
- **Lý do:** máy TV3 có 8 GB RAM, ổ đĩa còn ~9,5 GiB, host không có pyspark. Bronze + Silver full + spill của Spark vượt dung lượng còn trống.
- **Áp dụng:** EDA bằng PyArrow đọc theo batch hoặc chiếu cột ([F] mẫu 100k dòng: 34 s, RSS đỉnh 442 MiB). Chạy full trên Codespaces hoặc máy có đủ tài nguyên. Không chạy Kafka cùng lúc với Airflow trên máy local.

### D8. Kiểm chứng cấu trúc nguồn trước khi chốt validation
- **Vấn đề [A]:** tên loại tấn công gợi ý dataset gộp từ nhiều nguồn ở các giai đoạn khác nhau. [F] Validation trên mẫu POC chỉ nằm trong 2019-04-24..25, và test chứa 4 loại chưa thấy ở train.
- **Đề xuất:** (1) kiểm tra rẻ: khoảng thời gian theo file (footer) + độ phủ `Attack` chỉ trên vùng trước điểm cắt. (2) Nếu xác nhận: phương án A là validation theo từng giai đoạn (20% cuối mỗi giai đoạn); phương án B là giữ thiết kế hiện tại và ghi rõ giới hạn trong báo cáo.
- **Cần nhóm chốt** vì thay đổi thiết kế đánh giá trong kế hoạch.

### D9. ID flow = `_source_file` + `_source_row`
- **Lý do:** Silver hiện chưa có ID; dataset có khoảng 2,46 triệu dòng trùng nên không dùng hash nội dung làm ID được. Replay set của TV2 và notebook Detection đã dùng cặp này, nên batch và streaming join được với nhau.
- **Cần TV1** mang hai cột này qua Bronze → Silver.

### D10. Tham số sampling/split v1 trong `split_v1.json`
- **Vấn đề:** notebook 01 assert hash toàn file `00_raw_detection_eda.ipynb`, trong khi 00 lại đọc `baseline_config.json` (đầu ra của 01). Kết quả là phụ thuộc vòng; chỉ cần chạy lại 00 (output đổi) là 01 lỗi ngay ở cell đầu.
- **Quyết định:** trích seed, số dòng, danh sách file, `positions_sha256`, hai mốc cutoff, quy tắc purge và split counts từ `baseline_config.json` (sha256 `56062f6e…`) vào `notebooks/detection/split_v1.json`. Cả 00 và 01 đọc file này và assert lại từ dữ liệu: positions hash, cutoff, counts. Không còn assert hash file `.ipynb`.
- **Hướng phụ thuộc:** `split_v1.json` → 00, 01. Notebook 01 → `baseline_config.json` → mục 11–12 của 00 (chỉ đọc). Không còn vòng.
- **Provenance:** output đang lưu trong 01 là của lần chạy với code SHA256 `3670cddb…` (khớp `notebook_code_sha256` trong JSON). Ngày 2026-11-30 chỉ sửa phần kiểm tra, không chạy lại; code SHA256 hiện tại `f3b819f0…`. `baseline_config.json` giữ nguyên byte. Notebook 01 chỉ chạy lại khi đặt `CTA_REPRODUCE_BASELINE_V1=1`; khi đó nó so kết quả với JSON v1 và **không ghi đè**.
- **Kiểm chứng [F]:** chạy lại notebook 00 trên bản sao (19 s, RSS đỉnh 458 MiB). Tất cả assert với `split_v1.json` đều đạt; mọi số liệu và bảng giống output gốc. Với 01 chỉ chạy cell cấu hình, không chạy 57 candidates.

### D11. Baseline v1: kết quả âm, không triển khai
- **Bằng chứng [F]:** rule được chọn `total_bytes ≥ 30.691,78` bắt 3/6.236 Attack trên Validation v1 (Recall 0,05%, FPR 0,30%). 14/15 cấu hình đạt FPR cap có 0 TP. Chi tiết: `DETECTION_CONTEXT.md` §5.2.
- **Quyết định:** giữ `baseline_config.json` làm lịch sử với status `research_reference_only_validation_tuned_not_tested`. Không gọi đây là detector. Không chạy lại, không thêm conjunction, không nới cap trên Validation v1 (đã dùng để chọn, không còn là holdout).
- **Bài học cho v2:** tiêu chí chọn phải có Recall tối thiểu; chỉ `TP>0` cho phép chọn ra rule suy biến (xem D13).

### D12. Scanning per-flow không phải hướng ưu tiên
- **Bằng chứng [F]:** matched Benign/scanning trong 2019-04/TCP: TPR tại FPR ≤1% chỉ 0–2,6% với 4 feature volume/duration/packet; median `total_bytes` của cả hai nhãn đều là 44.
- **Giới hạn:** chỉ đo một tập feature hữu hạn trên mẫu POC; không khẳng định mọi rule đều bất khả thi. Rủi ro label noise ở Benign SYN-only (`DETECTION_CONTEXT.md` §5.1) là giả thuyết chưa xác minh.
- **Hướng đi:** scanning để cho hướng aggregate (fan-out theo cửa sổ thời gian) khi Silver có đủ flow liên tục. Detection tạm dừng nghiên cứu cho tới khi có Silver hoặc blocker mới.

### D13. Tiêu chí Evaluation v2 chốt trước thử nghiệm
- **Bắt buộc ghi trước khi chạy:**
  - FPR tối đa toàn tập và mỗi context có ít nhất N Benign.
  - **Recall tối thiểu** cho hành vi mục tiêu và cho nhị phân toàn phạm vi.
  - Số TP tối thiểu.
  - Thứ tự ưu tiên khi nhiều ứng viên đạt.
  - Hành động khi không ứng viên nào đạt: báo kết quả âm, không fallback rồi gọi là detector.
- **Giá trị cụ thể:** nhóm chốt. Có thể dùng v1 làm điểm khởi đầu cho FPR (≤1% toàn tập, ≤5% mỗi file đủ Benign); Recall tối thiểu chưa có giá trị đề xuất được kiểm chứng.
- **Cấm:** đổi tiêu chí sau khi xem metric; dùng lại Validation v1 làm holdout.
