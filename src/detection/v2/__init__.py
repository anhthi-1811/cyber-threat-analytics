"""Detection v2: chọn rule baseline trên Train/Validation của Silver theo tiêu chí D13.

Khác adapter v1 (`detection.pipeline`, chỉ chấm điểm bằng rule đã đóng băng), package này là phần
nghiên cứu có kiểm soát:
  1. `freeze-split`: đọc CHỈ timestamp của Silver, suy ra mốc validation và đóng băng vào split_v2.json.
  2. `select`: sinh ứng viên H1–H3 từ Train, đánh giá trên Validation, chọn theo D13, báo 2 mức phụ,
     kiểm tra trùng lặp. Dòng Test bị bỏ ngay khi đọc; không có metric Test nào.
Rule được chọn (nếu có) ghi ra `selected_rule.json`; chấm điểm Test chỉ làm một lần, sau khi đóng băng.
"""
V2_VERSION = "detection-v2-0.1.0"
