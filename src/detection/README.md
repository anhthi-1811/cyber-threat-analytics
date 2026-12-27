# Detection adapter

Đường ống: Silver → kiểm tra schema → feature (allowlist) → rule baseline v1 **đã đóng băng** → predictions / alerts / ground_truth.

Mục đích hiện tại: **smoke test** trên Silver mẫu (fixture 20.000 flow từ Batch). Rule v1 là `research_reference_only_validation_tuned_not_tested`: không triển khai, không tuning. Adapter **không tính metric nào**.

## Chạy (từ root repository, Python 3.9+, chỉ cần pandas + pyarrow)

```bash
PYTHONPATH=src python3 -m detection \
  --silver-dir data/batch/week1/dev-v1/silver \
  --raw-dir data/BigFlow-NIDS-V2-Merged-Parquet \
  --output-root data/detection/runs \
  --run-id fixture-silver-dev-v1-20261201 \
  --processed-at 2026-12-01T00:00:00Z        # tuỳ chọn; Airflow nên truyền thời điểm logic
```

**Exit code:** 0 thành công (có `_SUCCESS`); 2 lỗi đầu vào/schema/config/ID; 3 run_id đã tồn tại (không ghi đè); 1 lỗi khác.

`--raw-dir` chỉ cần khi Silver **chưa có `_source_row`**: adapter đối chiếu từng dòng Silver với Raw để xác minh vị trí, rồi mới tạo ID tạm (`flow_id_kind = fixture_raw_verified`). Không xác minh được thì dừng với exit 2.

## Đầu ra: `<output-root>/<run_id>/`

| Bảng | Dòng | Nội dung |
|---|---|---|
| `predictions/` | 1 / flow đầu vào | lineage (`flow_id`, `flow_id_kind`, `source_file_name`, `source_row`, `_source_file`), `event_time`, `event_end_time`, `processed_at_utc`, `prediction` (0/1), `score` (NULL), `rule_id`, `rule_version`, `config_sha256`, `config_status`, `adapter_version`, `feature_*` |
| `alerts/` | chỉ `prediction = 1` | như trên + `alert_time = event_end_time`; nối với predictions qua (`detection_run_id`, `flow_id`) |
| `ground_truth/` | 1 / flow | `detection_run_id`, `flow_id`, `Label`, `Attack`; **chỉ để evaluation sau này** |
| `_manifest.json` | | input (file, sha256, số dòng), config sha256, rule + biểu thức Spark SQL, cách tạo flow_id, số đếm, content hash |

- `Label`/`Attack` không bao giờ có trong `predictions` hay `alerts`.
- Mọi timestamp là UTC, lưu ở microsecond.
- `event_time` là thời điểm flow bắt đầu; `processed_at_utc` là thời điểm xử lý.
- Ghi vào thư mục tạm rồi rename (atomic). Không ghi đè run đã có.

## Chuyển sang Spark

`features.FEATURE_SQL` và `rules.to_sql(rule)` là biểu thức Spark SQL trên các cột Silver gốc. Test kiểm tra chúng cho cùng kết quả với pandas (chạy trên SQLite, vì máy này không có Spark). Ví dụ predicate v1:

```
(COALESCE((IN_BYTES + OUT_BYTES) >= 30691.78000000031, FALSE))
```

## Kiểm thử

```bash
.venv/bin/python -m pytest src/detection/tests -q
```

- `test_unit.py`: feature, biên của rule, NULL/không hữu hạn, schema sai thứ tự hoặc sai kiểu, quy tắc ID, config bị sửa.
- `test_integration.py` chạy trên Silver mẫu thật, kiểm tra:
  - số dòng vào bằng số dòng ra; không mất hay trùng flow;
  - alerts truy ngược được về predictions; ground truth nằm riêng;
  - UTC; chạy lại cho kết quả ổn định; ghi atomic và không ghi đè;
  - exit code của CLI;
  - **parity với `make_features`/`predict` của notebook 01** và parity với biểu thức SQL.

## Detection v2: chọn rule theo D13 (`src/detection/v2/`)

Khung để chọn baseline v2 trên Train/Validation của Silver. Adapter ở trên chỉ **chấm điểm** bằng rule đã đóng băng; v2 là phần **chọn rule**. Tiêu chí nằm trong `notebooks/detection/protocol_v2.json` (D13: chính FPR ≤ 1%, ≤ 5% mỗi file ≥ 100 Benign, Recall ≥ 10%; 2 mức phụ chỉ để báo cáo).

```bash
# 1. Đóng băng mốc validation: chỉ đọc START/END/_source_file, không đọc feature hay nhãn
PYTHONPATH=src python3 -m detection.v2 freeze-split \
  --silver-dir <silver> --out notebooks/detection/split_v2.json

# 2. Sinh ứng viên H1–H3 từ Train, chọn trên Validation, báo 3 mức
PYTHONPATH=src python3 -m detection.v2 select \
  --silver-dir <silver> --split notebooks/detection/split_v2.json \
  --output-root data/detection/v2 --run-id <id>

# 3. (D18) Chấm Test MỘT LẦN cho 2 rule mức phụ trong report select; Test đọc từ Raw sau khi so Raw ≡ Silver dev
PYTHONPATH=src python3 -m detection.v2 evaluate-test \
  --selection-dir data/detection/v2/v2-select-20261211 --raw-dir data/BigFlow-NIDS-V2-Merged-Parquet \
  --equivalence-silver-dir data/batch/week2/run_id=two-files-handoff-v2/silver \
  --split notebooks/detection/split_v2.json --output-root data/detection/v2-test --run-id <id>
```

| Bước | Làm gì | Chống leakage |
|---|---|---|
| `freeze-split` | Mốc validation = quantile 0,80 (nearest) START vùng development; ghi `split_v2.json` (sha256 file Silver, số dòng mỗi split) | Chỉ đọc timestamp. Không ghi đè split đã có |
| `select` | Ngưỡng = quantile **Train**; điều kiện đơn phải qua screen trên Train (support ≥ 100, TP ≥ 20, lift ≥ 1,2); ghép AND tối đa 2 điều kiện cùng họ; đánh giá mọi ứng viên trên Validation; chọn theo Recall → Precision → ít điều kiện → id | Dòng Test bị bỏ ngay trong từng batch đọc, chỉ đếm. Từ chối chạy khi `criteria_status` chưa `locked` (trừ `--allow-tentative` cho dữ liệu dev/giả lập) |
| `evaluate-test` | Lấy rule mức phụ từ `report.json` (không nhận rule từ ngoài); kiểm sha256 protocol/split khớp lượt `select`; so Raw với Silver dev từng dòng (cột đọc, feature, dự đoán), lệch thì dừng (exit 4); chấm vùng Test trên Raw, chỉ giữ số đếm | Từ chối chạy khi `--output-root` đã có `*/test_report.json` (chỉ chấm một lần, D18). Kết luận D16 không đổi theo Test |

**Đầu ra** `data/detection/v2/<run_id>/` (atomic, không ghi đè):
- `report.json`: kết quả `selected` hoặc `negative_result`, sha256 protocol và split, nhãn mỗi tập, trùng lặp, và rule tốt nhất mỗi mức kèm Recall theo loại tấn công, metric theo file và metric trên validation đã bỏ trùng.
- `train_screen.csv`, `validation_results.csv`: toàn bộ ứng viên.
- `selected_rule.json`: chỉ có khi mức chính có rule đạt. `status = selected_on_validation_not_tested`; chạy Test là bước riêng, làm một lần sau khi đóng băng.

**Chưa có trong khung:**
- Đếm trùng giữa development và Test: bước này đọc feature Test, nên chỉ làm sau khi đóng băng.
- Adapter chấm điểm bằng `selected_rule.json`.
- Chạy trên Silver thật: chờ Silver tuần 2 có `_source_row` và D13 `locked`.

Test: `src/detection/tests/test_v2.py` (Silver giả lập có cài tín hiệu; không chạy `select` trên dữ liệu thật) và `test_v2_test_eval.py` (Raw/Silver giả lập: chấm đúng dòng Test, dừng khi Raw ≠ Silver, từ chối chạy lần hai, từ chối khi protocol bị sửa).

Kết quả lượt chấm Test thật (27/12): `notebooks/detection/v2_test_20261227/` (`test_report.json`, `test_per_attack.csv`, `test_per_source.csv`).
