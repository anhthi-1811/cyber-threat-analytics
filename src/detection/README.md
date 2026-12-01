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
