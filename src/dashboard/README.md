# Dashboard MVP

Streamlit dashboard **chỉ đọc** kết quả của Batch, Streaming và Detection. Không chạy Kafka, Spark hay Airflow, không ghi vào nguồn dữ liệu. Mọi thời gian hiển thị theo **UTC**.

## Trang và nguồn dữ liệu

| Trang | Nguồn | Trạng thái hiện tại |
|---|---|---|
| Streaming Health | `reports/streaming_metrics.csv`; `reports/week*/reconciliation_<run>.csv`, `flow_counts_<run>.csv`, `restart_test_<run>.csv`, `silver_lineage_<run>.csv` (chỉ run replay từ Silver), `run_<run>.json`; `reports/figures/streaming_<run>.png`; tuỳ chọn `data/streaming/runs/<run>/metrics/batch_*.json` | Dữ liệu thật (9 run). Mặc định mở run `run_purpose = replay` mới nhất (`run-20261215-025200`), không phải run mới nhất bất kỳ; Attack Analytics (nguồn Streaming) dùng cùng quy tắc |
| Detection | Tab v2: `notebooks/detection/v2_select_20261211/{report.json,validation_results.csv}` (bản sao nguyên văn của lượt `select` 11/12) và `notebooks/detection/v2_test_20261227/{test_report.json,test_per_attack.csv}` (chấm Test một lần, D18). Tab v1: `notebooks/detection/baseline_config.json` (đối chiếu SHA256 với `split_v1.json`) | Dữ liệu thật. v2: **kết quả âm**, không chọn rule (D16). v1: **Research POC – Validation-tuned – Not deployed** |
| Traffic Overview | Gold `data/gold/run_id=<id>/{label_summary,flow_counts_by_hour,protocol_port_summary}/` + `manifest.json` | Có ô chọn run (cần `_SUCCESS`, manifest và đủ ba bảng). Mặc định: run **đủ 67 file** mới nhất, chưa có thì run mới nhất. Run một phần luôn có cảnh báo phạm vi. Ghim một run bằng `CTA_GOLD_DIR` |
| Attack Analytics | Gold (run được chọn, dùng chung lựa chọn với Traffic Overview) hoặc `data/streaming/runs/<run>/aggregates/stream_flow_counts_by_event_time/` (chỉ tập replay) | Như trên; Streaming theo run được chọn |

Khoá nhóm và schema Gold được job `src/batch/gold.py` triển khai theo C3; `hour_utc` là timestamp đầu giờ UTC. Nếu Gold khác schema, trang báo "Schema không khớp" kèm danh sách cột thực tế, không tự ánh xạ cột. Nguồn thiếu, rỗng hay lỗi đều hiển thị trạng thái tương ứng; dashboard không tự điền số.

## Cài đặt (macOS / Python 3.9+)

```bash
# từ root repository; .venv/ đã nằm trong .gitignore
python3 -m venv --system-site-packages .venv   # dùng lại pandas/pyarrow có sẵn để tiết kiệm đĩa
.venv/bin/python -m pip install -r src/dashboard/requirements.txt
```

## Chạy

```bash
src/dashboard/run_dashboard.sh                 # http://127.0.0.1:8501
src/dashboard/run_dashboard.sh --server.port 8599
```

Script chạy Streamlit từ `src/dashboard/` để đọc `src/dashboard/.streamlit/config.toml`: chỉ mở trên `127.0.0.1`, tắt telemetry, ẩn nút Deploy, đặt màu widget cho chế độ sáng và tối.

**Máy 8 GB RAM:** dashboard hiện chỉ đọc vài file CSV/JSON nhỏ (dưới 100 KB), không cần Docker hay Spark. Bộ nhớ chủ yếu là tiến trình Python + Streamlit; chưa có số đo RAM tin cậy trên máy này. Nên tắt Kafka/Jupyter khi không dùng và không chạy cùng Airflow nếu RAM đang chật. Khi Gold/aggregates được kết nối, bảng tổng hợp vẫn nhỏ; không trỏ dashboard vào Silver/Raw.

## Cấu hình đường dẫn

Đường dẫn tương đối được tính từ root repository.

| Biến | Mặc định |
|---|---|
| `CTA_DASHBOARD_ROOT` | root repository |
| `CTA_REPORTS_DIR` | `reports` |
| `CTA_STREAMING_RUNS_DIR` | `data/streaming/runs` |
| `CTA_GOLD_DIR` | `data/gold` |
| `CTA_DETECTION_BASELINE` | `notebooks/detection/baseline_config.json` |
| `CTA_SPLIT_V1` | `notebooks/detection/split_v1.json` |

Ví dụ: `CTA_GOLD_DIR=/path/to/gold src/dashboard/run_dashboard.sh`. Dữ liệu được cache 60 giây; nút **Tải lại dữ liệu** trong mục "Nguồn dữ liệu" ở sidebar xoá cache ngay.

## Cấu trúc

```
src/dashboard/
  app.py                 điều hướng, sidebar, trạng thái nguồn
  config.py              đường dẫn từ biến môi trường
  data/                  adapter (không import Streamlit): base, streaming, detection, gold
  ui/                    components (trạng thái, ô số), charts (Altair), cache
  views/                 4 trang: streaming_health, detection, traffic_overview, attack_analytics
  tests/                 pytest: adapter trên file thật + AppTest headless
  .streamlit/config.toml, run_dashboard.sh, requirements.txt
```

## Kiểm thử

```bash
.venv/bin/python -m pytest src/dashboard/tests -q
```

Test "contract" và "connected" tạo Parquet/CSV tạm trong `tmp_path` chỉ để kiểm tra xử lý lỗi và nhánh code khi có Gold/Streaming. Dữ liệu này không nằm trong repo và dashboard thật không đọc nó.

## Thuật ngữ

- **Ground truth:** `Label`/`Attack` của dataset, dùng để đánh giá.
- **Dự đoán của rule:** kết quả detector. Baseline v1 là nghiên cứu, không sinh alert vận hành.

Hai khái niệm này được trình bày ở hai trang riêng (Attack Analytics và Detection).
