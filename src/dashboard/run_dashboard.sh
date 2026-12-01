#!/usr/bin/env bash
# Chạy Dashboard MVP trên máy local. Dùng: src/dashboard/run_dashboard.sh [--server.port 8501]
# Cần venv ở <repo>/.venv (xem src/dashboard/README.md). Đường dẫn dữ liệu: biến môi trường CTA_*.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
STREAMLIT="${CTA_STREAMLIT_BIN:-$REPO/.venv/bin/streamlit}"
if [[ ! -x "$STREAMLIT" ]]; then
  echo "Không tìm thấy $STREAMLIT. Tạo venv theo src/dashboard/README.md" >&2
  exit 1
fi
cd "$HERE"   # để Streamlit đọc src/dashboard/.streamlit/config.toml
exec "$STREAMLIT" run app.py "$@"
