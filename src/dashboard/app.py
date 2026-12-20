"""Cyber Threat Analytics Dashboard (MVP).

Chạy từ root repository:
    .venv/bin/streamlit run src/dashboard/app.py
Xem src/dashboard/README.md.
"""
from __future__ import annotations

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parents[1]
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

import streamlit as st  # noqa: E402

from dashboard.config import load_config  # noqa: E402
from dashboard.data.base import Status  # noqa: E402
from dashboard.ui import cache  # noqa: E402
from dashboard.ui.components import STATUS_UI  # noqa: E402
from dashboard.views import attack_analytics, detection, streaming_health, traffic_overview  # noqa: E402

st.set_page_config(page_title="Cyber Threat Analytics", page_icon=":material/shield:", layout="wide")
CFG = load_config()


def _page(module, title: str, icon: str, url: str, default: bool = False):
    return st.Page(lambda: module.render(CFG), title=title, icon=icon, url_path=url, default=default)


def _sidebar_sources() -> None:
    gold = cache.gold_tables(CFG)
    n_gold = sum(r.ok for r in gold.values())
    gold_status = (Status.SCHEMA_ERROR if any(r.status == Status.SCHEMA_ERROR for r in gold.values())
                   else Status.OK if n_gold else Status.NOT_CONNECTED)
    items = [("Streaming metrics", cache.run_metrics(CFG).status, ""),
             ("Detection baseline v1", cache.baseline(CFG).status, ""),
             ("Detection v2", cache.detection_v2(CFG).status, ""),
             ("Gold", gold_status, f" ({n_gold}/{len(gold)} bảng)"),
             ("Streaming runs dir", Status.OK if cache.local_runs(CFG) else Status.NOT_CONNECTED, "")]
    with st.sidebar.expander("Nguồn dữ liệu", expanded=False):
        for name, status, extra in items:
            label, icon, color = STATUS_UI[status]
            st.badge(f"{name}: {label}{extra}", icon=icon, color=color)
        st.caption(f"Root: `{CFG.repo_root}`. Đổi đường dẫn bằng biến môi trường CTA_* (README).")
        if st.button("Tải lại dữ liệu", icon=":material/refresh:"):
            st.cache_data.clear()
            st.rerun()


nav = st.navigation({
    "Giám sát": [
        _page(streaming_health, "Streaming Health", ":material/monitor_heart:", "streaming", default=True),
        _page(traffic_overview, "Traffic Overview", ":material/lan:", "traffic"),
    ],
    "Phân tích": [
        _page(attack_analytics, "Attack Analytics", ":material/bug_report:", "attacks"),
        _page(detection, "Detection", ":material/policy:", "detection"),
    ],
})
st.sidebar.markdown("**Cyber Threat Analytics**  \nBigFlow-NIDS V2 · NetFlow lịch sử")
st.sidebar.caption("Mọi thời gian hiển thị theo **UTC**.")
_sidebar_sources()
nav.run()
