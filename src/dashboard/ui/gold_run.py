"""Chọn run Gold và ghi rõ phạm vi; dùng chung cho Traffic Overview và Attack Analytics."""
from __future__ import annotations

from typing import Optional

import streamlit as st

from ..config import DashboardConfig
from ..data.gold import GoldRun
from . import cache

_WIDGET = "gold_run_select"
_STATE = "gold_run_id"  # bản sao ngoài widget: Streamlit xoá state của widget khi chuyển trang


def pick(cfg: DashboardConfig) -> Optional[GoldRun]:
    runs = cache.gold_runs(cfg)
    if not runs:
        return None
    ids = [r.run_id for r in runs]
    by_id = dict(zip(ids, runs))
    # Không dùng index= thay đổi theo lựa chọn: Streamlit coi đó là widget mới và bỏ lần chọn kế tiếp.
    if st.session_state.get(_WIDGET) not in by_id:
        saved = st.session_state.get(_STATE)
        st.session_state[_WIDGET] = saved if saved in by_id else ids[0]
    run_id = st.selectbox("Run Gold", ids, key=_WIDGET, format_func=lambda i: f"{i} · {by_id[i].scope}",
                          help="Mặc định: run đủ 67 file mới nhất; nếu chưa có thì run mới nhất.")
    st.session_state[_STATE] = run_id
    run = by_id[run_id]
    if not run.is_full:
        st.warning(f"Run `{run.run_id}`: {run.scope}. Số liệu dưới đây **không đại diện toàn dataset**.",
                   icon=":material/filter_alt:")
    created = f" · tạo lúc {run.created_at_utc[:19].replace('T', ' ')} UTC" if run.created_at_utc else ""
    st.caption(f"Phạm vi: {run.scope}{created} · `{cfg.display_path(run.path)}`")
    return run
