"""Cache Streamlit quanh các adapter (tầng data không phụ thuộc Streamlit).

TTL ngắn để file mới của Batch/Streaming hiện lên mà không cần khởi động lại; nút "Tải lại dữ liệu"
ở sidebar xóa cache ngay.
"""
from __future__ import annotations

import streamlit as st

from ..config import DashboardConfig
from ..data import detection, gold, streaming

TTL = 60


@st.cache_data(ttl=TTL, show_spinner=False)
def run_metrics(cfg: DashboardConfig):
    return streaming.load_run_metrics(cfg)


@st.cache_data(ttl=TTL, show_spinner=False)
def run_details(cfg: DashboardConfig, run_id: str):
    return {
        "reconciliation": streaming.load_reconciliation(cfg, run_id),
        "flow_counts": streaming.load_flow_counts(cfg, run_id),
        "restart_test": streaming.load_restart_test(cfg, run_id),
        "silver_lineage": streaming.load_silver_lineage(cfg, run_id),
        "run_report": streaming.load_run_report(cfg, run_id),
        "batch_metrics": streaming.load_batch_metrics(cfg, run_id),
        "figure": streaming.find_run_figure(cfg, run_id),
    }


@st.cache_data(ttl=TTL, show_spinner=False)
def baseline(cfg: DashboardConfig):
    return detection.load_baseline(cfg)


@st.cache_data(ttl=TTL, show_spinner=False)
def detection_v2(cfg: DashboardConfig):
    return detection.load_v2_selection(cfg)


@st.cache_data(ttl=TTL, show_spinner=False)
def detection_v2_test(cfg: DashboardConfig):
    return detection.load_v2_test(cfg)


@st.cache_data(ttl=TTL, show_spinner=False)
def gold_runs(cfg: DashboardConfig):
    return gold.list_gold_runs(cfg)


@st.cache_data(ttl=TTL, show_spinner=False)
def gold_tables(cfg: DashboardConfig, run=None):
    return gold.load_all_gold(cfg, run)


@st.cache_data(ttl=TTL, show_spinner=False)
def local_runs(cfg: DashboardConfig):
    return streaming.list_local_runs(cfg)


@st.cache_data(ttl=TTL, show_spinner=False)
def stream_event_aggregates(cfg: DashboardConfig, run_id: str):
    return streaming.load_stream_event_aggregates(cfg, run_id)
