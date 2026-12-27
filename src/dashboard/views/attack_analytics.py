"""Trang 4: Attack Analytics. Phân bố GROUND TRUTH (Label/Attack của dataset), không phải dự đoán.

Hai nguồn, phạm vi khác nhau và luôn được ghi rõ:
- Gold: phạm vi của run Gold được chọn (run full = đủ 67 file).
- Streaming aggregates: chỉ tập replay của MỘT run.
Không suy rộng thống kê mẫu EDA thành toàn dataset.
"""
from __future__ import annotations

import pandas as pd
import streamlit as st

from ..config import DashboardConfig
from ..data.gold import GOLD_TABLES, flows_by_protocol
from ..data import streaming
from ..data.streaming import EVENT_AGG_REQUIRED, EVENT_AGG_TABLE
from ..ui import cache, charts
from ..ui import components as ui
from ..ui import gold_run, periods
from .traffic_overview import BLOCKER as GOLD_BLOCKER

SRC_GOLD = "Gold (Batch)"
SRC_STREAM = "Streaming replay run"


def _category_chart(df: pd.DataFrame, value: str, title: str) -> None:
    cat = df[df.Label.eq(1)].groupby("Attack", as_index=False)[value].sum().sort_values(value, ascending=False)
    if cat.empty:
        st.info("Không có flow Attack (Label=1) trong nguồn này.", icon=":material/inbox:")
        return
    cat["share"] = cat[value] / cat[value].sum()
    ui.show_chart(charts.bar_by_category(cat, "Attack", value, title=title, value_title="flow",
                                           color=charts.ATTACK), use_container_width=True)
    with st.expander("Bảng số liệu"):
        st.dataframe(cat, hide_index=True, column_config={"share": st.column_config.NumberColumn(format="%.2%")})


def _gold(cfg: DashboardConfig) -> None:
    tables = cache.gold_tables(cfg, gold_run.pick(cfg))
    for res in tables.values():
        ui.show_warnings(res)
    labels, proto, hourly = tables["label_summary"], tables["protocol_port_summary"], tables["flow_counts_by_hour"]
    st.subheader("Theo category")
    if labels.ok:
        _category_chart(labels.data, "flow_count", "Flow Attack theo category (ground truth)")
    else:
        ui.source_panel(labels, expected=GOLD_TABLES["label_summary"].required, blocker=GOLD_BLOCKER)
    st.subheader("Theo protocol")
    if proto.ok:
        p = flows_by_protocol(proto.data[proto.data.Label.eq(1)])
        ui.show_chart(charts.bar_by_category(p, "PROTOCOL", "flow_count", title="Flow Attack theo PROTOCOL",
                                               value_title="flow", color=charts.ATTACK), use_container_width=True)
    else:
        ui.source_panel(proto, expected=GOLD_TABLES["protocol_port_summary"].required, blocker=GOLD_BLOCKER)
    st.subheader("Theo thời gian (UTC)")
    if hourly.ok:
        h = periods.pick_period(hourly.data[hourly.data.Label.eq(1)].dropna(subset=["hour_utc"]), "hour_utc",
                                "flow_count", "attack_period_gold")
        h = periods.fill_hours(h, "hour_utc", "flow_count")
        ui.show_chart(charts.single_time_series(h, "hour_utc", "flow_count", title="Flow Attack mỗi giờ",
                                                  y_title="flow"), use_container_width=True)
    else:
        ui.source_panel(hourly, expected=GOLD_TABLES["flow_counts_by_hour"].required, blocker=GOLD_BLOCKER)


def _stream(cfg: DashboardConfig) -> None:
    runs = cache.local_runs(cfg)
    if not runs:
        st.info(f"**Chưa kết nối.** Không có thư mục run Streaming trên máy này "
                f"(`{cfg.display_path(cfg.streaming_runs_dir)}`). Đang chờ: Streaming chia sẻ "
                f"`<run_id>/aggregates/{EVENT_AGG_TABLE}/` của một run (ví dụ run-20261130-082237).",
                icon=":material/link_off:")
        st.caption("Cột cần có (theo src/streaming/aggregates.py): " + ", ".join(f"`{c}`" for c in EVENT_AGG_REQUIRED))
        return
    metrics = cache.run_metrics(cfg)
    meta = metrics.data if metrics.ok else None
    purposes = streaming.run_purposes(meta)
    default = streaming.default_run_id(runs, meta)
    run_id = st.selectbox("Run (mặc định: run replay mới nhất)", runs, index=runs.index(default),
                          format_func=lambda r: f"{r} · {purposes[r]}" if r in purposes else r)
    res = cache.stream_event_aggregates(cfg, run_id)
    if not res.ok:
        ui.source_panel(res, expected=EVENT_AGG_REQUIRED)
        return
    ui.show_warnings(res)
    df, man = res.data["table"], res.data["manifest"]
    total = df.flows.sum()
    built = f", tính lúc {man.get('built_at_utc')}" if man and man.get("built_at_utc") else ""
    st.caption(f"Phạm vi: chỉ tập replay của run `{run_id}` ({total:,.0f} flow hợp lệ{built}). "
               "Không đại diện toàn dataset.")
    st.subheader("Theo category")
    _category_chart(df, "flows", "Flow Attack theo category (ground truth, replay run)")
    st.subheader("Theo thời gian event (UTC)")
    t = df[df.Label.eq(1)].dropna(subset=["window_start_utc"])
    if t.empty:
        st.info("Không có flow Attack trong run này.", icon=":material/inbox:")
    else:
        t = periods.fill_hours(periods.pick_period(t, "window_start_utc", "flows", "attack_period_stream"),
                               "window_start_utc", "flows")
        ui.show_chart(charts.single_time_series(t, "window_start_utc", "flows", title="Flow Attack mỗi khung event",
                                                  y_title="flow"), use_container_width=True)
    st.caption("Aggregates Streaming không có cột PROTOCOL, nên phân bố theo protocol chỉ có từ Gold.")


def render(cfg: DashboardConfig) -> None:
    ui.page_header("Attack Analytics",
                   "Phân bố flow Attack theo NHÃN THẬT của dataset (Label/Attack). Thời gian: UTC.")
    st.info("Đây là **ground truth** dùng để đánh giá, **không phải** dự đoán hay alert của detector. "
            "Kết quả detector nằm ở trang Detection.", icon=":material/label:")
    source = st.segmented_control("Nguồn dữ liệu", [SRC_GOLD, SRC_STREAM], default=SRC_GOLD)
    if source == SRC_STREAM:
        _stream(cfg)
    else:
        _gold(cfg)
