"""Trang 3: Traffic Overview. Đọc một run Gold qua adapter; khi chưa có Gold thì chỉ báo trạng thái."""
from __future__ import annotations

import pandas as pd
import streamlit as st

from ..config import DashboardConfig
from ..data.gold import GOLD_TABLES, SCHEMA_STATUS, flows_by_protocol
from ..ui import cache, charts
from ..ui import components as ui
from ..ui import gold_run, periods

BLOCKER = "chép một run Gold của Batch vào `data/gold/run_id=<id>/` (Gold không nằm trong Git)"


def gold_status_table(cfg: DashboardConfig, tables: dict, root) -> None:
    rows = [{"Bảng": key, "Trạng thái": ui.STATUS_UI[res.status][0], "Đường dẫn": cfg.display_path(root / key),
             "Cột cần có": ", ".join(GOLD_TABLES[key].required), "Ghi chú": res.message}
            for key, res in tables.items()]
    st.dataframe(pd.DataFrame(rows), hide_index=True)
    st.caption(f"Schema: {SCHEMA_STATUS}. Khi Gold khác schema này, trang báo lỗi schema thay vì tự ánh xạ cột.")


def render(cfg: DashboardConfig) -> None:
    ui.page_header("Traffic Overview",
                   "Tổng quan lưu lượng từ Gold (Batch). Thời gian: UTC.")
    run = gold_run.pick(cfg)
    tables = cache.gold_tables(cfg, run)
    root = run.path if run else cfg.gold_dir
    if not any(r.ok for r in tables.values()):
        st.info(f"**Chưa kết nối Gold.** Trang này không hiển thị số liệu cho tới khi có bảng Gold thật. "
                f"Đang chờ: {BLOCKER}.", icon=":material/link_off:")
        gold_status_table(cfg, tables, root)
        return
    for res in tables.values():
        ui.show_warnings(res)
    with st.expander("Trạng thái nguồn Gold"):
        gold_status_table(cfg, tables, root)

    labels = tables["label_summary"]
    if labels.ok:
        tot = labels.data.groupby("Label").flow_count.sum()
        total = tot.sum()
        ui.metric_row([("Tổng flow", total),
                       ("Benign (Label=0)", tot.get(0)),
                       ("Attack (Label=1, ground truth)", tot.get(1)),
                       ("Tỷ lệ Attack", tot.get(1, 0) / total if total else None, "{:.1%}")])
    else:
        ui.source_panel(labels, expected=GOLD_TABLES["label_summary"].required, blocker=BLOCKER)

    hourly = tables["flow_counts_by_hour"]
    st.subheader("Flow theo giờ (UTC)")
    if hourly.ok:
        df = periods.pick_period(hourly.data.dropna(subset=["hour_utc"]), "hour_utc", "flow_count", "traffic_period")
        lo, hi = df.hour_utc.min().date(), df.hour_utc.max().date()
        c1, c2 = st.columns([2, 1])
        with c1:
            rng = st.date_input("Khoảng ngày (UTC)", value=(lo, hi), min_value=lo, max_value=hi)
        with c2:
            show = st.segmented_control("Nhãn", ["Benign", "Attack"], selection_mode="multi", default=["Benign", "Attack"])
        start, end = (rng if isinstance(rng, tuple) and len(rng) == 2 else (lo, hi))
        keep = {"Benign": 0, "Attack": 1}
        sel = df[df.hour_utc.dt.date.between(start, end) & df.Label.isin([keep[x] for x in (show or [])])]
        agg = periods.fill_hours(sel, "hour_utc", "flow_count", "Label")
        if agg.empty:
            st.info("Không có dữ liệu trong khoảng đã chọn.", icon=":material/filter_alt_off:")
        else:
            ui.show_chart(charts.label_time_series(agg, "hour_utc", "flow_count", title="Số flow mỗi giờ",
                                                     y_title="flow"), use_container_width=True)
            with st.expander("Bảng số liệu"):
                st.dataframe(agg, hide_index=True)
    else:
        ui.source_panel(hourly, expected=GOLD_TABLES["flow_counts_by_hour"].required, blocker=BLOCKER)

    proto = tables["protocol_port_summary"]
    st.subheader("Protocol và cổng đích")
    if proto.ok:
        top_n = st.slider("Số cổng đích hiển thị", 5, 30, 15)
        by_proto = flows_by_protocol(proto.data)
        by_port = (proto.data.groupby("L4_DST_PORT", as_index=False).flow_count.sum()
                   .nlargest(top_n, "flow_count"))
        by_port["L4_DST_PORT"] = by_port.L4_DST_PORT.astype("Int64").astype(str)
        c1, c2 = st.columns(2)
        with c1:
            ui.show_chart(charts.bar_by_category(by_proto, "PROTOCOL", "flow_count", title="Flow theo PROTOCOL",
                                                   value_title="flow"), use_container_width=True)
        with c2:
            ui.show_chart(charts.bar_by_category(by_port, "L4_DST_PORT", "flow_count",
                                                   title=f"Top {top_n} cổng đích", value_title="flow"),
                            use_container_width=True)
    else:
        ui.source_panel(proto, expected=GOLD_TABLES["protocol_port_summary"].required, blocker=BLOCKER)
