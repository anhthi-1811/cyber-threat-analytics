"""Trang 1: Streaming Health. Nguồn: báo cáo Streaming trong reports/ (chỉ đọc)."""
from __future__ import annotations

import pandas as pd
import streamlit as st

from ..config import DashboardConfig
from ..data import streaming
from ..ui import cache, charts
from ..ui import components as ui

# Bước trong flow_counts_<run_id>.csv (đánh số theo src/streaming/reconcile.py).
FLOW_STEP = {"produced": 1, "delivered": 2, "producer_failed": 3, "kafka_in_range": 4,
             "spark_read": 5, "this_run": 6, "skipped": 7, "valid": 8, "quarantine": 9}


def _step(flow: pd.DataFrame, key: str):
    row = flow[flow.step_no.eq(FLOW_STEP[key])]
    return row["count"].iloc[0] if len(row) else None


def _get(row: pd.Series, col: str):
    return row[col] if col in row.index else None


def _ratio(a, b):
    if ui.fmt_num(a) == ui.NA or ui.fmt_num(b) == ui.NA:
        return None
    return f"{ui.fmt_num(a)} / {ui.fmt_num(b)}"


def _checks_table(df: pd.DataFrame) -> None:
    show = df.assign(**{"Kết quả": df.result.map({"PASS": "✅ PASS", "FAIL": "❌ FAIL"}).fillna("❔ " + df.result_raw.astype(str))})
    cols = (["group"] if "group" in show.columns else []) + ["check", "Kết quả", "detail"]
    st.dataframe(show[cols].rename(columns={"group": "Nhóm", "check": "Phép kiểm tra", "detail": "Chi tiết"}),
                 hide_index=True)


def render(cfg: DashboardConfig) -> None:
    ui.page_header("Streaming Health",
                   "Replay NetFlow lịch sử qua Kafka → Spark Structured Streaming (mô phỏng near-real-time, "
                   "không phải traffic trực tiếp). Nguồn: báo cáo Streaming trong reports/. Thời gian: UTC.")
    metrics = cache.run_metrics(cfg)
    if not metrics.ok:
        ui.source_panel(metrics, display_path=cfg.display_path(cfg.reports_dir / "streaming_metrics.csv"),
                        expected=["run_id", "replay_version", "status", "reconciliation"])
        return
    ui.show_warnings(metrics)
    runs = metrics.data

    c1, c2 = st.columns([1, 2])
    with c1:
        versions = sorted(runs.replay_version.dropna().unique())
        chosen_versions = st.multiselect("Replay version", versions, default=versions)
    filtered = runs[runs.replay_version.isin(chosen_versions)]
    if filtered.empty:
        st.info("Không có run nào khớp bộ lọc.", icon=":material/filter_alt_off:")
        return
    options = filtered.run_id.tolist()
    purposes = streaming.run_purposes(filtered)
    default = streaming.default_run_id(options, filtered)
    with c2:
        run_id = st.selectbox("Run (mới nhất trước; mặc định: run replay mới nhất)", options,
                              index=options.index(default),
                              format_func=lambda r: f"{r} · {purposes[r]}" if r in purposes else r)
    row = filtered.set_index("run_id").loc[run_id]
    purpose = f" · mục đích `{purposes[run_id]}`" if run_id in purposes else ""
    st.caption(f"Run `{run_id}` · replay `{_get(row, 'replay_version')}` · trạng thái `{_get(row, 'status')}`{purpose}")
    details = cache.run_details(cfg, run_id)
    recon, flow, restart, report = (details["reconciliation"], details["flow_counts"],
                                    details["restart_test"], details["run_report"])

    # --- Kết quả đối chiếu: tổng thể vs từng phép kiểm tra -------------------------------------
    st.subheader("Reconciliation")
    overall = _get(row, "reconciliation")
    verdict = report.data.get("verdict") if report.ok else None
    a, b, c = st.columns(3)
    with a:
        st.caption("Kết quả tổng thể (streaming_metrics.csv)")
        ui.check_badge(overall)
    with b:
        st.caption("Verdict trong run_<run_id>.json")
        ui.check_badge(verdict) if verdict else st.badge("Không có", icon=":material/link_off:", color="gray")
    with c:
        st.caption("Từng phép kiểm tra")
        if recon.ok:
            n_pass = int(recon.data.result.eq("PASS").sum())
            n = len(recon.data)
            ui.check_badge("PASS" if n_pass == n else "FAIL", prefix=f"{n_pass}/{n} ")
        else:
            st.badge(ui.STATUS_UI[recon.status][0], icon=":material/link_off:", color="gray")

    if recon.ok:
        all_pass = bool(recon.data.result.eq("PASS").all())
        if (overall == "PASS") != all_pass or (verdict is not None and verdict != overall):
            st.error("Kết quả tổng thể không khớp với từng phép kiểm tra hoặc với run report. Cần kiểm tra lại run Streaming.",
                     icon=":material/error:")
        ui.show_warnings(recon)
        with st.expander(f"Chi tiết {len(recon.data)} phép kiểm tra reconciliation", expanded=not all_pass):
            _checks_table(recon.data)
    else:
        ui.source_panel(recon)

    # --- Luồng bản ghi ----------------------------------------------------------------------
    st.subheader("Luồng bản ghi của run")
    if flow.ok:
        f = flow.data
        ui.metric_row([
            ("Producer gửi", _step(f, "produced")),
            ("Kafka xác nhận", _step(f, "delivered")),
            ("Spark đọc vào", _step(f, "spark_read"), "{:,.0f}", "", "Tổng các batch (lần thực thi cuối)"),
            ("Thuộc run (đã xử lý)", _step(f, "this_run"), "{:,.0f}", "", "Header run_id = run này"),
        ])
        ui.metric_row([
            ("Valid", _step(f, "valid")),
            ("Quarantine", _step(f, "quarantine")),
            ("Bỏ qua (không thuộc run)", _step(f, "skipped")),
            ("Producer gửi lỗi", _step(f, "producer_failed")),
        ])
        ui.show_warnings(flow)
        with st.expander("Bảng flow counts đầy đủ"):
            st.dataframe(f.rename(columns={"step_no": "Bước", "step": "Mô tả", "count": "Số bản ghi"}), hide_index=True)
    else:
        ui.source_panel(flow)
        ui.metric_row([("Producer gửi", _get(row, "producer_sent")),
                       ("Thuộc run (đã xử lý)", _get(row, "records_this_run")),
                       ("Valid", _get(row, "records_valid")), ("Quarantine", _get(row, "records_quarantine"))])
    if report.ok and report.data.get("quarantine_reasons"):
        st.caption("Lý do quarantine (run report)")
        st.json(report.data["quarantine_reasons"])

    # --- Hiệu năng -------------------------------------------------------------------------
    st.subheader("Hiệu năng")
    restarts = _get(row, "query_restarts")
    if restarts and restarts > 0:
        st.warning(f"Run này có {int(restarts)} lần khởi động lại query. Khoảng đo gồm cả thời gian dừng, nên latency "
                   "cao hơn run bình thường (định nghĩa trong docs/streaming_metrics.md).", icon=":material/restart_alt:")
    ui.metric_row([
        ("Throughput toàn luồng", _get(row, "throughput_overall_rps"), "{:,.0f}", " rec/s",
         "records_this_run / wall_time_s; bị giới hạn bởi tốc độ phát của Producer"),
        ("Throughput xử lý Spark", _get(row, "throughput_processing_rps"), "{:,.0f}", " rec/s",
         "records_this_run / tổng processing time"),
        ("Producer đạt", _get(row, "producer_achieved_rate_rps"), "{:,.0f}", " rec/s"),
        ("Batch có dữ liệu / lần thực thi", _ratio(_get(row, "batches"), _get(row, "batch_executions")), "{}", "",
         "Lần thực thi > số batch nghĩa là có batch được chạy lại"),
    ])
    ui.metric_row([
        ("Processing p50", _get(row, "processing_time_p50_s"), "{:,.2f}", " s"),
        ("Processing p95", _get(row, "processing_time_p95_s"), "{:,.2f}", " s"),
        ("End-to-end p50", _get(row, "e2e_latency_p50_ms"), "{:,.0f}", " ms", "Producer gửi → batch ghi xong"),
        ("End-to-end p95", _get(row, "e2e_latency_p95_ms"), "{:,.0f}", " ms"),
    ])
    st.caption(f"Khoảng đo: {ui.utc(_get(row, 'measure_start_utc'))} → {ui.utc(_get(row, 'measure_end_utc'))} · "
               f"trigger {ui.fmt_num(_get(row, 'trigger_interval_s'), '{:g}')} s · "
               f"maxOffsetsPerTrigger {ui.fmt_num(_get(row, 'max_offsets_per_trigger'))}. "
               "Percentile là xấp xỉ (percentile_approx).")

    batch = details["batch_metrics"]
    if batch.ok:
        ui.show_chart(charts.bar_by_category(batch.data.assign(batch=batch.data.batch_id.astype(int).astype(str)),
                                               "batch", "processing_time_s", title="Processing time theo batch",
                                               value_title="giây", fmt=",.2f", sort_desc=False),
                        use_container_width=True)
    else:
        ui.source_panel(batch, display_path=cfg.display_path(cfg.streaming_runs_dir / run_id / "metrics"),
                        blocker="Chia sẻ thư mục run (data/streaming/runs/<run_id>/) nếu cần biểu đồ theo batch")

    if details["figure"] is not None:
        with st.expander("Hình đánh giá run do notebook Streaming tạo"):
            st.image(str(details["figure"]), caption=cfg.display_path(details["figure"]))

    if restart.ok:
        st.subheader("Restart test")
        n_pass = int(restart.data.result.eq("PASS").sum())
        ui.check_badge("PASS" if n_pass == len(restart.data) else "FAIL", prefix=f"{n_pass}/{len(restart.data)} ")
        with st.expander("Chi tiết restart test"):
            _checks_table(restart.data)

    lineage = details["silver_lineage"]
    st.subheader("Nối về Silver")
    if lineage.ok:
        n_pass = int(lineage.data.result.eq("PASS").sum())
        ui.check_badge("PASS" if n_pass == len(lineage.data) else "FAIL", prefix=f"{n_pass}/{len(lineage.data)} ")
        st.caption("Mỗi `_event_id` của run phải nối về đúng một dòng Silver bằng tên file + `_source_row`, và 55 cột "
                   "phải giống hệt. Đây là khóa truy vết dùng chung giữa Batch, Streaming và Detection. "
                   "Báo cáo do notebook Streaming 08 tạo.")
        ui.show_warnings(lineage)
        with st.expander(f"Chi tiết {len(lineage.data)} phép kiểm tra nối Silver",
                         expanded=not bool(lineage.data.result.eq("PASS").all())):
            _checks_table(lineage.data)
    else:
        st.caption("Run này chưa có báo cáo nối về Silver (thường là run có tập replay dựng từ Raw, trước 15/12).")
        ui.source_panel(lineage)

    # --- So sánh các run ---------------------------------------------------------------------
    st.subheader("So sánh các run")
    table_cols = [c for c in ["run_id", "replay_version", "status", "reconciliation", "query_restarts",
                              "records_this_run", "records_valid", "records_quarantine", "throughput_overall_rps",
                              "e2e_latency_p95_ms", "processing_time_p95_s", "measure_start_utc"] if c in filtered]
    st.dataframe(filtered[table_cols], hide_index=True,
                 column_config={**{c: st.column_config.NumberColumn(format="localized")
                                   for c in table_cols if c not in ("run_id", "replay_version", "status",
                                                                    "reconciliation", "measure_start_utc")},
                                "measure_start_utc": st.column_config.DatetimeColumn("measure_start (UTC)",
                                                                                     format="YYYY-MM-DD HH:mm:ss")})
    specs = [
            ("throughput_overall_rps", "Throughput toàn luồng", "bản ghi/giây", ",.0f"),
            ("e2e_latency_p95_ms", "End-to-end latency p95", "ms", ",.0f"),
            ("processing_time_p95_s", "Processing time p95", "giây", ",.2f")]
    for col, (value, title, unit, fmt) in zip(st.tabs([s[1] for s in specs]), specs):
        with col:
            if value in filtered and filtered[value].notna().any():
                ui.show_chart(charts.runs_bar(filtered, value, title=title, value_title=unit, fmt=fmt),
                                use_container_width=True)
            else:
                st.info(f"{title}: không có dữ liệu", icon=":material/link_off:")
