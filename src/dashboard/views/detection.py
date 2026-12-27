"""Trang 2: Detection. Hiển thị kết quả `select` v2 (Silver), lượt chấm Test một lần của v2 (D18)
và baseline v1 (POC Raw), chỉ đọc.

Không tạo kết quả Detection mới, không tự chấm Test. Ground truth (Label) và dự đoán của rule được
gọi tên tách biệt; không gọi Label=1 là alert.
"""
from __future__ import annotations

import pandas as pd
import streamlit as st

from ..config import DashboardConfig
from ..ui import cache, charts
from ..ui import components as ui

LIMITATIONS = [
    "Chỉ là mẫu POC trên Raw: 8/67 file, 100.000 dòng; không đại diện toàn bộ 66,9 triệu flow.",
    "Rule được chọn trên chính Validation này (validation-tuned), nên metric có selection optimism; "
    "Validation v1 không còn là holdout.",
    "Test chưa được chấm. Không có kết quả đánh giá độc lập.",
    "Validation nằm trọn trong giai đoạn 2019-04 và có category `injection` chưa xuất hiện ở Train.",
    "Kết quả âm chỉ áp dụng cho grid 57 cấu hình hữu hạn; không chứng minh mọi rule per-flow đều thất bại.",
    "Giả thuyết chưa xác minh: một phần Benign SYN-only giai đoạn 2019-04 có thể là quét nền không gán nhãn "
    "(label noise), làm FPR/precision đo được có trần.",
]


V2_TABLE = ["id", "family", "TP", "FP", "precision", "recall", "fpr"]
LEVEL_NAMES = {"primary": "Chính (dùng để chọn)", "secondary_1": "Phụ 1 (chỉ báo cáo)",
               "secondary_2": "Phụ 2 (chỉ báo cáo)"}


def render(cfg: DashboardConfig) -> None:
    ui.page_header("Detection", "Rule-based baseline theo từng flow. Kết quả nghiên cứu, không phải detector đang chạy.")
    v2, v1 = st.tabs(["v2 · Silver (kết quả hiện tại)", "v1 · POC trên Raw (lịch sử)"])
    with v2:
        _render_v2(cfg)
    with v1:
        _render_v1(cfg)


def _render_v2(cfg: DashboardConfig) -> None:
    res = cache.detection_v2(cfg)
    if not res.ok:
        ui.source_panel(res)
        return
    ui.show_warnings(res)
    d = res.data
    raw, primary, levels = d["raw"], d["primary"], d["levels"]
    val, comp = raw["labels"]["validation"], raw["validation_attack_composition"]
    if raw["selected_rule_id"] is None:
        st.warning(f"**Kết quả âm: không chọn rule nào.** {primary['n_passing']}/{raw['candidates']['generated']} "
                   f"ứng viên đạt mức chính (FPR ≤ {primary['fpr_max']:.0%}, Recall ≥ {primary['recall_min']:.0%}). "
                   "Tiêu chí đã khoá trước khi chạy và không nới sau khi xem số.", icon=":material/science:")
    test = cache.detection_v2_test(cfg)
    ui.metric_row([("Ứng viên đã thử", raw["candidates"]["generated"]),
                   ("Đạt mức chính", primary["n_passing"]),
                   ("Flow Validation", val["rows"]),
                   ("Tỷ lệ Attack", val["attack_share"], "{:.1%}"),
                   ("Test đã chấm", "1 lần" if test.ok else "Không", "{}")])

    st.subheader("Kết quả theo từng mức")
    show = levels.assign(level=levels.level.map(LEVEL_NAMES).fillna(levels.level), rule=levels.rule.fillna("—"))
    pct = {c: st.column_config.NumberColumn(n, format="percent") for c, n in
           [("fpr_max", "FPR tối đa"), ("recall_min", "Recall tối thiểu"), ("precision", "Precision"),
            ("recall", "Recall"), ("fpr", "FPR")]}
    st.dataframe(show[["level", "fpr_max", "recall_min", "n_passing", "fpr", "recall", "precision", "rule"]],
                 hide_index=True,
                 column_config={"level": "Mức", "n_passing": "Số rule đạt", "rule": "Rule tốt nhất", **pct})
    st.caption("Mức phụ chỉ để đọc kết quả, không dùng để chọn rule thay thế (docs/DECISIONS.md D13, D16). "
               "Recall và FPR tính theo flow.")

    _render_v2_test(cfg, test)

    st.subheader(f"{raw['candidates']['generated']} ứng viên: Recall và FPR trên Validation")
    results = d["results"].assign(feasible=d["results"].fpr.le(primary["fpr_max"]))
    ui.show_chart(charts.recall_fpr_scatter(results, "", primary["fpr_max"], max_fpr=0.05))
    st.caption(f"Vùng FPR ≤ 5%: {int(results.fpr.le(0.05).sum())}/{len(results)} ứng viên. Muốn đạt mức chính, điểm phải "
               f"nằm bên trái đường cap và có Recall ≥ {primary['recall_min']:.0%}.")
    with st.expander("Bảng ứng viên"):
        cols = [*V2_TABLE, *[c for c in results if c.startswith("pass_")]]
        st.dataframe(results[cols].sort_values("recall", ascending=False), hide_index=True,
                     column_config={c: st.column_config.NumberColumn(format="%.4f") for c in ["precision", "recall", "fpr"]})

    if d["per_attack"]:
        st.subheader("Recall theo nhãn Attack (rule tốt nhất của mức phụ)")
        for col, (level, table) in zip(st.columns(len(d["per_attack"])), d["per_attack"].items()):
            with col:
                st.markdown(f"**{LEVEL_NAMES.get(level, level)}**")
                st.dataframe(table, hide_index=True, column_config={
                    "n": "Flow", "detected": "Bắt được", "seen_in_train": "Nhãn có trong Train",
                    "recall": st.column_config.NumberColumn("Recall", format="percent")})

    with st.expander("Hạn chế cần nêu khi trình bày", expanded=True):
        unseen = comp["unseen_exact_labels"]
        st.markdown("\n".join(f"- {x}" for x in [
            *raw["reporting_notes"],
            f"{unseen:,}/{val['attack']:,} flow Attack của Validation mang nhãn chưa có trong Train.",
            "Kết quả âm chỉ áp dụng cho các ứng viên đã thử; không chứng minh mọi rule hay mọi phương pháp đều thất bại.",
            ("Test chấm một lần cho 2 rule mức phụ, đọc từ Raw sau khi chứng minh Raw ≡ Silver từng dòng; "
             "kết luận âm không đổi (D18)." if test.ok else "Test chưa được chấm vì không có rule được chọn.")]))
    st.caption(f"Lượt `{raw['selection_run_id']}` · protocol sha256 `{raw['protocol']['sha256'][:16]}…` · "
               f"nguồn `{cfg.display_path(cfg.detection_v2_dir)}`")


def _render_v2_test(cfg: DashboardConfig, test) -> None:
    st.subheader("Chấm Test một lần: 2 rule mức phụ đã khoá")
    if not test.ok:
        ui.source_panel(test, display_path=cfg.display_path(cfg.detection_v2_test_dir))
        return
    ui.show_warnings(test)
    raw, cmp_, att = test.data["raw"], test.data["comparison"], test.data["per_attack"]
    lab, eq = raw["test_labels"], raw["equivalence_raw_vs_silver"]
    st.info("Chỉ để báo cáo: Test **không** dùng để chọn hay nâng rule, kết luận âm giữ nguyên (docs/DECISIONS.md D18). "
            f"Test = {lab['rows']:,} flow từ {raw['raw_files_with_test_rows']} file, {lab['attack_share']:.1%} Attack; "
            f"đọc từ Raw sau khi so Raw ≡ Silver trên {eq['rows_compared']:,} dòng: **{eq['result']}**.",
            icon=":material/lock:")
    show = cmp_.assign(level=cmp_.level.map(LEVEL_NAMES).fillna(cmp_.level),
                       meets_level=cmp_.meets_level.map({True: "có", False: "không"}))
    pct = {c: st.column_config.NumberColumn(n, format="percent") for c, n in
           [("fpr", "FPR"), ("recall", "Recall"), ("precision", "Precision"), ("f1", "F1"),
            ("worst_source_fpr", "FPR file tệ nhất")]}
    st.dataframe(show[["level", "set", "fpr", "recall", "precision", "f1", "worst_source_fpr", "meets_level"]],
                 hide_index=True, column_config={"level": "Rule", "set": "Tập", "meets_level": "Đạt mức của nó",
                                                 **pct})
    piv = att.pivot_table(index=["Attack", "n", "seen_in_train"], columns="level", values="recall").reset_index()
    piv = piv.sort_values("n", ascending=False).rename(columns={k: LEVEL_NAMES.get(k, k) for k in LEVEL_NAMES})
    piv["n"] = piv["n"].map("{:,}".format)
    st.dataframe(piv, hide_index=True, column_config={
        "n": "Flow", "seen_in_train": "Nhãn có trong Train",
        **{v: st.column_config.NumberColumn(v, format="percent") for v in LEVEL_NAMES.values()}})
    st.caption(f"Lượt `{raw['test_run_id']}` · chọn rule ở lượt `{raw['selection']['run_id']}` · "
               f"nguồn `{cfg.display_path(cfg.detection_v2_test_dir)}`")


def _render_v1(cfg: DashboardConfig) -> None:
    st.caption("Rule-based baseline v1 trên mẫu Raw. Nguồn: notebooks/detection/baseline_config.json.")
    res = cache.baseline(cfg)
    if not res.ok:
        ui.source_panel(res, display_path=cfg.display_path(cfg.detection_baseline))
        return
    d = res.data
    st.warning(f"**{d['status_label']}**. Đây là kết quả nghiên cứu, không phải detector đang chạy và không sinh alert.",
               icon=":material/science:")
    ui.show_warnings(res)

    raw, sel, stats = d["raw"], d["selected"], d["feasible_stats"]
    split = raw["split"]
    counts = split.get("counts", {})
    n_attack, n_benign = sel["TP"] + sel["FN"], sel["TN"] + sel["FP"]

    # --- Kết luận -----------------------------------------------------------------------------
    st.subheader("Kết luận: baseline v1 cho kết quả âm")
    st.markdown(
        f"- Rule được chọn **`{d['selected_rule_text']}`** chỉ nhận đúng **{sel['TP']:,}/{n_attack:,}** flow "
        f"Attack của Validation (Recall {sel['recall']:.2%}), dù FPR {sel['fpr']:.2%} đạt cap.\n"
        f"- Trong {stats['candidates']} cấu hình đã thử, {ui.fmt_num(stats['feasible'])} đạt cap FPR và "
        f"{ui.fmt_num(stats['feasible_zero_tp'])} trong số đó có 0 TP. Tiêu chí chọn chỉ yêu cầu TP > 0, "
        "không có Recall tối thiểu, nên chọn ra một rule gần như luôn dự đoán Benign.\n"
        "- **Không phù hợp triển khai.** Không chạy lại hay chọn thêm ngưỡng trên Validation v1 "
        "(docs/DECISIONS.md D11, D13).")

    # --- Metric của rule được chọn -----------------------------------------------------------
    st.subheader("Metric trên Validation (tập dùng để chọn rule)")
    ui.metric_row([
        ("Precision", sel["precision"], "{:.2%}"),
        ("Recall", sel["recall"], "{:.2%}"),
        ("F1", sel["f1"], "{:.4f}"),
        ("FPR (trên Benign)", sel["fpr"], "{:.2%}"),
        ("Tỷ lệ dự đoán Attack", sel.get("alert_rate"), "{:.2%}", "", "(TP+FP)/N, không phải alert vận hành"),
    ])
    left, right = st.columns([3, 2])
    with left:
        ui.show_chart(charts.confusion_matrix(sel), use_container_width=True)
    with right:
        st.markdown("**Phạm vi đánh giá**")
        st.markdown(
            f"- Validation: **{counts.get('validation', 0):,}** flow ({n_benign:,} Benign, {n_attack:,} Attack; "
            f"tỷ lệ Attack {n_attack / max(n_attack + n_benign, 1):.1%}, khác Train)\n"
            f"- Khoảng thời gian: {ui.utc(pd.to_datetime(split['validation_cutoff_ms'], unit='ms', utc=True))} → "
            f"trước {ui.utc(pd.to_datetime(split['test_cutoff_ms'], unit='ms', utc=True))}\n"
            f"- Test đã chấm: **{'Có' if split.get('test_evaluated') else 'Không'}** "
            f"({counts.get('test_reserved_uninspected', 0):,} dòng giữ kín)\n"
            f"- Mẫu: {raw['sampling'].get('n_files')} file, {raw['sampling'].get('rows', 0):,} dòng, seed {raw['sampling'].get('seed')}\n"
            f"- Chính sách chọn: FPR ≤ {raw['selection_policy'].get('fpr_cap', float('nan')):.0%} toàn tập, "
            f"≤ {raw['selection_policy'].get('source_fpr_cap', float('nan')):.0%} mỗi file có ≥ "
            f"{raw['selection_policy'].get('source_min_benign')} Benign")
        integ = d["integrity"]
        if integ["matches_split_v1"]:
            st.badge("SHA256 khớp bản v1 đã đóng băng", icon=":material/verified:", color="green")
        elif integ["split_v1_found"]:
            st.badge("SHA256 khác bản v1 đã đóng băng", icon=":material/warning:", color="orange")
        else:
            st.badge("Không tìm thấy split_v1.json để đối chiếu", icon=":material/help:", color="gray")
        st.caption(f"sha256 `{integ['sha256'][:16]}…` · status `{raw['status']}` · version `{raw['version']}`")

    with st.expander("Hạn chế cần nêu khi trình bày", expanded=True):
        st.markdown("\n".join(f"- {x}" for x in LIMITATIONS))

    # --- Tất cả cấu hình -----------------------------------------------------------------------
    st.subheader("57 cấu hình đã thử: Recall và FPR trên Validation")
    st.caption("Mỗi điểm là một cấu hình rule. Không có cấu hình nào đạt cả FPR thấp lẫn Recall đáng kể. "
               "Chỉ để giải thích kết quả v1, không dùng để chọn lại rule.")
    results = d["results"]
    zoom = st.toggle("Phóng to vùng FPR ≤ 5%", value=False)
    ui.show_chart(charts.recall_fpr_scatter(results, raw["selected_id"], raw["selection_policy"].get("fpr_cap"),
                                              max_fpr=0.05 if zoom else None), use_container_width=True)
    only_feasible = st.checkbox("Chỉ hiện cấu hình đạt cap FPR", value=False)
    table = results[results.feasible] if only_feasible and "feasible" in results else results
    cols = [c for c in ["id", "conditions", "TP", "FP", "FN", "TN", "precision", "recall", "f1", "fpr",
                        "worst_eligible_source_fpr", "feasible"] if c in table]
    st.dataframe(table[cols].sort_values(["recall"], ascending=False), hide_index=True,
                 column_config={c: st.column_config.NumberColumn(format="%.4f")
                                for c in ["precision", "recall", "f1", "fpr", "worst_eligible_source_fpr"]})

    # --- Recall theo category và theo file -------------------------------------------------------
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Recall theo category (rule được chọn)**")
        cat = d["categories"]
        if not cat.empty:
            st.dataframe(cat, hide_index=True,
                         column_config={"recall": st.column_config.NumberColumn(format="%.4f")})
            st.caption("`seen_in_train = False`: category không có trong Train.")
        else:
            st.info("Không có selected_category_metrics trong JSON.", icon=":material/link_off:")
    with c2:
        st.markdown("**Metric theo file nguồn (rule được chọn)**")
        src = d["sources"]
        if not src.empty:
            keep = [c for c in ["source_file", "benign", "attack", "TP", "FP", "recall", "fpr"] if c in src]
            st.dataframe(src[keep], hide_index=True,
                         column_config={c: st.column_config.NumberColumn(format="%.4f") for c in ["recall", "fpr"]})
            st.caption("File chỉ là proxy phân vùng vật lý, không định danh chắc chắn dataset nguồn.")
        else:
            st.info("Không có selected_source_metrics trong JSON.", icon=":material/link_off:")
