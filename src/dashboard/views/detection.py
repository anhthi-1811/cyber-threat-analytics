"""Trang 2: Detection. Hiển thị baseline v1 lịch sử từ baseline_config.json (chỉ đọc).

Không tạo kết quả Detection mới, không chấm Test. Ground truth (Label) và dự đoán của rule được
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


def render(cfg: DashboardConfig) -> None:
    ui.page_header("Detection",
                   "Rule-based baseline v1 trên mẫu Raw. Nguồn: notebooks/detection/baseline_config.json.")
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
