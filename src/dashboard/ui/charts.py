"""Biểu đồ Altair dùng chung.

Màu theo skill dataviz (palette tham chiếu, đã chạy validator): Benign = slot 1 (xanh dương),
Attack ground truth = slot 2 (cam). Hai màu qua kiểm tra CVD ở cả light/dark; cam < 3:1 trên nền
sáng nên mọi biểu đồ đi kèm bảng số liệu hoặc nhãn trực tiếp. Một trục y cho mỗi biểu đồ.

Tiêu đề KHÔNG đặt trong Vega-Lite: với Streamlit 1.50, chart có title + height cố định bị bóp vùng vẽ
(đã kiểm chứng). Tiêu đề lưu ở usermeta và được components.show_chart hiển thị bằng Streamlit.
"""
from __future__ import annotations

from typing import Optional

import altair as alt
import pandas as pd

BENIGN = "#257de0"
ATTACK = "#f47230"
NEUTRAL = "#9c9c9c"
SELECTED = "#6a4ce2"  # slot 7 (violet): đánh dấu rule được chọn, đọc được trên nền sáng và tối
SEQ_LOW, SEQ_HIGH = "#cce3fd", "#1757ac"
UTC_LABEL = "Giờ (UTC)"
LABEL_SCALE = alt.Scale(domain=["Benign (Label=0)", "Attack (Label=1)"], range=[BENIGN, ATTACK])


def _utc_x(time_col: str) -> alt.X:
    """Trục thời gian UTC. Mặc định Vega vẽ theo múi giờ của trình duyệt, nên phải đặt scale utc."""
    return alt.X(f"{time_col}:T", title="Thời gian (UTC)", scale=alt.Scale(type="utc"),
                 axis=alt.Axis(format="%Y-%m-%d %H:%M", labelOverlap=True, tickCount=8))


def _with_utc_text(df: pd.DataFrame, time_col: str) -> pd.DataFrame:
    return df.assign(**{UTC_LABEL: pd.to_datetime(df[time_col], utc=True).dt.strftime("%Y-%m-%d %H:%M")})


def label_name(series: pd.Series) -> pd.Series:
    return series.map({0: "Benign (Label=0)", 1: "Attack (Label=1)"})


def bar_by_category(df: pd.DataFrame, cat: str, value: str, *, title: str, value_title: str,
                    color: str = BENIGN, fmt: str = ",.0f", sort_desc: bool = True,
                    tooltip_extra: Optional[list] = None) -> alt.Chart:
    """Thanh ngang, một chuỗi (không cần legend), nhãn giá trị ở đầu thanh."""
    order = "-x" if sort_desc else None
    base = alt.Chart(df).encode(
        y=alt.Y(f"{cat}:N", sort=order, title=None, scale=alt.Scale(paddingInner=0.35),
                axis=alt.Axis(labelLimit=260, labelOverlap=False)),
        x=alt.X(f"{value}:Q", title=value_title, axis=alt.Axis(format=fmt, grid=True, labelOverlap=True),
                # chừa chỗ bên phải cho nhãn giá trị, nếu không nhãn của thanh dài nhất bị cắt
                scale=alt.Scale(domain=[0, float(df[value].max()) * 1.25 or 1])),
        tooltip=[alt.Tooltip(f"{cat}:N"), alt.Tooltip(f"{value}:Q", format=fmt)] + (tooltip_extra or []),
    )
    bars = base.mark_bar(color=color, cornerRadiusEnd=4)
    labels = base.mark_text(align="left", dx=4, color=NEUTRAL).encode(text=alt.Text(f"{value}:Q", format=fmt))
    return (bars + labels).properties(height=max(100, 48 * df[cat].nunique()), usermeta={"title": title})


def confusion_matrix(sel: dict) -> alt.Chart:
    cells = pd.DataFrame([
        {"Ground truth": "Benign (Label=0)", "Rule prediction": "Dự đoán Benign", "kind": "TN", "count": sel["TN"]},
        {"Ground truth": "Benign (Label=0)", "Rule prediction": "Dự đoán Attack", "kind": "FP", "count": sel["FP"]},
        {"Ground truth": "Attack (Label=1)", "Rule prediction": "Dự đoán Benign", "kind": "FN", "count": sel["FN"]},
        {"Ground truth": "Attack (Label=1)", "Rule prediction": "Dự đoán Attack", "kind": "TP", "count": sel["TP"]},
    ])
    cells["text"] = cells.kind + " = " + cells["count"].map("{:,.0f}".format)
    cells["dark"] = cells["count"] > cells["count"].max() / 2
    base = alt.Chart(cells).encode(
        x=alt.X("Rule prediction:N", sort=["Dự đoán Benign", "Dự đoán Attack"], title="Dự đoán của rule",
                axis=alt.Axis(labelAngle=0, orient="top")),
        y=alt.Y("Ground truth:N", sort=["Benign (Label=0)", "Attack (Label=1)"], title="Nhãn thật (ground truth)"),
    )
    rect = base.mark_rect(cornerRadius=4, stroke="white", strokeWidth=2).encode(
        color=alt.Color("count:Q", scale=alt.Scale(range=[SEQ_LOW, SEQ_HIGH]), legend=None),
        tooltip=["kind:N", alt.Tooltip("count:Q", format=",.0f")])
    text = base.mark_text(fontSize=16, fontWeight="bold").encode(
        text="text:N", color=alt.condition("datum.dark", alt.value("white"), alt.value("#191919")))
    return (rect + text).properties(height=220)


def recall_fpr_scatter(results: pd.DataFrame, selected_id: str, fpr_cap: Optional[float],
                       max_fpr: Optional[float] = None) -> alt.Chart:
    df = results.copy()
    df["Trạng thái"] = df.get("feasible", pd.Series(False, index=df.index)).map(
        {True: "Đạt cap FPR", False: "Vượt cap FPR"})
    df["Được chọn"] = df.id.eq(selected_id)
    if max_fpr is not None:
        df = df[df.fpr.le(max_fpr)]
    x_scale = alt.Scale(domain=[0, max_fpr]) if max_fpr is not None else alt.Scale(domain=[0, 1])
    base = alt.Chart(df).encode(
        x=alt.X("fpr:Q", title="FPR trên Validation", scale=x_scale, axis=alt.Axis(format=".1%")),
        y=alt.Y("recall:Q", title="Recall trên Validation", scale=alt.Scale(domain=[0, 1]), axis=alt.Axis(format=".0%")),
        tooltip=["id:N", alt.Tooltip("recall:Q", format=".2%"), alt.Tooltip("fpr:Q", format=".2%"),
                 alt.Tooltip("precision:Q", format=".2%"), "TP:Q", "FP:Q", "Trạng thái:N"],
    )
    pts = base.mark_circle(size=90, opacity=0.85, stroke="white", strokeWidth=2).encode(
        color=alt.Color("Trạng thái:N", scale=alt.Scale(domain=["Đạt cap FPR", "Vượt cap FPR"],
                                                       range=[BENIGN, NEUTRAL]),
                        legend=alt.Legend(orient="top", title=None)))
    sel = base.transform_filter("datum['Được chọn']").mark_point(size=320, shape="diamond", filled=False,
                                                                  strokeWidth=2.5, color=SELECTED)
    sel_label = base.transform_filter("datum['Được chọn']").mark_text(align="left", dx=12, dy=-8).encode(
        text=alt.value("rule được chọn"))
    layers = [pts, sel, sel_label]
    if fpr_cap is not None:
        cap = alt.Chart(pd.DataFrame({"fpr": [fpr_cap]})).mark_rule(strokeDash=[4, 4], color="#666666").encode(x="fpr:Q")
        cap_text = alt.Chart(pd.DataFrame({"fpr": [fpr_cap], "y": [0.97]})).mark_text(
            align="left", dx=4, color="#666666").encode(x="fpr:Q", y="y:Q", text=alt.value(f"cap FPR {fpr_cap:.0%}"))
        layers += [cap, cap_text]
    return alt.layer(*layers).properties(height=360)


def runs_bar(df: pd.DataFrame, value: str, *, title: str, value_title: str, fmt: str = ",.1f") -> alt.Chart:
    """So sánh một chỉ số giữa các run (một chỉ số mỗi biểu đồ, không dual-axis)."""
    data = df[["run_id", value, "query_restarts"]].copy() if "query_restarts" in df else df[["run_id", value]].copy()
    data = data.dropna(subset=[value])
    return bar_by_category(data, "run_id", value, title=title, value_title=value_title, fmt=fmt, sort_desc=False,
                           tooltip_extra=[alt.Tooltip("query_restarts:Q", title="query_restarts")]
                           if "query_restarts" in data else None)


def label_time_series(df: pd.DataFrame, time_col: str, value: str, *, title: str, y_title: str) -> alt.Chart:
    data = _with_utc_text(df, time_col)
    data["Nhãn"] = label_name(data["Label"])
    hover = alt.selection_point(fields=[time_col], nearest=True, on="pointerover", empty=False)
    base = alt.Chart(data).encode(x=_utc_x(time_col))
    lines = base.mark_line(strokeWidth=2).encode(
        y=alt.Y(f"{value}:Q", title=y_title, axis=alt.Axis(format=",.0f")),
        color=alt.Color("Nhãn:N", scale=LABEL_SCALE, legend=alt.Legend(orient="top", title=None)))
    points = base.mark_circle(size=64).encode(
        y=f"{value}:Q", color=alt.Color("Nhãn:N", scale=LABEL_SCALE, legend=None),
        opacity=alt.condition(hover, alt.value(1), alt.value(0)),
        tooltip=[f"{UTC_LABEL}:N", "Nhãn:N",
                 alt.Tooltip(f"{value}:Q", format=",.0f")]).add_params(hover)
    rule = base.mark_rule(color="#9c9c9c").encode(opacity=alt.condition(hover, alt.value(0.6), alt.value(0))).transform_filter(hover)
    return (lines + points + rule).properties(height=300, usermeta={"title": title})


def single_time_series(df: pd.DataFrame, time_col: str, value: str, *, title: str, y_title: str,
                       color: str = ATTACK) -> alt.Chart:
    hover = alt.selection_point(fields=[time_col], nearest=True, on="pointerover", empty=False)
    base = alt.Chart(_with_utc_text(df, time_col)).encode(x=_utc_x(time_col))
    line = base.mark_line(strokeWidth=2, color=color).encode(y=alt.Y(f"{value}:Q", title=y_title, axis=alt.Axis(format=",.0f")))
    pts = base.mark_circle(size=64, color=color).encode(
        y=f"{value}:Q", opacity=alt.condition(hover, alt.value(1), alt.value(0)),
        tooltip=[f"{UTC_LABEL}:N", alt.Tooltip(f"{value}:Q", format=",.0f")]
    ).add_params(hover)
    return (line + pts).properties(height=280, usermeta={"title": title})
