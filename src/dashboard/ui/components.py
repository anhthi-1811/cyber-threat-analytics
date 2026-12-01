"""Thành phần giao diện dùng chung: trạng thái nguồn, banner phạm vi, ô số liệu."""
from __future__ import annotations

import math
from pathlib import Path
from typing import Iterable, Optional, Sequence

import pandas as pd
import streamlit as st

from ..data.base import SourceResult, Status

# Trạng thái luôn có icon + chữ, không dựa vào màu.
STATUS_UI = {
    Status.OK: ("Đã kết nối", ":material/check_circle:", "green"),
    Status.NOT_CONNECTED: ("Chưa kết nối", ":material/link_off:", "gray"),
    Status.EMPTY: ("Không có dữ liệu", ":material/inbox:", "gray"),
    Status.SCHEMA_ERROR: ("Schema không khớp", ":material/warning:", "orange"),
    Status.ERROR: ("Lỗi đọc dữ liệu", ":material/error:", "red"),
}
CHECK_UI = {"PASS": ("PASS", ":material/check_circle:", "green"),
            "FAIL": ("FAIL", ":material/cancel:", "red"),
            "UNKNOWN": ("Không rõ", ":material/help:", "gray")}
NA = "—"


def _relative(path: str) -> str:
    from ..config import load_config
    return load_config().display_path(Path(path))


def page_header(title: str, subtitle: str) -> None:
    st.title(title)
    st.caption(subtitle)


def status_badge(result: SourceResult) -> None:
    label, icon, color = STATUS_UI[result.status]
    st.badge(f"{result.name}: {label}", icon=icon, color=color)


def check_badge(value: Optional[str], prefix: str = "") -> None:
    key = (value or "UNKNOWN").upper()
    label, icon, color = CHECK_UI.get(key, CHECK_UI["UNKNOWN"])
    st.badge(f"{prefix}{label}", icon=icon, color=color)


def source_panel(result: SourceResult, *, expected: Optional[Sequence[str]] = None,
                 blocker: Optional[str] = None, display_path: Optional[str] = None) -> None:
    """Giải thích vì sao một nguồn chưa hiển thị được. Không bao giờ thay bằng số giả."""
    label, _, _ = STATUS_UI[result.status]
    lines = [f"**{result.name}: {label}.** {result.message}".strip()]
    if display_path or result.path:
        lines.append(f"Đường dẫn: `{display_path or _relative(result.path)}`")
    if expected:
        lines.append("Cột cần có: " + ", ".join(f"`{c}`" for c in expected))
    if blocker:
        lines.append(f"Đang chờ: {blocker}")
    body = "  \n".join(lines)
    if result.status in (Status.SCHEMA_ERROR, Status.ERROR):
        st.error(body, icon=":material/error:")
    else:
        st.info(body, icon=":material/link_off:")


def show_warnings(result: SourceResult) -> None:
    for w in result.warnings:
        st.warning(w, icon=":material/warning:")


def scope_note(text: str) -> None:
    st.info(text, icon=":material/info:")


def _is_missing(value) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NA


def fmt_num(value, fmt: str = "{:,.0f}", suffix: str = "") -> str:
    if _is_missing(value):
        return NA
    try:
        return fmt.format(value) + suffix
    except (TypeError, ValueError):
        return str(value)


def metric(label: str, value, fmt: str = "{:,.0f}", suffix: str = "", help: Optional[str] = None) -> None:
    text = fmt_num(value, fmt, suffix)
    if text == NA:
        help = (help + " · " if help else "") + "Không có dữ liệu trong nguồn"
    st.metric(label, text, help=help, border=True)


def metric_row(items: Iterable[tuple]) -> None:
    items = list(items)
    for col, item in zip(st.columns(len(items)), items):
        with col:
            metric(*item)


def utc(ts) -> str:
    if _is_missing(ts) or pd.isna(ts):
        return NA
    return pd.Timestamp(ts).tz_convert("UTC").strftime("%Y-%m-%d %H:%M:%S UTC")


def show_chart(chart, **_ignored) -> None:
    """Hiển thị chart Altair; tiêu đề lấy từ usermeta (xem ui/charts.py)."""
    title = (chart.to_dict().get("usermeta") or {}).get("title") if hasattr(chart, "to_dict") else None
    if title:
        st.markdown(f"**{title}**")
    st.altair_chart(chart, use_container_width=True)
