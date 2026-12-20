"""Chia chuỗi thời gian thành các giai đoạn có dữ liệu.

BigFlow gồm vài đợt thu thập rời nhau (2015, 2018, 2019). Vẽ chung một trục thì đường nối chéo qua nhiều
năm không có flow, trông như có lưu lượng. Vì vậy mỗi lần chỉ vẽ một giai đoạn, và giờ không có flow = 0.
"""
from __future__ import annotations

from typing import List, Optional, Tuple

import pandas as pd
import streamlit as st

GAP = pd.Timedelta(days=30)
Period = Tuple[pd.Timestamp, pd.Timestamp]


def find_periods(times: pd.Series, gap: pd.Timedelta = GAP) -> List[Period]:
    t = pd.Series(times.dropna().unique()).sort_values(ignore_index=True)
    return [(g.iloc[0], g.iloc[-1]) for _, g in t.groupby((t.diff() > gap).cumsum())]


def fill_hours(df: pd.DataFrame, time_col: str, value: str, label_col: Optional[str] = None) -> pd.DataFrame:
    """Cộng theo giờ (và nhãn) rồi điền 0 cho giờ không có dòng nào."""
    if df.empty:
        return df
    hours = pd.date_range(df[time_col].min(), df[time_col].max(), freq="h")
    if label_col is None:
        return df.groupby(time_col)[value].sum().reindex(hours, fill_value=0).rename_axis(time_col).reset_index()
    full = pd.MultiIndex.from_product([hours, sorted(df[label_col].unique())], names=[time_col, label_col])
    return df.groupby([time_col, label_col])[value].sum().reindex(full, fill_value=0).reset_index()


def pick_period(df: pd.DataFrame, time_col: str, value: str, key: str) -> pd.DataFrame:
    """Ô chọn giai đoạn (mặc định: nhiều flow nhất); trả về phần dữ liệu thuộc giai đoạn đó."""
    found = find_periods(df[time_col])
    if len(found) < 2:
        return df
    parts = [df[df[time_col].between(*p)] for p in found]
    totals = [int(p[value].sum()) for p in parts]
    names = [f"{a:%Y-%m-%d} → {b:%Y-%m-%d} · {n:,} flow" for (a, b), n in zip(found, totals)]
    i = st.selectbox("Giai đoạn có dữ liệu (UTC)", range(len(found)), index=totals.index(max(totals)),
                     format_func=lambda k: names[k], key=key,
                     help="Dataset gồm các đợt thu thập rời nhau, cách nhau trên 30 ngày; mỗi lần xem một đợt.")
    return parts[i]
