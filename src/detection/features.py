"""Feature của baseline v1, định nghĩa đúng như `make_features` trong 01_detection_baseline.ipynb
(baseline_config.json: feature_definition = "make_features in 01_detection_baseline.ipynb").

Mỗi feature có hai cài đặt tương đương:
- pandas (dùng cho adapter hiện tại),
- biểu thức SQL dùng được trong Spark SQL (và SQLite để kiểm thử), để chuyển sang Spark sau này.
Quy ước: mẫu số <= 0 -> NULL; duration <= 0 -> NULL; giá trị không hữu hạn -> NULL. Chỉ dùng cột
trong allowlist; không dùng Label, Attack, IP, timestamp tuyệt đối hay cột `_*`.
"""
from __future__ import annotations

from typing import Dict, List

import numpy as np
import pandas as pd

# Cột nguồn mà các feature được phép đọc (tập con của allowlist research_only của EDA).
INPUT_COLUMNS: List[str] = ["IN_BYTES", "OUT_BYTES", "IN_PKTS", "OUT_PKTS", "FLOW_DURATION_MILLISECONDS",
                            "LONGEST_FLOW_PKT", "NUM_PKTS_UP_TO_128_BYTES", "PROTOCOL", "TCP_FLAGS"]
FORBIDDEN = {"Label", "Attack", "IPV4_SRC_ADDR", "IPV4_DST_ADDR", "FLOW_START_MILLISECONDS",
             "FLOW_END_MILLISECONDS"}

_TOTAL_PKTS = "(IN_PKTS + OUT_PKTS)"
FEATURE_SQL: Dict[str, str] = {
    "total_bytes": "(IN_BYTES + OUT_BYTES)",
    "total_packets": _TOTAL_PKTS,
    "IN_PKTS": "IN_PKTS",
    "duration_ms": "(CASE WHEN FLOW_DURATION_MILLISECONDS > 0 THEN FLOW_DURATION_MILLISECONDS END)",
    "in_bytes_per_packet": "(CASE WHEN IN_PKTS > 0 THEN CAST(IN_BYTES AS DOUBLE) / IN_PKTS END)",
    "longest_packet": "LONGEST_FLOW_PKT",
    "response_ratio": "(CASE WHEN IN_PKTS > 0 THEN CAST(OUT_PKTS AS DOUBLE) / IN_PKTS END)",
    "small_packet_fraction": f"(CASE WHEN {_TOTAL_PKTS} > 0 THEN CAST(NUM_PKTS_UP_TO_128_BYTES AS DOUBLE) / {_TOTAL_PKTS} END)",
    "tcp_syn": "(CASE WHEN TCP_FLAGS IS NULL THEN NULL WHEN PROTOCOL = 6 AND (TCP_FLAGS & 2) <> 0 THEN 1.0 ELSE 0.0 END)",
    "tcp_rst": "(CASE WHEN TCP_FLAGS IS NULL THEN NULL WHEN PROTOCOL = 6 AND (TCP_FLAGS & 4) <> 0 THEN 1.0 ELSE 0.0 END)",
    "is_tcp": "(CASE WHEN PROTOCOL = 6 THEN 1.0 ELSE 0.0 END)",
}
FEATURES: List[str] = list(FEATURE_SQL)


def compute_features(frame: pd.DataFrame) -> pd.DataFrame:
    """Tính toàn bộ feature v1. Chỉ đọc INPUT_COLUMNS."""
    missing = [c for c in INPUT_COLUMNS if c not in frame.columns]
    if missing:
        raise KeyError(f"Thiếu cột đầu vào cho feature: {missing}")
    f = frame[INPUT_COLUMNS]
    x = pd.DataFrame(index=frame.index)
    x["total_bytes"] = f.IN_BYTES + f.OUT_BYTES
    x["total_packets"] = f.IN_PKTS + f.OUT_PKTS
    x["IN_PKTS"] = f.IN_PKTS
    x["duration_ms"] = f.FLOW_DURATION_MILLISECONDS.where(f.FLOW_DURATION_MILLISECONDS.gt(0))
    x["in_bytes_per_packet"] = f.IN_BYTES / f.IN_PKTS.where(f.IN_PKTS.gt(0))
    x["longest_packet"] = f.LONGEST_FLOW_PKT
    x["response_ratio"] = f.OUT_PKTS / f.IN_PKTS.where(f.IN_PKTS.gt(0))
    x["small_packet_fraction"] = f.NUM_PKTS_UP_TO_128_BYTES / x.total_packets.where(x.total_packets.gt(0))
    tcp = f.PROTOCOL.eq(6)
    flags = f.TCP_FLAGS
    for name, mask in [("tcp_syn", 2), ("tcp_rst", 4)]:
        bit = (flags.fillna(0).astype("int64") & mask).ne(0)
        x[name] = (tcp & bit).astype("float64").where(flags.notna())
    x["is_tcp"] = tcp.astype("float64")
    assert list(x.columns) == FEATURES
    return x.replace([np.inf, -np.inf], np.nan)
