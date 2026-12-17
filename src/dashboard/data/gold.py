"""Adapter cho bảng Gold (chưa có trong repo).

Khoá nhóm đã chốt (hợp đồng C3, 02/12/2026); tên cột giờ `hour_utc` vẫn là giả định
(docs/INTEGRATION_CONTRACTS.md §3.2). Khi Gold có thật mà khác schema dưới đây, adapter báo SCHEMA_ERROR kèm danh sách cột
thực tế, không tự đoán ánh xạ cột.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List

from ..config import DashboardConfig
from .base import SourceResult, read_parquet_source, to_numeric, to_utc


@dataclass(frozen=True)
class GoldTable:
    name: str
    required: List[str]
    description: str


GOLD_TABLES: Dict[str, GoldTable] = {
    "label_summary": GoldTable("label_summary", ["Label", "Attack", "flow_count"],
                               "Số flow theo Label × Attack (ground truth)"),
    "flow_counts_by_hour": GoldTable("flow_counts_by_hour", ["hour_utc", "Label", "flow_count"],
                                     "Số flow theo giờ UTC × Label"),
    "protocol_port_summary": GoldTable("protocol_port_summary", ["PROTOCOL", "L4_DST_PORT", "Label", "flow_count"],
                                       "Số flow theo protocol × cổng đích × Label"),
}
SCHEMA_STATUS = "Khoá nhóm đã chốt (C3); tên cột giờ `hour_utc` chờ Parquet Gold mẫu"


def load_gold_table(cfg: DashboardConfig, key: str) -> SourceResult:
    spec = GOLD_TABLES[key]
    res = read_parquet_source(f"Gold {spec.name}", cfg.gold_dir / spec.name, spec.required)
    if not res.ok:
        return res
    df = to_numeric(res.data, ["Label", "flow_count", "PROTOCOL", "L4_DST_PORT"])
    if "hour_utc" in df.columns:
        df["hour_utc"] = to_utc(df["hour_utc"])
    bad = df.flow_count.isna() | df.flow_count.lt(0) | ~df.Label.isin([0, 1])
    if bad.any():
        res.warnings.append(f"{int(bad.sum())} dòng có flow_count âm/thiếu hoặc Label ngoài {{0,1}}; đã loại khỏi hiển thị")
        df = df[~bad]
    res.data = df
    return res


def load_all_gold(cfg: DashboardConfig) -> Dict[str, SourceResult]:
    return {key: load_gold_table(cfg, key) for key in GOLD_TABLES}
