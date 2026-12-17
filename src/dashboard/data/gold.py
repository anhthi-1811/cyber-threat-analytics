"""Adapter cho bảng Gold.

Mỗi run Gold được publish riêng dưới `data/gold/run_id=<id>/`. Adapter cũng đọc
layout cũ đặt trực tiếp ba bảng dưới root để hỗ trợ fixture/dev.
"""
from __future__ import annotations

import json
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
SCHEMA_STATUS = "C3: flow_count=count(*); hour_utc là timestamp đầu giờ UTC từ FLOW_START_MILLISECONDS"


def _published_root(root):
    """Prefer direct table layout; otherwise use the newest complete successful Gold run."""
    if all((root / name).is_dir() for name in GOLD_TABLES):
        return root
    candidates = []
    if root.is_dir():
        for run_dir in root.glob("run_id=*"):
            if not (run_dir / "_SUCCESS").is_file() or not (run_dir / "manifest.json").is_file():
                continue
            if all((run_dir / name).is_dir() for name in GOLD_TABLES):
                try:
                    created = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))[
                        "created_at_utc"]
                except (OSError, KeyError, json.JSONDecodeError):
                    continue
                candidates.append((created, run_dir))
    return max(candidates, key=lambda item: item[0])[1] if candidates else root


def load_gold_table(cfg: DashboardConfig, key: str) -> SourceResult:
    spec = GOLD_TABLES[key]
    root = _published_root(cfg.gold_dir)
    res = read_parquet_source(f"Gold {spec.name}", root / spec.name, spec.required)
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
