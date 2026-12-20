"""Adapter cho bảng Gold.

Mỗi run Gold được publish riêng dưới `data/gold/run_id=<id>/`. Adapter cũng đọc
layout cũ đặt trực tiếp ba bảng dưới root để hỗ trợ fixture/dev.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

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


# Số dòng Raw đủ 67 file (manifest Batch full, docs/batch_week3_handoff.md). Dùng để ghi đúng phạm vi của run.
FULL_INPUT_ROWS = 66_935_021


@dataclass(frozen=True)
class GoldRun:
    """Một run Gold đã publish. `input_rows` = số dòng Silver mà job đọc (manifest), None nếu không rõ."""
    run_id: str
    path: Path
    created_at_utc: str = ""
    input_rows: Optional[int] = None
    input_silver: str = ""

    @property
    def is_full(self) -> bool:
        return self.input_rows == FULL_INPUT_ROWS

    @property
    def scope(self) -> str:
        if self.input_rows is None:
            return "không rõ phạm vi (không có manifest)"
        if self.is_full:
            return f"toàn dataset, {self.input_rows:,} flow"
        return f"một phần, {self.input_rows:,} flow ({self.input_rows / FULL_INPUT_ROWS:.2%} dataset)"


def _has_all_tables(path: Path) -> bool:
    return all((path / name).is_dir() for name in GOLD_TABLES)


def _read_run(path: Path) -> Optional[GoldRun]:
    try:
        m = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
        return GoldRun(str(m.get("run_id") or path.name.replace("run_id=", "", 1)), path, str(m["created_at_utc"]),
                       int(m["input_rows"]), str(m.get("input_silver", "")))
    except (OSError, KeyError, TypeError, ValueError, AttributeError):
        return None


def list_gold_runs(cfg: DashboardConfig) -> List[GoldRun]:
    """Các run hoàn chỉnh (_SUCCESS + manifest + đủ ba bảng), run mặc định đứng đầu.

    Run full đứng trước run một phần, rồi mới xét thời gian tạo: chạy DAG dev sau run full không được
    làm Dashboard chuyển sang số liệu dev. Nếu CTA_GOLD_DIR trỏ thẳng vào một run thì chỉ có run đó.
    """
    root = cfg.gold_dir
    if _has_all_tables(root):
        return [_read_run(root) or GoldRun(root.resolve().name.replace("run_id=", "", 1), root)]
    if not root.is_dir():
        return []
    runs = [_read_run(d) for d in root.glob("run_id=*") if (d / "_SUCCESS").is_file() and _has_all_tables(d)]
    return sorted((r for r in runs if r), key=lambda r: (r.is_full, r.created_at_utc), reverse=True)


def load_gold_table(cfg: DashboardConfig, key: str, run: Optional[GoldRun] = None) -> SourceResult:
    """Đọc một bảng của `run`; không truyền run thì dùng run mặc định (đầu danh sách)."""
    spec = GOLD_TABLES[key]
    if run is None:
        runs = list_gold_runs(cfg)
        run = runs[0] if runs else None
    res = read_parquet_source(f"Gold {spec.name}", (run.path if run else cfg.gold_dir) / spec.name, spec.required)
    if not res.ok:
        return res
    df = to_numeric(res.data, ["Label", "flow_count", "PROTOCOL", "L4_DST_PORT"])
    if "hour_utc" in df.columns:
        df["hour_utc"] = to_utc(df["hour_utc"])
    bad = df.flow_count.isna() | df.flow_count.lt(0) | ~df.Label.isin([0, 1])
    if bad.any():
        res.warnings.append(f"{int(bad.sum())} dòng có flow_count âm/thiếu hoặc Label ngoài {{0,1}}; đã loại khỏi hiển thị")
        df = df[~bad]
    total = int(df.flow_count.sum())
    if run and run.input_rows is not None and total != run.input_rows:
        res.warnings.append(f"{spec.name}: tổng flow_count {total:,} khác số dòng Silver trong manifest {run.input_rows:,}")
    res.data = df
    return res


def flows_by_protocol(df, top: int = 8):
    """Tổng flow theo PROTOCOL: `top` giá trị lớn nhất, phần còn lại gộp thành một dòng "Khác"."""
    s = df.groupby("PROTOCOL").flow_count.sum().sort_values(ascending=False)
    s.index = s.index.astype("Int64").astype(str)
    if len(s) > top + 1:
        rest = s.iloc[top:]
        s = s.iloc[:top]
        s[f"Khác ({len(rest)} giá trị)"] = rest.sum()
    return s.rename_axis("PROTOCOL").reset_index()


def load_all_gold(cfg: DashboardConfig, run: Optional[GoldRun] = None) -> Dict[str, SourceResult]:
    return {key: load_gold_table(cfg, key, run) for key in GOLD_TABLES}
