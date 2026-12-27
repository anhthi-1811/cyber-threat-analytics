"""Adapter đọc kết quả Streaming (chỉ đọc).

Nguồn [F] trong repo:
- reports/streaming_metrics.csv                         mỗi dòng một run (docs/streaming_metrics.md)
- reports/week*/reconciliation_<run_id>.csv             từng phép kiểm tra (kiểm tra, kết quả, chi tiết)
- reports/week*/flow_counts_<run_id>.csv                bước, số bản ghi
- reports/week*/restart_test_<run_id>.csv               như reconciliation (chỉ run có test restart)
- reports/week*/silver_lineage_<run_id>.csv             nối _event_id → dòng Silver (nhóm, kiểm tra, kết quả, chi tiết);
                                                        chỉ run có replay từ Silver (notebook Streaming 08)
- reports/week*/run_<run_id>.json                       verdict, quarantine_reasons, query_starts
- reports/figures/streaming_<run_id>.png                hình do notebook Streaming 05 tạo
Nguồn [F] theo code Streaming nhưng thường KHÔNG có trên máy local:
- data/streaming/runs/<run_id>/metrics/batch_<n>.json   batch metrics
- data/streaming/runs/<run_id>/aggregates/stream_flow_counts_by_event_time/
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import List, Optional

import pandas as pd

from ..config import DashboardConfig
from .base import (SourceResult, Status, read_csv_source, read_json_source, read_parquet_source,
                   to_numeric, to_utc)

RUN_METRICS_REQUIRED = ["run_id", "replay_version", "status", "reconciliation"]
RUN_METRICS_NUMERIC = [
    "producer_target_rate_rps", "producer_achieved_rate_rps", "producer_sent", "producer_failed",
    "batches", "batch_executions", "query_restarts", "records_this_run", "records_valid",
    "records_quarantine", "records_skipped", "wall_time_s", "throughput_overall_rps",
    "throughput_processing_rps", "processing_time_p50_s", "processing_time_p95_s",
    "e2e_latency_avg_ms", "e2e_latency_p50_ms", "e2e_latency_p95_ms", "e2e_latency_max_ms",
    "trigger_interval_s", "max_offsets_per_trigger",
]
RUN_METRICS_TIME = ["measure_start_utc", "measure_end_utc"]

CHECK_COLUMNS = ["kiểm tra", "kết quả", "chi tiết"]
FLOW_COLUMNS = ["bước", "số bản ghi"]
CHECK_RESULT_MAP = {"ĐẠT": "PASS", "KHÔNG ĐẠT": "FAIL", "PASS": "PASS", "FAIL": "FAIL"}

EVENT_AGG_TABLE = "stream_flow_counts_by_event_time"
EVENT_AGG_REQUIRED = ["window_start_utc", "Label", "Attack", "flows"]

_SAFE_RUN_ID = re.compile(r"^[A-Za-z0-9._-]+$")


def _valid_run_id(run_id: str) -> bool:
    return bool(_SAFE_RUN_ID.match(run_id or ""))


def load_run_metrics(cfg: DashboardConfig) -> SourceResult:
    path = cfg.reports_dir / "streaming_metrics.csv"
    res = read_csv_source("Streaming run metrics", path, RUN_METRICS_REQUIRED)
    if not res.ok:
        return res
    df = to_numeric(res.data, RUN_METRICS_NUMERIC)
    for c in RUN_METRICS_TIME:
        if c in df.columns:
            df[c] = to_utc(df[c])
    absent = [c for c in RUN_METRICS_NUMERIC + RUN_METRICS_TIME if c not in df.columns]
    if absent:
        res.warnings.append(f"Không có cột (sẽ hiển thị 'không có dữ liệu'): {absent}")
    dup = df.run_id[df.run_id.duplicated()].tolist()
    if dup:
        res.warnings.append(f"run_id lặp trong CSV: {dup}")
    df["reconciliation"] = df["reconciliation"].astype(str).str.upper().where(df["reconciliation"].notna())
    sort_col = "measure_start_utc" if "measure_start_utc" in df.columns else "run_id"
    res.data = df.sort_values(sort_col, ascending=False, na_position="last").reset_index(drop=True)
    return res


MAIN_RUN_PURPOSE = "replay"


def run_purposes(metrics: Optional[pd.DataFrame]) -> dict:
    """run_id → run_purpose (replay / benchmark:<kịch bản> / restart_test); rỗng nếu CSV không có cột."""
    if metrics is None or "run_purpose" not in metrics.columns:
        return {}
    return {r: p for r, p in zip(metrics.run_id, metrics.run_purpose) if isinstance(p, str) and p}


def default_run_id(run_ids: List[str], metrics: Optional[pd.DataFrame] = None) -> Optional[str]:
    """Run mở mặc định: run `replay` mới nhất (docs/streaming_metrics.md: "Dashboard nên lấy run replay").

    Không chọn run mới nhất bất kỳ: run benchmark và restart_test chạy sau run chính, và run restart
    chỉ xử lý một phần tập replay nên sẽ hiện cảnh báo. `run_ids` đã xếp mới nhất trước; thứ tự
    "mới nhất" lấy theo `metrics` (đã sort theo measure_start_utc) khi có.
    """
    if not run_ids:
        return None
    purposes = run_purposes(metrics)
    order = [r for r in metrics.run_id if r in run_ids] if purposes else []
    for r in order:
        if purposes.get(r) == MAIN_RUN_PURPOSE:
            return r
    return run_ids[0]


def find_run_report(cfg: DashboardConfig, prefix: str, run_id: str, suffix: str) -> Optional[Path]:
    """Tìm reports/**/<prefix>_<run_id><suffix>; nếu nhiều bản, lấy file sửa gần nhất."""
    if not _valid_run_id(run_id) or not cfg.reports_dir.is_dir():
        return None
    matches = sorted(cfg.reports_dir.rglob(f"{prefix}_{run_id}{suffix}"), key=lambda p: p.stat().st_mtime)
    return matches[-1] if matches else None


def _missing_report(name: str, cfg: DashboardConfig, prefix: str, run_id: str, suffix: str) -> SourceResult:
    return SourceResult(name, Status.NOT_CONNECTED, str(cfg.reports_dir / "**" / f"{prefix}_{run_id}{suffix}"),
                        message="Không tìm thấy báo cáo cho run này")


def _load_checks(name: str, cfg: DashboardConfig, prefix: str, run_id: str) -> SourceResult:
    path = find_run_report(cfg, prefix, run_id, ".csv")
    if path is None:
        return _missing_report(name, cfg, prefix, run_id, ".csv")
    res = read_csv_source(name, path, CHECK_COLUMNS)
    if not res.ok:
        return res
    df = res.data.rename(columns={"kiểm tra": "check", "kết quả": "result_raw", "chi tiết": "detail"})
    df["result"] = df["result_raw"].astype(str).str.strip().map(CHECK_RESULT_MAP).fillna("UNKNOWN")
    unknown = df.loc[df.result.eq("UNKNOWN"), "result_raw"].unique().tolist()
    if unknown:
        res.warnings.append(f"Giá trị kết quả không nhận diện được: {unknown}")
    df["detail"] = df["detail"].fillna("")
    cols = ["check", "result", "result_raw", "detail"]
    if "nhóm" in df.columns:                      # cột tuỳ chọn (báo cáo nối Silver chia nhóm A/B/C)
        df = df.rename(columns={"nhóm": "group"})
        cols = ["group"] + cols
    res.data = df[cols]
    return res


def load_reconciliation(cfg: DashboardConfig, run_id: str) -> SourceResult:
    return _load_checks("Reconciliation checks", cfg, "reconciliation", run_id)


def load_restart_test(cfg: DashboardConfig, run_id: str) -> SourceResult:
    return _load_checks("Restart test checks", cfg, "restart_test", run_id)


def load_silver_lineage(cfg: DashboardConfig, run_id: str) -> SourceResult:
    """Kiểm tra nối _event_id của run về đúng dòng Silver (tên file + _source_row). Chỉ có với replay từ Silver."""
    return _load_checks("Silver lineage checks", cfg, "silver_lineage", run_id)


def load_flow_counts(cfg: DashboardConfig, run_id: str) -> SourceResult:
    path = find_run_report(cfg, "flow_counts", run_id, ".csv")
    if path is None:
        return _missing_report("Flow counts", cfg, "flow_counts", run_id, ".csv")
    res = read_csv_source("Flow counts", path, FLOW_COLUMNS)
    if not res.ok:
        return res
    df = res.data.rename(columns={"bước": "step_raw", "số bản ghi": "count"})
    parsed = df.step_raw.astype(str).str.extract(r"^\s*(\d+)\.\s*(.*)$")
    df["step_no"] = pd.to_numeric(parsed[0], errors="coerce")
    df["step"] = parsed[1].fillna(df.step_raw.astype(str))
    df["count"] = pd.to_numeric(df["count"], errors="coerce")
    if df.step_no.isna().any():
        res.warnings.append("Một số bước không có số thứ tự 'n.'; giữ nguyên tên gốc")
    res.data = df[["step_no", "step", "count"]]
    return res


def load_run_report(cfg: DashboardConfig, run_id: str) -> SourceResult:
    path = find_run_report(cfg, "run", run_id, ".json")
    if path is None:
        return _missing_report("Run report", cfg, "run", run_id, ".json")
    return read_json_source("Run report", path, ["run"])


def find_run_figure(cfg: DashboardConfig, run_id: str) -> Optional[Path]:
    if not _valid_run_id(run_id):
        return None
    path = cfg.reports_dir / "figures" / f"streaming_{run_id}.png"
    return path if path.is_file() else None


def load_batch_metrics(cfg: DashboardConfig, run_id: str) -> SourceResult:
    name = "Batch metrics"
    if not _valid_run_id(run_id):
        return SourceResult(name, Status.ERROR, None, message="run_id không hợp lệ")
    folder = cfg.streaming_runs_dir / run_id / "metrics"
    files = sorted(folder.glob("batch_*.json")) if folder.is_dir() else []
    if not files:
        return SourceResult(name, Status.NOT_CONNECTED, str(folder),
                            message="Chưa có dữ liệu run Streaming trên máy này (data/streaming/runs/)")
    rows, bad = [], []
    for f in files:
        try:
            rows.append(json.loads(f.read_text(encoding="utf-8")))
        except Exception:  # noqa: BLE001
            bad.append(f.name)
    if not rows:
        return SourceResult(name, Status.ERROR, str(folder), message=f"Không đọc được file nào: {bad}")
    df = pd.DataFrame(rows)
    need = ["batch_id", "processing_time_s", "records_in"]
    miss = [c for c in need if c not in df.columns]
    if miss:
        return SourceResult(name, Status.SCHEMA_ERROR, str(folder), message=f"Thiếu trường: {miss}")
    df = to_numeric(df, ["batch_id", "attempt", "records_in", "records_valid", "records_quarantine",
                         "processing_time_s", "throughput_rps", "e2e_latency_p50_ms", "e2e_latency_p95_ms"])
    for c in ["batch_start_utc", "batch_end_utc"]:
        if c in df.columns:
            df[c] = to_utc(df[c])
    res = SourceResult(name, Status.OK, str(folder), data=df.sort_values("batch_id"))
    if bad:
        res.warnings.append(f"Bỏ qua file lỗi: {bad}")
    return res


def list_local_runs(cfg: DashboardConfig) -> List[str]:
    root = cfg.streaming_runs_dir
    if not root.is_dir():
        return []
    return sorted((p.name for p in root.iterdir() if p.is_dir() and _valid_run_id(p.name)), reverse=True)


def load_stream_event_aggregates(cfg: DashboardConfig, run_id: str) -> SourceResult:
    """Ground truth theo event_time × Label × Attack của MỘT run replay (không phải toàn dataset)."""
    name = "Streaming event-time aggregates"
    if not _valid_run_id(run_id):
        return SourceResult(name, Status.ERROR, None, message="run_id không hợp lệ")
    path = cfg.streaming_runs_dir / run_id / "aggregates" / EVENT_AGG_TABLE
    res = read_parquet_source(name, path, EVENT_AGG_REQUIRED)
    if not res.ok:
        return res
    df = to_numeric(res.data, ["Label", "flows", "bytes", "packets"])
    df["window_start_utc"] = to_utc(df["window_start_utc"])
    bad_label = ~df.Label.isin([0, 1])
    if bad_label.any():
        res.warnings.append(f"{int(bad_label.sum())} dòng có Label ngoài {{0,1}}; đã loại khỏi hiển thị")
        df = df[~bad_label]
    manifest = cfg.streaming_runs_dir / run_id / "aggregates" / "_manifest.json"
    man = read_json_source("Aggregates manifest", manifest)
    res.data = {"table": df, "manifest": man.data if man.ok else None}
    return res
