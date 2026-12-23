"""Manifest của một lượt chạy pipeline. Chỉ dùng thư viện chuẩn để chạy được trong tiến trình Airflow.

Ghi: <pipeline_runs_dir>/<safe_run_id>.json (ghi file tạm rồi rename, không ghi đè bản cũ cùng tên).
Dashboard có thể đọc thư mục này sau (trang "Pipeline Runs" – chưa làm).
"""
from __future__ import annotations

import json
import os
import re
import tempfile
from pathlib import Path
from typing import Dict, List, Optional

FAILED_STATES = {"failed", "upstream_failed"}


def safe_run_id(run_id: str) -> str:
    """Airflow run_id có ':' và '+'; đổi thành tên file an toàn."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", run_id)[:200]


def summarize(dag_id: str, run_id: str, logical_date: str, task_states: Dict[str, Optional[str]],
              outputs: Dict[str, object], skip_reasons: Dict[str, str], params: Dict) -> Dict:
    failed = sorted(t for t, s in task_states.items() if s in FAILED_STATES)
    skipped = sorted(t for t, s in task_states.items() if s == "skipped")
    status = "failed" if failed else ("partial" if skipped else "success")
    return {"dag_id": dag_id, "run_id": run_id, "logical_date_utc": logical_date, "status": status,
            "failed_tasks": failed, "skipped_tasks": skipped, "task_states": task_states,
            "skip_reasons": {k: v for k, v in skip_reasons.items() if k in skipped},
            "outputs": outputs, "params": params,
            "note": "partial = có bước được skip vì chưa có job (xem skip_reasons), không phải lỗi"}


def write_record(record: Dict, runs_dir: Path) -> Path:
    runs_dir = Path(runs_dir)
    runs_dir.mkdir(parents=True, exist_ok=True)
    target = runs_dir / f"{safe_run_id(record['run_id'])}.json"
    if target.exists():
        target = runs_dir / f"{safe_run_id(record['run_id'])}.try-{len(list(runs_dir.glob(target.stem + '*')))}.json"
    fd, tmp = tempfile.mkstemp(prefix=".run-", suffix=".json", dir=runs_dir)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(record, f, ensure_ascii=False, indent=2, default=str)
        f.write("\n")
    os.rename(tmp, target)
    return target


def parse_last_json_line(value: Optional[str]) -> Optional[object]:
    """XCom của BashOperator là dòng stdout cuối; parse JSON nếu được."""
    if not value:
        return None
    try:
        return json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return value


def batch_manifest_summary(silver_dir: Path) -> Optional[Dict]:
    """Số dòng Bronze/Silver/quarantine từ manifest.json của job Batch (thư mục cha của silver/)."""
    path = Path(silver_dir).parent / "manifest.json"
    try:
        m = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    keys = ("run_id", "spark_version", "bronze_rows", "silver_rows", "quarantine_rows",
            "quarantine_reason_counts", "counts_by_source")
    return {"manifest": str(path), **{k: m.get(k) for k in keys}}


def gold_manifest_summary(output_dir: Path) -> Optional[Dict]:
    """Compact Gold evidence for the Airflow pipeline run record."""
    path = Path(output_dir) / "manifest.json"
    try:
        m = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    tables = {name: {key: info.get(key) for key in ("rows", "flow_count_total", "bytes", "group_by")}
              for name, info in m.get("tables", {}).items()}
    return {"manifest": str(path), "run_id": m.get("run_id"), "input_rows": m.get("input_rows"),
            "timezone": m.get("timezone"), "timings_seconds": m.get("timings_seconds"), "tables": tables}


def failed_tasks(record: Dict) -> List[str]:
    return record["failed_tasks"]
