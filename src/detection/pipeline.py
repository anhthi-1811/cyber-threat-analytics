"""Chạy Detection adapter: Silver -> predictions / alerts / ground_truth (tách riêng).

Đầu ra (một thư mục cho mỗi lượt chạy, publish nguyên tử qua thư mục tạm):
  <output_root>/<run_id>/            (không dùng "key=value" để tránh bị hiểu là hive partition trùng cột)
    predictions/part-0.parquet    một dòng / flow đầu vào, KHÔNG có Label/Attack
    alerts/part-0.parquet         chỉ flow có prediction = 1, KHÔNG có Label/Attack
    ground_truth/part-0.parquet   flow_id + Label + Attack, chỉ để evaluation sau này
    _manifest.json, _SUCCESS

Thời gian (UTC):
  event_time       = FLOW_START_MILLISECONDS (thời điểm flow bắt đầu)
  event_end_time   = FLOW_END_MILLISECONDS
  alert_time       = event_end_time (after-flow scoring, D3)
  processed_at_utc = thời điểm lượt chạy xử lý (thời gian xử lý, không phải event time)

Không tính Precision/Recall/F1 hay metric nào trên ground truth.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from . import ADAPTER_VERSION
from .features import FEATURES, INPUT_COLUMNS, compute_features
from .rules import FrozenRule, load_frozen_rule, predict, to_sql
from .silver import SOURCE_FILE_COL, assign_flow_ids, read_silver

RUN_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
LINEAGE = ["flow_id", "flow_id_kind", "source_file_name", "source_row", SOURCE_FILE_COL]
GROUND_TRUTH_COLUMNS = ["Label", "Attack"]


class OutputExistsError(FileExistsError):
    """Thư mục đầu ra của run đã tồn tại; không ghi đè."""


@dataclass
class DetectionResult:
    predictions: pd.DataFrame
    alerts: pd.DataFrame
    ground_truth: pd.DataFrame
    manifest: Dict


def _utc_ms(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, unit="ms", utc=True)


def parse_processed_at(value: Optional[str]) -> pd.Timestamp:
    if value is None:
        return pd.Timestamp(datetime.now(timezone.utc))
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        raise ValueError("processed_at phải có múi giờ (ví dụ 2026-12-01T00:00:00Z)")
    return ts.tz_convert("UTC")


def content_sha256(frame: pd.DataFrame, exclude=("processed_at_utc", "detection_run_id")) -> str:
    """Hash nội dung không phụ thuộc thời điểm xử lý / run_id: dùng kiểm tra chạy lại ổn định."""
    cols = [c for c in frame.columns if c not in exclude]
    data = frame[cols].sort_values("flow_id").reset_index(drop=True)
    h = pd.util.hash_pandas_object(data, index=False).to_numpy()
    return hashlib.sha256(h.tobytes() + ",".join(cols).encode()).hexdigest()


def run_detection(silver_dir: Path, config_path: Path, split_v1_path: Path, run_id: str,
                  raw_dir: Optional[Path] = None, processed_at: Optional[str] = None) -> DetectionResult:
    """Tính predictions/alerts/ground_truth trong bộ nhớ (không ghi file)."""
    if not RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id không hợp lệ: {run_id!r}")
    rule: FrozenRule = load_frozen_rule(config_path, split_v1_path)
    silver = read_silver(silver_dir)
    frame = silver.frame
    n_input = len(frame)
    id_info = assign_flow_ids(frame, raw_dir)
    feats = compute_features(frame)
    pred = predict(feats, rule)
    ts = parse_processed_at(processed_at)

    predictions = pd.DataFrame({
        "detection_run_id": run_id,
        **{c: frame[c] for c in LINEAGE},
        "event_time": _utc_ms(frame["FLOW_START_MILLISECONDS"]),
        "event_end_time": _utc_ms(frame["FLOW_END_MILLISECONDS"]),
        "processed_at_utc": ts,
        "prediction": pred.astype("int8"),
        "score": pd.Series([None] * n_input, dtype="float64"),
        "rule_id": rule.rule_id,
        "rule_version": rule.version,
        "config_sha256": rule.config_sha256,
        "config_status": rule.status,
        "adapter_version": ADAPTER_VERSION,
    })
    for f in rule.features_used:
        predictions[f"feature_{f}"] = feats[f].astype("float64")
    predictions = predictions.reset_index(drop=True)

    alert_cols = (["detection_run_id", "flow_id", "flow_id_kind", "source_file_name", "source_row", SOURCE_FILE_COL,
                   "event_time", "event_end_time"] + ["processed_at_utc", "rule_id", "rule_version",
                                                      "config_sha256", "score"]
                  + [f"feature_{f}" for f in rule.features_used])
    alerts = predictions.loc[predictions.prediction.eq(1), alert_cols].copy()
    alerts.insert(alerts.columns.get_loc("processed_at_utc"), "alert_time", alerts["event_end_time"])
    alerts = alerts.reset_index(drop=True)

    ground_truth = pd.DataFrame({"detection_run_id": run_id, "flow_id": frame["flow_id"],
                                 "Label": frame["Label"].astype("int64"), "Attack": frame["Attack"]}).reset_index(drop=True)

    # --- bất biến (fail nếu vi phạm) ---
    assert len(predictions) == n_input, "prediction count ≠ input count"
    assert predictions.flow_id.is_unique and ground_truth.flow_id.is_unique
    assert set(alerts.flow_id) <= set(predictions.flow_id)
    assert len(alerts) == int(predictions.prediction.sum())
    assert not set(GROUND_TRUTH_COLUMNS) & set(predictions.columns) and not set(GROUND_TRUTH_COLUMNS) & set(alerts.columns)
    assert set(ground_truth.flow_id) == set(predictions.flow_id)

    manifest = {
        "detection_run_id": run_id,
        "adapter_version": ADAPTER_VERSION,
        "processed_at_utc": ts.isoformat(),
        "purpose": "smoke_test_fixture" if id_info["kind"] != "source_row" else "scoring",
        "evaluation_metrics_computed": False,
        "note": "Rule v1 đã đóng băng, validation-tuned, không triển khai. Không có metric nào được tính.",
        "input": {"silver_dir": str(silver_dir), "files": silver.files, "rows": n_input,
                  "extra_columns": silver.extra_columns,
                  "rows_by_source_file": frame.groupby("source_file_name").size().astype(int).to_dict()},
        "flow_id": id_info,
        "rule": {"rule_id": rule.rule_id, "version": rule.version, "selected_id": rule.selected_id,
                 "status": rule.status, "deployable": rule.deployable, "config_path": str(config_path),
                 "config_sha256": rule.config_sha256, "spec": rule.spec, "spark_sql_predicate": to_sql(rule)},
        "features": {"input_columns": INPUT_COLUMNS, "computed": FEATURES, "used_by_rule": rule.features_used},
        "time_semantics": {"event_time": "FLOW_START_MILLISECONDS (UTC)", "event_end_time": "FLOW_END_MILLISECONDS (UTC)",
                           "alert_time": "event_end_time (after-flow scoring)",
                           "processed_at_utc": "thời điểm xử lý của lượt chạy"},
        "counts": {"input": n_input, "predictions": len(predictions), "alerts": len(alerts),
                   "ground_truth": len(ground_truth)},
        "content_sha256": {"predictions": content_sha256(predictions), "alerts": content_sha256(alerts)
                           if len(alerts) else None, "ground_truth": content_sha256(ground_truth)},
    }
    return DetectionResult(predictions, alerts, ground_truth, manifest)


def _write_table(frame: pd.DataFrame, folder: Path) -> None:
    folder.mkdir(parents=True)
    # Timestamp ghi ở microsecond (Spark 3.5 không đọc TIMESTAMP(NANOS) mặc định); giá trị gốc là ms nên không mất dữ liệu.
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), folder / "part-0.parquet",
                   coerce_timestamps="us", allow_truncated_timestamps=False)


def write_outputs(result: DetectionResult, output_root: Path) -> Path:
    """Ghi vào thư mục tạm rồi rename; không ghi đè run đã có. Trả về thư mục run."""
    output_root = Path(output_root)
    target = run_dir(output_root, result.manifest["detection_run_id"])
    if target.exists():
        raise OutputExistsError(f"Đã tồn tại: {target}. Dùng run_id mới; không ghi đè kết quả cũ.")
    output_root.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".detection-", dir=output_root))
    try:
        _write_table(result.predictions, stage / "predictions")
        _write_table(result.alerts, stage / "alerts")
        _write_table(result.ground_truth, stage / "ground_truth")
        (stage / "_manifest.json").write_text(json.dumps(result.manifest, ensure_ascii=False, indent=2,
                                                         default=str) + "\n", encoding="utf-8")
        # đọc lại để xác nhận số dòng trước khi publish
        for name in ["predictions", "alerts", "ground_truth"]:
            n = pq.read_metadata(stage / name / "part-0.parquet").num_rows
            if n != result.manifest["counts"][name]:
                raise RuntimeError(f"{name}: đọc lại {n} dòng, mong đợi {result.manifest['counts'][name]}")
        (stage / "_SUCCESS").write_text("")
        os.rename(stage, target)
    finally:
        if stage.exists():
            shutil.rmtree(stage)
    return target


def run_dir(output_root: Path, run_id: str) -> Path:
    return Path(output_root) / run_id


def compare_with_published(result: DetectionResult, target: Path) -> list:
    """So run đã publish với kết quả vừa tính. Trả về danh sách khác biệt (rỗng = giống hệt về nội dung).

    So sánh input (sha256 từng file), config, rule, adapter, cách tạo flow_id, số đếm và content hash
    (content hash không phụ thuộc processed_at / run_id). Dùng cho retry của Airflow: không ghi đè.
    """
    target = Path(target)
    if not (target / "_SUCCESS").is_file():
        return ["thiếu _SUCCESS (run dở dang hoặc không phải output của adapter)"]
    try:
        old = json.loads((target / "_manifest.json").read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return [f"không đọc được _manifest.json: {exc}"]
    new = result.manifest
    checks = {
        "input.files": (old.get("input", {}).get("files"), new["input"]["files"]),
        "rule.config_sha256": (old.get("rule", {}).get("config_sha256"), new["rule"]["config_sha256"]),
        "rule.rule_id": (old.get("rule", {}).get("rule_id"), new["rule"]["rule_id"]),
        "adapter_version": (old.get("adapter_version"), new["adapter_version"]),
        "flow_id.kind": (old.get("flow_id", {}).get("kind"), new["flow_id"]["kind"]),
        "counts": (old.get("counts"), new["counts"]),
        "content_sha256": (old.get("content_sha256"), new["content_sha256"]),
    }
    return [k for k, (a, b) in checks.items() if a != b]
