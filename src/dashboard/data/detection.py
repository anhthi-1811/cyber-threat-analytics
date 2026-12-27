"""Adapter đọc kết quả Detection (chỉ đọc): baseline v1 (`baseline_config.json`) và lượt `select` v2.

v1 là kết quả POC trên mẫu Raw, chọn trên Validation (validation-tuned), KHÔNG phải detector
triển khai và KHÔNG chứa đánh giá Test. Không tạo kết quả Detection mới.
"""
from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd

from ..config import DashboardConfig
from .base import SourceResult, Status, read_csv_source, read_json_source

REQUIRED_KEYS = ["version", "status", "selected_id", "selected_rule", "selection_policy",
                 "validation_results", "split", "sampling"]
RESULT_COLUMNS = ["id", "TN", "FP", "FN", "TP", "precision", "recall", "f1", "fpr"]
STATUS_LABEL = "Research POC – Validation-tuned – Not deployed"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def describe_rule(rule: dict) -> str:
    """Mô tả predicate dạng chữ, ví dụ 'total_bytes ≥ 30,691.78'."""
    if rule.get("kind") == "constant":
        return "Luôn dự đoán " + ("Attack" if rule.get("prediction") else "Benign")
    ops = {">=": "≥", "<=": "≤"}
    parts = [f"{c.get('feature')} {ops.get(c.get('op'), c.get('op'))} {c.get('threshold'):,.2f}"
             for c in rule.get("conditions", [])]
    return " AND ".join(parts) if parts else "(không có điều kiện)"


def load_baseline(cfg: DashboardConfig) -> SourceResult:
    res = read_json_source("Detection baseline v1", cfg.detection_baseline, REQUIRED_KEYS)
    if not res.ok:
        return res
    raw = res.data
    results = pd.DataFrame(raw["validation_results"])
    miss = [c for c in RESULT_COLUMNS if c not in results.columns]
    if miss:
        return SourceResult(res.name, Status.SCHEMA_ERROR, res.path,
                            message=f"validation_results thiếu cột: {miss}")
    if results.empty:
        return SourceResult(res.name, Status.EMPTY, res.path, message="validation_results rỗng")
    selected = results[results.id.eq(raw["selected_id"])]
    if len(selected) != 1:
        return SourceResult(res.name, Status.SCHEMA_ERROR, res.path,
                            message=f"selected_id '{raw['selected_id']}' không có đúng 1 dòng trong validation_results")
    sel = selected.iloc[0].to_dict()

    counts = raw["split"].get("counts", {})
    n_val = counts.get("validation")
    accounting_ok = n_val is not None and bool(
        results[["TN", "FP", "FN", "TP"]].sum(axis=1).eq(n_val).all())
    if not accounting_ok:
        res.warnings.append("TN+FP+FN+TP không khớp số dòng Validation trong split.counts")

    sha = _sha256(cfg.detection_baseline)
    integrity = {"sha256": sha, "split_v1_found": False, "matches_split_v1": None}
    split = read_json_source("split_v1", cfg.split_v1, ["provenance"])
    if split.ok:
        integrity["split_v1_found"] = True
        integrity["matches_split_v1"] = split.data["provenance"].get("extracted_from_sha256") == sha
        if not integrity["matches_split_v1"]:
            res.warnings.append("SHA256 của baseline_config.json khác bản đã đóng băng trong split_v1.json")

    if "feasible" in results.columns:
        feasible = results.feasible.astype(bool)
        feasible_stats = {"candidates": len(results), "feasible": int(feasible.sum()),
                          "feasible_zero_tp": int((feasible & results.TP.eq(0)).sum())}
    else:
        feasible_stats = {"candidates": len(results), "feasible": None, "feasible_zero_tp": None}
        res.warnings.append("Không có cột feasible trong validation_results")

    res.data = {
        "raw": raw,
        "results": results,
        "selected": sel,
        "selected_rule_text": describe_rule(raw["selected_rule"]),
        "categories": pd.DataFrame(raw.get("selected_category_metrics", [])),
        "sources": pd.DataFrame(raw.get("selected_source_metrics", [])),
        "feasible_stats": feasible_stats,
        "accounting_ok": accounting_ok,
        "integrity": integrity,
        "status_label": STATUS_LABEL,
    }
    return res


V2_REPORT_KEYS = ["selection_run_id", "outcome", "protocol", "split", "labels", "levels", "selected_rule_id",
                  "test_evaluated", "candidates", "validation_attack_composition", "reporting_notes"]
V2_RESULT_COLUMNS = ["id", "family", "TP", "FP", "TN", "FN", "precision", "recall", "fpr", "pass_primary"]


def load_v2_selection(cfg: DashboardConfig) -> SourceResult:
    """Bản sao nguyên văn report.json + validation_results.csv của lượt `select` v2 (D16)."""
    res = read_json_source("Detection v2 select", cfg.detection_v2_dir / "report.json", V2_REPORT_KEYS)
    if not res.ok:
        return res
    table = read_csv_source("Detection v2 candidates", cfg.detection_v2_dir / "validation_results.csv",
                            V2_RESULT_COLUMNS)
    if not table.ok:
        return table
    raw, results = res.data, table.data
    n_val = raw["labels"]["validation"]["rows"]
    if len(results) != raw["candidates"]["generated"]:
        res.warnings.append("Số ứng viên trong CSV khác report.json")
    if not results[["TP", "FP", "TN", "FN"]].sum(axis=1).eq(n_val).all():
        res.warnings.append("TN+FP+FN+TP không khớp số dòng Validation")
    levels = []
    for lv in raw["levels"]:
        best, c = lv["best"], lv["criteria"]
        m = best["validation"] if best else {}
        levels.append({"level": lv["level"], "role": lv["role"], "fpr_max": c["fpr_max"], "recall_min": c["recall_min"],
                       "n_passing": lv["n_passing"], "rule": describe_rule(best["spec"]) if best else None,
                       "precision": m.get("precision"), "recall": m.get("recall"), "fpr": m.get("fpr")})
    res.data = {"raw": raw, "results": results, "levels": pd.DataFrame(levels),
                "primary": next(x for x in levels if x["role"] == "select"),
                "per_attack": {lv["level"]: pd.DataFrame(lv["best"]["per_attack"]) for lv in raw["levels"] if lv["best"]}}
    return res
