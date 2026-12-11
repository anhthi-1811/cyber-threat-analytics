"""Hai bước của Detection v2: đóng băng split (chỉ timestamp) và chọn rule trên Train/Validation."""
from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from . import V2_VERSION
from ..features import compute_features
from ..rules import EXPECTED_SEMANTICS
from .candidates import Candidate, candidate_mask, generate
from .data import (DEVELOPMENT, TEST, TRAIN, VALIDATION, assign_split, derive_validation_cutoff, inventory,
                   read_development, read_time_columns)
from .evaluate import LabelledSet, passes, select
from .protocol import Protocol, ProtocolError, load_protocol, load_split

RUN_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")


class OutputExistsError(FileExistsError):
    """Không ghi đè split hay run đã có."""


def _utc(ms: int) -> str:
    return pd.Timestamp(int(ms), unit="ms", tz="UTC").isoformat()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# --------------------------------------------------------------------------- bước 1: đóng băng split
def freeze_split(silver_dir: Path, protocol_path: Path, out_path: Path) -> Dict:
    """Suy ra mốc validation từ START vùng development (chỉ đọc timestamp), ghi split_v2.json. Không ghi đè."""
    out_path = Path(out_path)
    if out_path.exists():
        raise OutputExistsError(f"{out_path} đã tồn tại; split đã đóng băng thì không suy ra lại")
    protocol = load_protocol(protocol_path)
    sp = protocol.data["split"]
    test_cutoff, fraction = int(sp["test_cutoff_ms"]), float(sp["validation_fraction"])
    t = read_time_columns(silver_dir)
    dev = assign_split(t.FLOW_START_MILLISECONDS, t.FLOW_END_MILLISECONDS, test_cutoff) == DEVELOPMENT
    vcut = derive_validation_cutoff(t.FLOW_START_MILLISECONDS[dev], fraction)
    labels = assign_split(t.FLOW_START_MILLISECONDS, t.FLOW_END_MILLISECONDS, test_cutoff, vcut)
    by_file = pd.crosstab(t.source_file_name, labels)
    split = {
        "version": "split-v2",
        "status": "frozen",
        "event_time": sp["event_time"],
        "test_cutoff_ms": test_cutoff, "test_cutoff_utc": _utc(test_cutoff),
        "validation_cutoff_ms": vcut, "validation_cutoff_utc": _utc(vcut),
        "validation_fraction": fraction,
        "validation_cutoff_origin": sp["validation_cutoff_rule"],
        "purge": sp["purge"],
        "derived_from": {"silver_dir": str(silver_dir), "files": inventory(silver_dir),
                         "columns_read": ["FLOW_START_MILLISECONDS", "FLOW_END_MILLISECONDS", "_source_file"]},
        "protocol_sha256": protocol.sha256,
        "counts": {k: int(v) for k, v in zip(*np.unique(labels, return_counts=True))},
        "counts_by_source_file": {f: {k: int(v) for k, v in row.items() if v} for f, row in by_file.iterrows()},
        "test_evaluated": False,
        "created_utc": _now(),
        "tool_version": V2_VERSION,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "x", encoding="utf-8") as f:
        f.write(json.dumps(split, ensure_ascii=False, indent=2) + "\n")
    return split


# --------------------------------------------------------------------------- bước 2: chọn rule
@dataclass
class SelectionResult:
    report: Dict
    train_screen: pd.DataFrame
    validation_results: pd.DataFrame
    selected_rule: Optional[Dict]


def _duplicates(frame: pd.DataFrame) -> Dict:
    tr = frame.loc[frame.split.eq(TRAIN), "row_hash"]
    va = frame.loc[frame.split.eq(VALIDATION), "row_hash"]
    return {"key": "hash 64-bit của 55 cột nguồn",
            "within_train_extra_rows": int(tr.duplicated().sum()),
            "within_validation_extra_rows": int(va.duplicated().sum()),
            "validation_rows_in_train": int(va.isin(set(tr)).sum()),
            "note": "validation_rows_in_train phải = 0 vì START nằm trong khoá và hai tập tách theo thời gian"}


def _label_summary(frame: pd.DataFrame) -> Dict:
    out = {}
    for name in (TRAIN, VALIDATION):
        part = frame[frame.split.eq(name)]
        out[name] = {"rows": len(part), "benign": int(part.Label.eq(0).sum()), "attack": int(part.Label.eq(1).sum()),
                     "attack_share": float(part.Label.eq(1).mean()) if len(part) else None,
                     "attack_types": part.loc[part.Label.eq(1), "Attack"].value_counts().sort_index().astype(int).to_dict()}
    return out


def run_selection(silver_dir: Path, protocol_path: Path, split_path: Path, run_id: str,
                  allow_tentative: bool = False) -> SelectionResult:
    if not RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id không hợp lệ: {run_id!r}")
    protocol: Protocol = load_protocol(protocol_path)
    if not protocol.locked and not allow_tentative:
        raise ProtocolError("Tiêu chí v2 chưa locked (D13 đang chốt tạm). Chỉ chạy select trên validation thật "
                            "sau khi đổi criteria_status=locked; dùng --allow-tentative cho dữ liệu dev/giả lập.")
    split = load_split(split_path, protocol)
    dev = read_development(silver_dir, int(split["test_cutoff_ms"]), int(split["validation_cutoff_ms"]))
    frame = dev.frame
    is_tr, is_va = frame.split.eq(TRAIN).to_numpy(), frame.split.eq(VALIDATION).to_numpy()
    if not is_tr.any() or not is_va.any():
        raise ValueError(f"Cần cả Train và Validation (train={int(is_tr.sum())}, validation={int(is_va.sum())})")
    train, val = frame[is_tr].reset_index(drop=True), frame[is_va].reset_index(drop=True)
    f_tr, f_va = compute_features(train), compute_features(val)

    candidates, screen = generate(f_tr, train.Label.to_numpy(), protocol)
    min_benign = protocol.primary.source_min_benign
    vset = LabelledSet(val.Label, val.Attack, val.source_file_name)
    first = ~val.row_hash.duplicated().to_numpy()
    vset_dedup = LabelledSet(val.Label[first], val.Attack[first], val.source_file_name[first])
    seen = sorted(train.loc[train.Label.eq(1), "Attack"].unique().tolist())

    rows: List[Dict] = []
    by_id: Dict[str, Candidate] = {}
    for cand in candidates:
        mask = candidate_mask(f_va, cand)
        m = vset.metrics(mask, min_benign)
        row = {"id": cand.id, "family": cand.family, "n_conditions": len(cand.conditions),
               "spec": json.dumps(cand.spec(), sort_keys=True), **m}
        by_seen = vset.recall_by_seen(mask, seen)
        row["recall_seen_exact_labels"] = by_seen["seen_exact_labels"]["recall"]
        row["recall_unseen_exact_labels"] = by_seen["unseen_exact_labels"]["recall"]
        for lv in protocol.levels:
            row[f"pass_{lv.name}"] = passes(m, lv)
        rows.append(row)
        by_id[cand.id] = cand   # không giữ mask mọi ứng viên (400 KB/ứng viên); tính lại cho rule tốt nhất

    levels = []
    for lv in protocol.levels:
        best = select(rows, lv)
        entry = {"level": lv.name, "role": lv.role, "criteria": lv.__dict__,
                 "n_passing": int(sum(r[f"pass_{lv.name}"] for r in rows)), "best": None}
        if best is not None:
            mask = candidate_mask(f_va, by_id[best["id"]])
            entry["best"] = {
                "id": best["id"], "family": best["family"], "spec": by_id[best["id"]].spec(),
                "validation": {k: best[k] for k in ("n", "TP", "FP", "TN", "FN", "precision", "recall", "fpr", "f1",
                                                    "alert_rate", "eligible_sources", "worst_source_fpr")},
                "validation_dedup": vset_dedup.metrics(mask[first], min_benign),
                "recall_by_seen_exact_labels": vset.recall_by_seen(mask, seen),
                "per_attack": vset.per_attack(mask, seen),
                "per_source": vset.per_source(mask),
            }
        levels.append(entry)

    primary = next(e for e in levels if e["role"] == "select")
    outcome = "selected" if primary["best"] else "negative_result"
    selected_rule = None
    if primary["best"]:
        b = primary["best"]
        selected_rule = {"version": "detection-v2", "status": "selected_on_validation_not_tested",
                         "rule_id": f"detection-v2:{b['id']}", "selection_run_id": run_id, **b["spec"],
                         "prediction_semantics": EXPECTED_SEMANTICS, "protocol_sha256": protocol.sha256,
                         "split_sha256": split["sha256"], "validation_metrics": b["validation"]}

    used = {f["path"]: f["sha256"] for f in inventory(silver_dir)}
    derived = {f["path"]: f["sha256"] for f in split["derived_from"]["files"]}
    report = {
        "selection_run_id": run_id, "tool_version": V2_VERSION, "created_utc": _now(),
        "outcome": outcome,
        "protocol": {"path": str(protocol_path), "sha256": protocol.sha256,
                     "criteria_status": protocol.data["criteria_status"],
                     "ran_with_tentative_criteria": not protocol.locked},
        "split": {"path": str(split_path), "sha256": split["sha256"],
                  "test_cutoff_utc": split["test_cutoff_utc"], "validation_cutoff_utc": split["validation_cutoff_utc"],
                  "input_matches_split_derivation": used == derived},
        "input": {"silver_dir": str(silver_dir), "files": len(used), "extra_columns": dev.extra_columns,
                  "split_counts": dev.counts},
        "test_evaluated": False,
        "test_rows_dropped_unread": dev.counts[TEST],
        "labels": _label_summary(frame),
        "validation_attack_composition": {
            "match": "exact label (chưa chuẩn hoá taxonomy)",
            **{k: v["attack_flows"] for k, v in vset.recall_by_seen(np.zeros(len(val), dtype=bool), seen).items()}},
        "test_usage": {
            "verifiable": "Không dòng Test nào được dùng để sinh ngưỡng, sàng lọc, chọn feature hay chọn rule; "
                          "dòng Test bị bỏ khi đọc, chỉ đếm số dòng (test_rows_dropped_unread).",
            "history": protocol.data.get("reporting", {}).get("test_history"),
        },
        "reporting_notes": protocol.data.get("reporting", {}).get("notes"),
        "duplicates": _duplicates(frame),
        "candidates": {"generated": len(candidates), "train_screen_rows": len(screen),
                       "by_family": pd.Series([c.family for c in candidates]).value_counts().sort_index().astype(int).to_dict()},
        "levels": levels,
        "selected_rule_id": selected_rule["rule_id"] if selected_rule else None,
    }
    assert report["duplicates"]["validation_rows_in_train"] == 0, "trùng tuyệt đối giữa Train và Validation: lỗi split"
    return SelectionResult(report, screen, pd.DataFrame(rows), selected_rule)


def write_selection(result: SelectionResult, output_root: Path) -> Path:
    """Ghi report.json, train_screen.csv, validation_results.csv, selected_rule.json (nếu có). Atomic, không ghi đè."""
    output_root = Path(output_root)
    target = output_root / result.report["selection_run_id"]
    if target.exists():
        raise OutputExistsError(f"Đã tồn tại: {target}. Dùng run_id mới; không ghi đè kết quả cũ.")
    output_root.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".detection-v2-", dir=output_root))
    try:
        dump = lambda obj: json.dumps(obj, ensure_ascii=False, indent=2, default=str) + "\n"  # noqa: E731
        (stage / "report.json").write_text(dump(result.report), encoding="utf-8")
        result.train_screen.to_csv(stage / "train_screen.csv", index=False)
        result.validation_results.to_csv(stage / "validation_results.csv", index=False)
        if result.selected_rule:
            (stage / "selected_rule.json").write_text(dump(result.selected_rule), encoding="utf-8")
        (stage / "_SUCCESS").write_text("")
        os.rename(stage, target)
    finally:
        if stage.exists():
            shutil.rmtree(stage)
    return target
