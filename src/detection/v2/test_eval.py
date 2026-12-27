"""Chấm Test MỘT LẦN cho các rule mức phụ đã khoá trong report `select` (D18).

Không chọn, không sửa rule: rule lấy nguyên văn từ `report.json` (best của các mức report_only).
Kết luận D16 không đổi theo kết quả Test.

Vùng Test đọc từ Raw (Silver full không có trên máy TV3). Trước khi đọc dòng Test nào, lệnh
chứng minh Raw ≡ Silver trên Silver dev: nối từng dòng Silver với dòng Raw cùng tên file +
`_source_row`, so cột đầu vào feature, Label, Attack, START/END, feature và dự đoán của từng rule.
Lệch một dòng → dừng (EquivalenceError), không đọc Test.

Bộ nhớ: mỗi lần một file Raw (1 triệu dòng, 13 cột); chỉ giữ số đếm gộp theo
(file, Label, Attack, dự đoán từng rule), không giữ dòng Test.
"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from . import V2_VERSION
from ..features import FEATURES, INPUT_COLUMNS, compute_features
from ..silver import SOURCE_FILE_COL, SOURCE_ROW_COL, source_file_name
from .candidates import Candidate, Condition, candidate_mask
from .data import END, START, TEST, assign_split, silver_files
from .evaluate import passes
from .protocol import load_protocol, load_split
from .run import RUN_ID_RE, OutputExistsError, _now

READ_COLUMNS = [START, END] + INPUT_COLUMNS + ["Label", "Attack"]
TEST_REPORT = "test_report.json"


class EquivalenceError(RuntimeError):
    """Raw và Silver dev không giống nhau từng dòng: không được chấm Test trên Raw."""


# --------------------------------------------------------------------------- rule đã khoá
def frozen_rules(report: Dict) -> List[Tuple[str, Candidate]]:
    """(mức, rule) cho các mức report_only có best trong report select. Không nhận rule từ ngoài."""
    out = []
    for e in report["levels"]:
        if e["role"] != "report_only" or not e["best"]:
            continue
        spec = e["best"]["spec"]
        if spec.get("kind") != "and":
            raise ValueError(f"Rule mức {e['level']} không phải dạng and: {spec}")
        conds = tuple(Condition(c["feature"], c["op"], float(c["threshold"])) for c in spec["conditions"])
        out.append((e["level"], Candidate(e["best"]["id"], e["best"]["family"], "and", conds)))
    if not out:
        raise ValueError("Report không có rule mức phụ nào để chấm")
    return out


def _check_provenance(report: Dict, protocol_path: Path, split_path: Path) -> Tuple[object, Dict]:
    protocol = load_protocol(protocol_path)
    split = load_split(split_path, protocol)
    if protocol.sha256 != report["protocol"]["sha256"]:
        raise ValueError("sha256 protocol khác lúc select: protocol đã bị sửa sau khi chọn rule")
    if split["sha256"] != report["split"]["sha256"]:
        raise ValueError("sha256 split khác lúc select")
    if report.get("test_evaluated") is not False:
        raise ValueError("Report select đã ghi test_evaluated khác false")
    return protocol, split


def _raw_index(raw_dir: Path) -> Dict[str, Path]:
    files = sorted(p for p in Path(raw_dir).rglob("*.parquet") if not p.name.startswith(("_", ".")))
    index: Dict[str, Path] = {}
    for p in files:
        if p.name in index:
            raise ValueError(f"Tên file Raw trùng: {p.name}")
        index[p.name] = p
    if not index:
        raise FileNotFoundError(f"Không có file Parquet Raw trong {raw_dir}")
    return index


# --------------------------------------------------------------------------- Raw ≡ Silver
def _same(a: pd.Series, b: pd.Series) -> np.ndarray:
    a, b = a.to_numpy(), b.to_numpy()
    eq = a == b
    if a.dtype.kind == "f" or b.dtype.kind == "f":
        eq |= pd.isna(a) & pd.isna(b)
    return np.asarray(eq, dtype=bool)


def check_equivalence(raw_dir: Path, silver_dir: Path, rules: List[Tuple[str, Candidate]]) -> Dict:
    """So Silver dev với Raw từng dòng. Raise EquivalenceError nếu lệch, trả về tóm tắt nếu khớp."""
    raw = _raw_index(raw_dir)
    rows, by_file, checks = 0, {}, {}
    cols = READ_COLUMNS + [SOURCE_FILE_COL, SOURCE_ROW_COL]
    silver_parts: Dict[str, List[pd.DataFrame]] = {}
    for p in silver_files(silver_dir):
        t = pq.read_table(p, columns=cols).to_pandas()
        t["file"] = t.pop(SOURCE_FILE_COL).map(source_file_name)
        for name, part in t.groupby("file", sort=True):
            silver_parts.setdefault(name, []).append(part.drop(columns="file"))
    if not silver_parts:
        raise EquivalenceError("Silver dev rỗng")
    for name, parts in sorted(silver_parts.items()):
        s = pd.concat(parts, ignore_index=True).sort_values(SOURCE_ROW_COL).reset_index(drop=True)
        if name not in raw:
            raise EquivalenceError(f"Silver có file {name} nhưng Raw không có")
        r_all = pq.read_table(raw[name], columns=READ_COLUMNS).to_pandas()
        pos = s[SOURCE_ROW_COL].to_numpy()
        if pos.min() < 0 or pos.max() >= len(r_all) or len(np.unique(pos)) != len(pos):
            raise EquivalenceError(f"{name}: _source_row ngoài phạm vi hoặc trùng")
        r = r_all.iloc[pos].reset_index(drop=True)
        bad = {}
        for c in READ_COLUMNS:
            n_bad = int((~_same(s[c], r[c])).sum())
            if n_bad:
                bad[c] = n_bad
        fs, fr = compute_features(s), compute_features(r)
        for c in FEATURES:
            n_bad = int((~_same(fs[c], fr[c])).sum())
            if n_bad:
                bad[f"feature:{c}"] = n_bad
        for level, cand in rules:
            n_bad = int((candidate_mask(fs, cand) != candidate_mask(fr, cand)).sum())
            if n_bad:
                bad[f"prediction:{level}"] = n_bad
        if bad:
            raise EquivalenceError(f"{name}: Raw khác Silver ở {bad}")
        rows += len(s)
        by_file[name] = len(s)
    checks = {"columns": READ_COLUMNS, "features": FEATURES, "predictions": [lv for lv, _ in rules]}
    return {"result": "PASS", "rows_compared": rows, "rows_by_file": by_file, "compared": checks,
            "join": "tên file + _source_row (Silver) = vị trí dòng (Raw)", "silver_dir": str(silver_dir)}


# --------------------------------------------------------------------------- đọc Test
def _may_have_test(path: Path, test_cutoff: int) -> bool:
    md = pq.ParquetFile(path).metadata
    idx = md.schema.names.index(START)
    for i in range(md.num_row_groups):
        st = md.row_group(i).column(idx).statistics
        if st is None or not st.has_min_max or st.max >= test_cutoff:
            return True
    return False


def count_test(raw_dir: Path, test_cutoff: int, validation_cutoff: int,
               rules: List[Tuple[str, Candidate]]) -> Tuple[pd.DataFrame, Dict]:
    """Đếm gộp vùng Test theo (file, Label, Attack, pred_<mức>). Chỉ giữ số đếm."""
    parts, files_read, rows_test = [], 0, 0
    for name, p in sorted(_raw_index(raw_dir).items()):
        if not _may_have_test(p, test_cutoff):
            continue
        t = pq.read_table(p, columns=READ_COLUMNS).to_pandas()
        split = assign_split(t[START], t[END], test_cutoff, validation_cutoff)
        t = t.loc[split == TEST].reset_index(drop=True)
        files_read += 1
        if t.empty:
            continue
        bad = ~t.Label.isin([0, 1])
        if bad.any():
            raise ValueError(f"{name}: Label ngoài {{0, 1}} ở {int(bad.sum())} dòng Test")
        f = compute_features(t)
        g = pd.DataFrame({"source_file": name, "Label": t.Label.astype("int64"), "Attack": t.Attack.astype(str)})
        for level, cand in rules:
            g[f"pred_{level}"] = candidate_mask(f, cand)
        parts.append(g.groupby(list(g.columns), sort=False).size().rename("n").reset_index())
        rows_test += len(t)
    if not parts:
        raise ValueError("Không có dòng Test nào trong Raw")
    counts = pd.concat(parts, ignore_index=True)
    return counts, {"raw_files_with_test_rows": int(counts.source_file.nunique()),
                    "raw_files_read": files_read, "test_rows": rows_test}


# --------------------------------------------------------------------------- metric từ số đếm
def _div(a, b):
    return a / b if b else None


def metrics_from_counts(counts: pd.DataFrame, pred: str, min_benign: int) -> Dict:
    y = counts.Label.eq(1)
    m = counts[pred]
    n = int(counts.n.sum())
    tp, fp = int(counts.n[m & y].sum()), int(counts.n[m & ~y].sum())
    fn = int(counts.n[~m & y].sum())
    tn = n - tp - fp - fn
    precision, recall, fpr = _div(tp, tp + fp), _div(tp, tp + fn), _div(fp, fp + tn)
    f1 = _div(2 * precision * recall, precision + recall) if precision is not None and recall is not None else None
    benign = counts[~y].groupby("source_file").n.sum()
    fp_file = counts[m & ~y].groupby("source_file").n.sum().reindex(benign.index, fill_value=0)
    eligible = benign >= min_benign
    src = (fp_file[eligible] / benign[eligible]) if eligible.any() else pd.Series(dtype=float)
    return {"n": n, "TP": tp, "FP": fp, "TN": tn, "FN": fn, "precision": precision, "recall": recall,
            "fpr": fpr, "f1": f1, "alert_rate": _div(tp + fp, n), "eligible_sources": int(eligible.sum()),
            "worst_source_fpr": float(src.max()) if len(src) else None}


def per_attack(counts: pd.DataFrame, pred: str, seen: List[str]) -> pd.DataFrame:
    a = counts[counts.Label.eq(1)]
    out = a.groupby("Attack").n.sum().rename("n").to_frame()
    out["detected"] = a[a[pred]].groupby("Attack").n.sum().reindex(out.index, fill_value=0)
    out["recall"] = out.detected / out.n
    out["seen_in_train"] = out.index.isin(seen)
    return out.reset_index()


def per_source(counts: pd.DataFrame, pred: str) -> pd.DataFrame:
    y = counts.Label.eq(1)
    g = counts.assign(attack=counts.n.where(y, 0), benign=counts.n.where(~y, 0),
                      TP=counts.n.where(y & counts[pred], 0), FP=counts.n.where(~y & counts[pred], 0))
    out = g.groupby("source_file")[["n", "attack", "benign", "TP", "FP"]].sum()
    out["recall"] = out.TP / out.attack.where(out.attack > 0)
    out["fpr"] = out.FP / out.benign.where(out.benign > 0)
    return out.reset_index()


# --------------------------------------------------------------------------- chạy và ghi
def _already_tested(output_root: Path) -> List[Path]:
    root = Path(output_root)
    return sorted(root.glob(f"*/{TEST_REPORT}")) if root.is_dir() else []


def run_test(selection_dir: Path, raw_dir: Path, equivalence_silver_dir: Path, protocol_path: Path,
             split_path: Path, output_root: Path, run_id: str) -> Path:
    if not RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id không hợp lệ: {run_id!r}")
    done = _already_tested(output_root)
    if done:
        raise OutputExistsError(f"Test đã được chấm ({done[0]}); D18 chỉ cho chấm một lần")
    report = json.loads((Path(selection_dir) / "report.json").read_text(encoding="utf-8"))
    protocol, split = _check_provenance(report, protocol_path, split_path)
    rules = frozen_rules(report)
    levels = {lv.name: lv for lv in protocol.levels}
    seen = sorted(report["labels"]["train"]["attack_types"])

    equivalence = check_equivalence(raw_dir, equivalence_silver_dir, rules)        # trước mọi dòng Test
    counts, read = count_test(raw_dir, int(split["test_cutoff_ms"]), int(split["validation_cutoff_ms"]), rules)

    y = counts.Label.eq(1)
    results, attack_tables, source_tables = [], [], []
    for level, cand in rules:
        pred = f"pred_{level}"
        m = metrics_from_counts(counts, pred, protocol.primary.source_min_benign)
        pa_ = per_attack(counts, pred, seen)
        seen_hit = pa_[pa_.seen_in_train]
        unseen_hit = pa_[~pa_.seen_in_train]
        val = next(e for e in report["levels"] if e["level"] == level)["best"]["validation"]
        results.append({
            "level": level, "rule_id": cand.id, "spec": cand.spec(), "test": m,
            "validation_at_selection": val,
            "meets_level_criteria_on_test": passes(m, levels[level]),
            "recall_seen_exact_labels": _div(int(seen_hit.detected.sum()), int(seen_hit.n.sum())),
            "recall_unseen_exact_labels": _div(int(unseen_hit.detected.sum()), int(unseen_hit.n.sum())),
        })
        attack_tables.append(pa_.assign(level=level, rule_id=cand.id))
        source_tables.append(per_source(counts, pred).assign(level=level, rule_id=cand.id))

    test_attack = counts[y].groupby("Attack").n.sum().sort_index()
    out = {
        "test_run_id": run_id, "tool_version": V2_VERSION, "created_utc": _now(),
        "decision": "D18: chấm Test một lần cho rule mức phụ đã khoá; kết luận D16 (âm) không đổi",
        "conclusion_unchanged": "negative_result",
        "selection": {"run_id": report["selection_run_id"], "dir": str(selection_dir),
                      "protocol_sha256": report["protocol"]["sha256"], "split_sha256": report["split"]["sha256"]},
        "test_definition": {"test_cutoff_utc": split["test_cutoff_utc"], "rule": "FLOW_START_MILLISECONDS >= test cutoff",
                            "source": "Raw (D18); Silver full có 0 quarantine nên cùng tập dòng"},
        "raw_dir": str(raw_dir), **read,
        "equivalence_raw_vs_silver": equivalence,
        "test_labels": {"rows": int(counts.n.sum()), "attack": int(counts.n[y].sum()),
                        "benign": int(counts.n[~y].sum()),
                        "attack_share": float(counts.n[y].sum() / counts.n.sum()),
                        "attack_types": {k: int(v) for k, v in test_attack.items()},
                        "attack_types_seen_in_train": sorted(set(test_attack.index) & set(seen))},
        "results": results,
    }

    output_root = Path(output_root)
    target = output_root / run_id
    if target.exists():
        raise OutputExistsError(f"Đã tồn tại: {target}")
    output_root.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".detection-v2-test-", dir=output_root))
    try:
        (stage / TEST_REPORT).write_text(json.dumps(out, ensure_ascii=False, indent=2, default=str) + "\n",
                                         encoding="utf-8")
        pd.concat(attack_tables, ignore_index=True).to_csv(stage / "test_per_attack.csv", index=False)
        pd.concat(source_tables, ignore_index=True).to_csv(stage / "test_per_source.csv", index=False)
        (stage / "_SUCCESS").write_text("")
        os.rename(stage, target)
    finally:
        if stage.exists():
            shutil.rmtree(stage)
    return target
