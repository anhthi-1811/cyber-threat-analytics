"""Metric trên một tập có nhãn, kiểm tra tiêu chí D13 và chọn rule theo thứ tự ưu tiên."""
from __future__ import annotations

from typing import Dict, List, Optional, Sequence

import numpy as np
import pandas as pd

from .protocol import Level


def _div(a: float, b: float) -> Optional[float]:
    return a / b if b else None


class LabelledSet:
    """Nhãn + file nguồn của một tập, mã hoá sẵn để tính metric nhanh cho nhiều ứng viên."""

    def __init__(self, label, attack, source_file):
        self.y = np.asarray(label).astype(bool)
        self.attack = np.asarray(attack, dtype=object)
        self.files, self.file_code = np.unique(np.asarray(source_file, dtype=object), return_inverse=True)
        self.benign_per_file = np.bincount(self.file_code[~self.y], minlength=len(self.files))
        self.n = len(self.y)

    def metrics(self, mask: np.ndarray, min_benign: int) -> Dict:
        y = self.y
        tp = int((mask & y).sum())
        fp = int((mask & ~y).sum())
        fn = int((~mask & y).sum())
        tn = self.n - tp - fp - fn
        precision, recall, fpr = _div(tp, tp + fp), _div(tp, tp + fn), _div(fp, fp + tn)
        f1 = _div(2 * precision * recall, precision + recall) if precision is not None and recall is not None else None
        eligible = self.benign_per_file >= min_benign
        fp_per_file = np.bincount(self.file_code[mask & ~y], minlength=len(self.files))
        source_fpr = fp_per_file[eligible] / self.benign_per_file[eligible]
        return {"n": self.n, "TP": tp, "FP": fp, "TN": tn, "FN": fn, "precision": precision, "recall": recall,
                "fpr": fpr, "f1": f1, "alert_rate": _div(tp + fp, self.n),
                "eligible_sources": int(eligible.sum()),
                "worst_source_fpr": float(source_fpr.max()) if len(source_fpr) else None}

    def per_source(self, mask: np.ndarray) -> List[Dict]:
        out = []
        for i, name in enumerate(self.files):
            sel = self.file_code == i
            y, m = self.y[sel], mask[sel]
            tp, fp = int((m & y).sum()), int((m & ~y).sum())
            out.append({"source_file": str(name), "n": int(sel.sum()), "attack": int(y.sum()), "benign": int((~y).sum()),
                        "TP": tp, "FP": fp, "recall": _div(tp, int(y.sum())), "fpr": _div(fp, int((~y).sum()))})
        return out

    def recall_by_seen(self, mask: np.ndarray, seen_in_train: Sequence[str]) -> Dict:
        """Recall tách theo exact label đã/chưa xuất hiện trong Train (so khớp tên chính xác, chưa chuẩn hoá
        taxonomy: `DDoS` và `DDOS_attack-HOIC` là hai nhãn khác nhau). Chỉ để báo cáo, không dùng để chọn."""
        seen_attack = self.y & np.isin(self.attack, list(seen_in_train))
        unseen_attack = self.y & ~seen_attack
        out = {}
        for key, sel in (("seen_exact_labels", seen_attack), ("unseen_exact_labels", unseen_attack)):
            n, hit = int(sel.sum()), int((mask & sel).sum())
            out[key] = {"attack_flows": n, "detected": hit, "recall": _div(hit, n)}
        return out

    def per_attack(self, mask: np.ndarray, seen_in_train: Sequence[str]) -> List[Dict]:
        """Recall theo loại tấn công CÓ MẶT trong tập (kèm n); không gán recall cho loại vắng mặt."""
        seen = set(seen_in_train)
        att = pd.Series(self.attack[self.y])
        hit = pd.Series(mask[self.y])
        out = []
        for name, n in att.value_counts().sort_index().items():
            detected = int(hit[att.eq(name).to_numpy()].sum())
            out.append({"Attack": str(name), "n": int(n), "detected": detected, "recall": detected / int(n),
                        "seen_in_train": name in seen})
        return out


def passes(m: Dict, level: Level) -> bool:
    """Đạt mức: FPR toàn tập, FPR mỗi file đủ Benign, Recall tối thiểu. Thiếu Benign/Attack → không đạt."""
    if m["fpr"] is None or m["recall"] is None:
        return False
    source_ok = m["worst_source_fpr"] is None or m["worst_source_fpr"] <= level.source_fpr_max
    return m["fpr"] <= level.fpr_max and source_ok and m["recall"] >= level.recall_min


def rank_key(row: Dict):
    """Recall giảm dần → Precision giảm dần → ít điều kiện → id (D13)."""
    return (-(row["recall"] or 0.0), -(row["precision"] if row["precision"] is not None else -1.0),
            row["n_conditions"], row["id"])


def select(rows: List[Dict], level: Level) -> Optional[Dict]:
    feasible = [r for r in rows if passes(r, level)]
    return min(feasible, key=rank_key) if feasible else None
