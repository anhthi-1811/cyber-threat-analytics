"""Sinh ứng viên rule từ Train (H1–H3), lọc sơ bộ trên Train. Không đọc Validation.

Ngữ nghĩa giống v1: AND các điều kiện, biên bao gồm, NULL/không hữu hạn → False.
"""
from __future__ import annotations

from dataclasses import dataclass
from itertools import combinations
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd

from .protocol import Protocol, ProtocolError


@dataclass(frozen=True)
class Condition:
    feature: str
    op: str
    threshold: float

    def label(self) -> str:
        return f"{self.feature}{self.op}{self.threshold:.10g}"

    def as_dict(self) -> Dict:
        return {"feature": self.feature, "op": self.op, "threshold": float(self.threshold)}


@dataclass(frozen=True)
class Candidate:
    id: str
    family: str
    kind: str                                  # "and" | "constant"
    conditions: Tuple[Condition, ...] = ()
    prediction: int = 0                        # chỉ dùng khi kind == "constant"

    def spec(self) -> Dict:
        if self.kind == "constant":
            return {"kind": "constant", "prediction": self.prediction}
        return {"kind": "and", "conditions": [c.as_dict() for c in self.conditions]}


REFERENCES = [Candidate("always_benign", "reference", "constant", prediction=0),
              Candidate("always_attack", "reference", "constant", prediction=1)]


def condition_mask(features: pd.DataFrame, c: Condition) -> np.ndarray:
    s = features[c.feature].to_numpy(dtype="float64")
    with np.errstate(invalid="ignore"):
        cmp = s >= c.threshold if c.op == ">=" else s <= c.threshold
    return np.isfinite(s) & cmp


def candidate_mask(features: pd.DataFrame, cand: Candidate) -> np.ndarray:
    if cand.kind == "constant":
        return np.full(len(features), bool(cand.prediction))
    out = np.ones(len(features), dtype=bool)
    for c in cand.conditions:
        out &= condition_mask(features, c)
    return out


def _thresholds(values: pd.Series, quantiles: List[float]) -> List[Tuple[float, float]]:
    x = values.to_numpy(dtype="float64")
    x = x[np.isfinite(x)]
    if len(x) == 0:
        return []
    seen, out = set(), []
    for q in quantiles:
        t = float(np.quantile(x, q))
        if t not in seen:
            seen.add(t)
            out.append((q, t))
    return out


def _screen(mask: np.ndarray, y: np.ndarray, base_rate: float, rule: Dict) -> Dict:
    support = int(mask.sum())
    tp = int((mask & y).sum())
    precision = tp / support if support else None
    lift = precision / base_rate if precision is not None and base_rate > 0 else None
    passed = support >= rule["min_support"] and tp >= rule["min_tp"] and lift is not None and lift >= rule["min_lift"]
    return {"support": support, "tp": tp, "precision": precision, "lift": lift, "passed": bool(passed)}


def generate(train_features: pd.DataFrame, y_train: np.ndarray, protocol: Protocol) -> Tuple[List[Candidate], pd.DataFrame]:
    """Trả về (ứng viên, bảng screen trên Train). Ngưỡng = quantile Train; điều kiện đơn phải qua screen."""
    cfg = protocol.data["candidates"]
    screen_rule = cfg["train_screen"]
    y = np.asarray(y_train).astype(bool)
    base_rate = float(y.mean()) if len(y) else 0.0
    rows, cands = [], list(REFERENCES)
    for fam_name, fam in cfg["families"].items():
        base = tuple(Condition(c["feature"], c["op"], float(c["threshold"])) for c in fam.get("base", []))
        base_mask = np.ones(len(train_features), dtype=bool)
        for c in base:
            base_mask &= condition_mask(train_features, c)
        singles: List[Condition] = []
        for feature in fam["features"]:
            for op, qs in cfg["quantiles"].items():
                for q, t in _thresholds(train_features[feature][base_mask], qs):
                    c = Condition(feature, op, t)
                    s = _screen(base_mask & condition_mask(train_features, c), y, base_rate, screen_rule)
                    rows.append({"family": fam_name, "stage": "single", "id": _cid(fam_name, base + (c,)),
                                 "quantile": q, **s})
                    if s["passed"]:
                        singles.append(c)
        for k in range(1, int(fam["max_extra_conditions"]) + 1):
            for combo in combinations(singles, k):
                if len({c.feature for c in combo}) < k:
                    continue
                conds = base + combo
                cand = Candidate(_cid(fam_name, conds), fam_name, "and", conds)
                if k > 1:
                    s = _screen(candidate_mask(train_features, cand), y, base_rate, screen_rule)
                    rows.append({"family": fam_name, "stage": f"and{k}", "id": cand.id, "quantile": None, **s})
                    if not s["passed"]:
                        continue
                cands.append(cand)
    ids = [c.id for c in cands]
    if len(ids) != len(set(ids)):
        cands = list({c.id: c for c in cands}.values())
    limit = int(cfg["max_candidates"])
    if len(cands) > limit:
        raise ProtocolError(f"{len(cands)} ứng viên vượt max_candidates={limit}; sửa protocol trước khi chạy, "
                            "không cắt bớt ngầm")
    return cands, pd.DataFrame(rows)


def _cid(family: str, conds) -> str:
    return f"{family}:" + "&".join(c.label() for c in conds)
