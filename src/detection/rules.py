"""Nạp rule baseline v1 ĐÃ ĐÓNG BĂNG và biên dịch thành predicate pandas / Spark SQL.

Không chọn ngưỡng, không tạo rule mới. Ngữ nghĩa lấy từ baseline_config.json:
"after_flow; nonfinite comparison=False; conditions AND; boundaries inclusive".
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from .features import FEATURE_SQL, FEATURES

EXPECTED_SEMANTICS = "after_flow; nonfinite comparison=False; conditions AND; boundaries inclusive"
OPS = {">=": "ge", "<=": "le"}


class RuleConfigError(ValueError):
    """Config rule không hợp lệ hoặc không khớp bản đã đóng băng."""


@dataclass(frozen=True)
class FrozenRule:
    rule_id: str
    version: str
    selected_id: str
    status: str
    config_sha256: str
    spec: Dict
    deployable: bool = False

    @property
    def conditions(self) -> List[Dict]:
        return self.spec.get("conditions", [])

    @property
    def features_used(self) -> List[str]:
        return [c["feature"] for c in self.conditions]


def load_frozen_rule(config_path: Path, split_v1_path: Optional[Path] = None,
                     expected_sha256: Optional[str] = None) -> FrozenRule:
    """Đọc baseline_config.json; bắt buộc SHA256 khớp bản đóng băng (split_v1.json hoặc giá trị truyền vào)."""
    raw = Path(config_path).read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is None and split_v1_path is not None:
        expected_sha256 = json.loads(Path(split_v1_path).read_text(encoding="utf-8"))["provenance"]["extracted_from_sha256"]
    if expected_sha256 is None:
        raise RuleConfigError("Cần split_v1.json hoặc expected_sha256 để xác nhận config đã đóng băng")
    if sha != expected_sha256:
        raise RuleConfigError(f"baseline_config.json đã thay đổi (sha256 {sha[:12]}… ≠ {expected_sha256[:12]}…)")
    cfg = json.loads(raw)
    if cfg.get("prediction_semantics") != EXPECTED_SEMANTICS:
        raise RuleConfigError(f"Ngữ nghĩa dự đoán không như mong đợi: {cfg.get('prediction_semantics')!r}")
    spec = cfg["selected_rule"]
    if spec.get("kind") == "and":
        for c in spec.get("conditions", []):
            if set(c) != {"feature", "op", "threshold"} or c["op"] not in OPS or c["feature"] not in FEATURES:
                raise RuleConfigError(f"Điều kiện không hỗ trợ: {c}")
            if not np.isfinite(float(c["threshold"])):
                raise RuleConfigError(f"Ngưỡng không hữu hạn: {c}")
    elif spec.get("kind") != "constant":
        raise RuleConfigError(f"Loại rule không hỗ trợ: {spec.get('kind')}")
    return FrozenRule(rule_id=f"{cfg['version']}:{cfg['selected_id']}", version=cfg["version"],
                      selected_id=cfg["selected_id"], status=cfg["status"], config_sha256=sha, spec=spec,
                      deployable=False)


def predict(features: pd.DataFrame, rule: FrozenRule) -> np.ndarray:
    """Predicate pandas: AND các điều kiện, biên bao gồm, NULL/không hữu hạn -> False."""
    if rule.spec["kind"] == "constant":
        return np.full(len(features), bool(rule.spec["prediction"]))
    out = np.ones(len(features), dtype=bool)
    for c in rule.conditions:
        s = features[c["feature"]].astype("float64")
        cmp = s.ge(c["threshold"]) if c["op"] == ">=" else s.le(c["threshold"])
        out &= (np.isfinite(s) & cmp).to_numpy(dtype=bool)
    return out


def to_sql(rule: FrozenRule) -> str:
    """Biểu thức boolean Spark SQL (cũng chạy được trên SQLite) trên các cột Silver gốc."""
    if rule.spec["kind"] == "constant":
        return "TRUE" if rule.spec["prediction"] else "FALSE"
    parts = [f"COALESCE({FEATURE_SQL[c['feature']]} {c['op']} {float(c['threshold'])!r}, FALSE)"
             for c in rule.conditions]
    return "(" + " AND ".join(parts) + ")"
