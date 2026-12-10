"""Nạp và kiểm tra protocol_v2.json (tiêu chí D13 + họ ứng viên H1–H3) và split_v2.json đã đóng băng."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

import numpy as np

from ..features import FEATURES

LOCKED = "locked"
PRIORITY = ["recall_desc", "precision_desc", "conditions_asc", "id_asc"]
OPS = (">=", "<=")


class ProtocolError(ValueError):
    """Protocol/split không hợp lệ hoặc chưa được phép dùng."""


@dataclass(frozen=True)
class Level:
    name: str
    role: str
    fpr_max: float
    source_fpr_max: float
    source_min_benign: int
    recall_min: float


@dataclass(frozen=True)
class Protocol:
    data: Dict
    sha256: str
    levels: List[Level]

    @property
    def locked(self) -> bool:
        return self.data["criteria_status"] == LOCKED

    @property
    def primary(self) -> Level:
        return next(lv for lv in self.levels if lv.role == "select")


def _read(path: Path):
    raw = Path(path).read_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def _check_condition(c: Dict, where: str) -> None:
    if set(c) != {"feature", "op", "threshold"} or c["op"] not in OPS or c["feature"] not in FEATURES:
        raise ProtocolError(f"{where}: điều kiện không hỗ trợ {c}")
    if not np.isfinite(float(c["threshold"])):
        raise ProtocolError(f"{where}: ngưỡng không hữu hạn {c}")


def load_protocol(path: Path) -> Protocol:
    data, sha = _read(path)
    try:
        levels = [Level(**lv) for lv in data["criteria"]["levels"]]
        split, cand = data["split"], data["candidates"]
        int(split["test_cutoff_ms"]), float(split["validation_fraction"])
    except (KeyError, TypeError) as exc:
        raise ProtocolError(f"protocol thiếu/sai trường: {exc}") from exc
    if data.get("criteria_status") not in {"tentative", LOCKED}:
        raise ProtocolError(f"criteria_status phải là tentative hoặc locked: {data.get('criteria_status')!r}")
    selectors = [lv for lv in levels if lv.role == "select"]
    if len(selectors) != 1 or any(lv.role not in {"select", "report_only"} for lv in levels):
        raise ProtocolError("Cần đúng một mức role=select; các mức còn lại role=report_only")
    for lv in levels:
        if not (0 <= lv.fpr_max <= 1 and 0 <= lv.source_fpr_max <= 1 and 0 < lv.recall_min <= 1
                and lv.source_min_benign >= 1):
            raise ProtocolError(f"Giá trị mức {lv.name} ngoài miền hợp lệ")
    if len({lv.source_min_benign for lv in levels}) != 1:
        raise ProtocolError("Mọi mức phải dùng cùng source_min_benign (metric theo file tính một lần)")
    if data["criteria"].get("priority") != PRIORITY:
        raise ProtocolError(f"priority chỉ hỗ trợ {PRIORITY}")
    for op, qs in cand["quantiles"].items():
        if op not in OPS or not qs or not all(0 < q < 1 for q in qs):
            raise ProtocolError(f"quantiles không hợp lệ cho {op!r}: {qs}")
    if not cand.get("families"):
        raise ProtocolError("Không có họ ứng viên nào")
    for name, fam in cand["families"].items():
        for c in fam.get("base", []):
            _check_condition(c, name)
        bad = [f for f in fam["features"] if f not in FEATURES]
        if bad or not fam["features"]:
            raise ProtocolError(f"{name}: feature ngoài allowlist hoặc rỗng: {bad}")
        if int(fam["max_extra_conditions"]) < 1:
            raise ProtocolError(f"{name}: max_extra_conditions phải ≥ 1")
    return Protocol(data=data, sha256=sha, levels=levels)


def load_split(path: Path, protocol: Protocol) -> Dict:
    """Đọc split_v2.json đã đóng băng; bắt buộc cùng test cutoff với protocol và Test chưa được đánh giá."""
    data, sha = _read(path)
    if data.get("status") != "frozen" or data.get("test_evaluated") is not False:
        raise ProtocolError("split_v2.json phải có status=frozen và test_evaluated=false")
    if int(data["test_cutoff_ms"]) != int(protocol.data["split"]["test_cutoff_ms"]):
        raise ProtocolError("Test cutoff của split khác protocol")
    if not int(data["validation_cutoff_ms"]) < int(data["test_cutoff_ms"]):
        raise ProtocolError("Mốc validation phải trước test cutoff")
    return {**data, "sha256": sha}
