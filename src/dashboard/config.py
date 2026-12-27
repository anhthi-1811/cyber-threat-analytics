"""Đường dẫn nguồn dữ liệu của Dashboard, cấu hình được bằng biến môi trường.

Mọi đường dẫn tương đối được tính từ root của repository. Dashboard chỉ ĐỌC các nguồn này.

| Biến môi trường            | Mặc định                                      | Nguồn      |
|----------------------------|-----------------------------------------------|------------|
| CTA_DASHBOARD_ROOT         | root repository (tự tìm từ vị trí file này)   | -          |
| CTA_REPORTS_DIR            | reports                                       | Streaming  |
| CTA_STREAMING_RUNS_DIR     | data/streaming/runs                           | Streaming  |
| CTA_GOLD_DIR               | data/gold                                     | Batch      |
| CTA_DETECTION_BASELINE     | notebooks/detection/baseline_config.json      | Detection  |
| CTA_SPLIT_V1               | notebooks/detection/split_v1.json             | Detection  |
| CTA_DETECTION_V2_DIR       | notebooks/detection/v2_select_20261211        | Detection  |
| CTA_DETECTION_V2_TEST_DIR  | notebooks/detection/v2_test_20261227          | Detection  |
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Optional

_DEFAULT_ROOT = Path(__file__).resolve().parents[2]

DEFAULTS = {
    "CTA_REPORTS_DIR": "reports",
    "CTA_STREAMING_RUNS_DIR": "data/streaming/runs",
    "CTA_GOLD_DIR": "data/gold",
    "CTA_DETECTION_BASELINE": "notebooks/detection/baseline_config.json",
    "CTA_SPLIT_V1": "notebooks/detection/split_v1.json",
    "CTA_DETECTION_V2_DIR": "notebooks/detection/v2_select_20261211",
    "CTA_DETECTION_V2_TEST_DIR": "notebooks/detection/v2_test_20261227",
}


@dataclass(frozen=True)
class DashboardConfig:
    repo_root: Path
    reports_dir: Path
    streaming_runs_dir: Path
    gold_dir: Path
    detection_baseline: Path
    split_v1: Path
    detection_v2_dir: Path
    detection_v2_test_dir: Path

    def display_path(self, path: Path) -> str:
        """Đường dẫn ngắn gọn để hiển thị (tương đối với root nếu được)."""
        try:
            return str(path.resolve().relative_to(self.repo_root))
        except ValueError:
            return str(path)


def _resolve(root: Path, value: str) -> Path:
    p = Path(value).expanduser()
    return p if p.is_absolute() else (root / p)


def load_config(env: Optional[Mapping[str, str]] = None) -> DashboardConfig:
    env = os.environ if env is None else env
    root = Path(env.get("CTA_DASHBOARD_ROOT", str(_DEFAULT_ROOT))).expanduser().resolve()
    get = lambda key: _resolve(root, env.get(key, DEFAULTS[key]))  # noqa: E731
    return DashboardConfig(
        repo_root=root,
        reports_dir=get("CTA_REPORTS_DIR"),
        streaming_runs_dir=get("CTA_STREAMING_RUNS_DIR"),
        gold_dir=get("CTA_GOLD_DIR"),
        detection_baseline=get("CTA_DETECTION_BASELINE"),
        split_v1=get("CTA_SPLIT_V1"),
        detection_v2_dir=get("CTA_DETECTION_V2_DIR"),
        detection_v2_test_dir=get("CTA_DETECTION_V2_TEST_DIR"),
    )
