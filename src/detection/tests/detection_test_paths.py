import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2]
ROOT = SRC.parent
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

SILVER_DIR = ROOT / "data/batch/week1/dev-v1/silver"
RAW_DIR = ROOT / "data/BigFlow-NIDS-V2-Merged-Parquet"
CONFIG = ROOT / "notebooks/detection/baseline_config.json"
SPLIT_V1 = ROOT / "notebooks/detection/split_v1.json"
NB01 = ROOT / "notebooks/detection/01_detection_baseline.ipynb"

needs_silver = pytest.mark.skipif(not any(SILVER_DIR.glob("*.parquet")), reason="Chưa có Silver mẫu trên máy")
needs_raw = pytest.mark.skipif(not (RAW_DIR / "merged_part_0.parquet").is_file(), reason="Chưa có Raw trên máy")
