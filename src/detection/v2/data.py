"""Đọc Silver cho Detection v2 và gán split theo thời gian.

Quy tắc chống leakage:
- Split chỉ dựa vào FLOW_START_MILLISECONDS / FLOW_END_MILLISECONDS (UTC epoch ms).
- Dòng Test (START >= test cutoff) và dòng purge trước Test bị bỏ NGAY trong từng batch đọc, trước
  khi tính feature, hash hay đếm nhãn. Chỉ số lượng dòng Test được ghi lại.
- Chỉ giữ các cột feature cần (allowlist v1) + nhãn để đánh giá + lineage tối thiểu.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from streaming.contract import SOURCE_COLUMNS

from ..features import INPUT_COLUMNS
from ..silver import SOURCE_FILE_COL, SOURCE_ROW_COL, SilverSchemaError, _sha256, source_file_name, validate_schema

START, END = "FLOW_START_MILLISECONDS", "FLOW_END_MILLISECONDS"
SOURCE_NAMES = [name for name, _ in SOURCE_COLUMNS]
TRAIN, VALIDATION, TEST, DEVELOPMENT = "train", "validation", "test", "development"
PURGED_VAL, PURGED_TEST, INVALID = "purged_before_validation", "purged_before_test", "invalid_time"
SPLITS = [TRAIN, PURGED_VAL, VALIDATION, PURGED_TEST, TEST, INVALID]
KEEP_COLUMNS = [START, END] + INPUT_COLUMNS + ["Label", "Attack"]


def silver_files(silver_dir: Path) -> List[Path]:
    files = sorted(p for p in Path(silver_dir).rglob("*.parquet") if not p.name.startswith(("_", ".")))
    if not files:
        raise FileNotFoundError(f"Không có file Parquet trong {silver_dir}")
    return files


def inventory(silver_dir: Path) -> List[Dict]:
    """Danh sách file Silver (đường dẫn tương đối, số dòng, bytes, sha256) để ghi provenance."""
    root = Path(silver_dir)
    return [{"path": p.relative_to(root).as_posix(), "rows": pq.ParquetFile(p).metadata.num_rows,
             "bytes": p.stat().st_size, "sha256": _sha256(p)} for p in silver_files(root)]


def assign_split(start, end, test_cutoff: int, validation_cutoff: Optional[int] = None) -> np.ndarray:
    """Nhãn split cho từng dòng. Thứ tự ưu tiên: test → invalid_time → purge test → validation/train.

    validation_cutoff=None: mọi dòng không thuộc test/purge/invalid được gán "development".
    Biên: START == cutoff thuộc phía sau; END >= mốc kế tiếp thì bị purge.
    """
    start = np.asarray(start, dtype=np.int64)
    end = np.asarray(end, dtype=np.int64)
    out = np.full(len(start), DEVELOPMENT if validation_cutoff is None else TRAIN, dtype=object)
    test = start >= test_cutoff
    invalid = ~test & (end < start)
    purged_test = ~test & ~invalid & (end >= test_cutoff)
    dev = ~test & ~invalid & ~purged_test
    if validation_cutoff is not None:
        val = dev & (start >= validation_cutoff)
        purged_val = dev & ~val & (end >= validation_cutoff)
        out[val] = VALIDATION
        out[purged_val] = PURGED_VAL
    out[purged_test] = PURGED_TEST
    out[invalid] = INVALID
    out[test] = TEST
    return out


def derive_validation_cutoff(development_start, fraction: float) -> int:
    """Mốc validation = quantile (1 - fraction), method nearest, của START vùng development."""
    x = np.asarray(development_start, dtype=np.int64)
    if len(x) == 0:
        raise ValueError("Không có dòng development để suy ra mốc validation")
    if not 0 < fraction < 1:
        raise ValueError(f"validation_fraction phải trong (0, 1): {fraction}")
    return int(np.quantile(x, 1 - fraction, method="nearest"))


def read_time_columns(silver_dir: Path) -> pd.DataFrame:
    """Chỉ đọc START, END, tên file nguồn (dùng cho freeze-split; không đọc feature hay nhãn)."""
    frames = []
    for p in silver_files(silver_dir):
        pf = pq.ParquetFile(p)
        validate_schema(pf.schema_arrow)
        t = pf.read(columns=[START, END, SOURCE_FILE_COL]).to_pandas()
        if t[[START, END]].isna().any().any():
            raise SilverSchemaError(f"{p.name}: START/END có NULL")
        t["source_file_name"] = t.pop(SOURCE_FILE_COL).map(source_file_name)
        frames.append(t)
    return pd.concat(frames, ignore_index=True)


@dataclass
class DevelopmentData:
    frame: pd.DataFrame                     # chỉ train + validation
    counts: Dict[str, int]                  # số dòng mỗi split (kể cả test, chỉ đếm)
    extra_columns: List[str] = field(default_factory=list)


def read_development(silver_dir: Path, test_cutoff: int, validation_cutoff: int,
                     batch_size: int = 65_536) -> DevelopmentData:
    """Đọc Silver theo batch, bỏ Test/purge/invalid ngay, giữ cột cần + row_hash trên 55 cột nguồn."""
    parts, counts, extras = [], {s: 0 for s in SPLITS}, None
    for p in silver_files(silver_dir):
        pf = pq.ParquetFile(p)
        extra = validate_schema(pf.schema_arrow)
        if extras is None:
            extras = extra
        elif extra != extras:
            raise SilverSchemaError(f"Các file Silver có cột thêm khác nhau: {extras} vs {extra} ({p.name})")
        cols = SOURCE_NAMES + [SOURCE_FILE_COL] + ([SOURCE_ROW_COL] if SOURCE_ROW_COL in extra else [])
        for batch in pf.iter_batches(batch_size=batch_size, columns=cols, use_threads=False):
            df = batch.to_pandas()
            if df[[START, END]].isna().any().any():
                raise SilverSchemaError(f"{p.name}: START/END có NULL")
            split = assign_split(df[START], df[END], test_cutoff, validation_cutoff)
            for name, n in zip(*np.unique(split, return_counts=True)):
                counts[str(name)] += int(n)
            keep = (split == TRAIN) | (split == VALIDATION)
            if not keep.any():
                continue
            df = df.loc[keep].reset_index(drop=True)          # Test bị bỏ ở đây, trước mọi xử lý khác
            part = df[KEEP_COLUMNS].copy()
            part["split"] = split[keep]
            part["source_file_name"] = df[SOURCE_FILE_COL].map(source_file_name)
            if SOURCE_ROW_COL in df.columns:
                part["source_row"] = df[SOURCE_ROW_COL].astype("int64")
            part["row_hash"] = pd.util.hash_pandas_object(df[SOURCE_NAMES], index=False).to_numpy()
            parts.append(part)
    if not parts:
        raise ValueError("Không có dòng Train/Validation nào trong Silver")
    frame = pd.concat(parts, ignore_index=True)
    bad = ~frame["Label"].isin([0, 1])
    if bad.any():
        raise SilverSchemaError(f"Label ngoài {{0, 1}} ở {int(bad.sum())} dòng")
    return DevelopmentData(frame=frame, counts=counts, extra_columns=list(extras or []))
