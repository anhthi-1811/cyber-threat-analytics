"""Đọc và kiểm tra Silver (chỉ đọc).

Schema chuẩn: 55 cột nguồn theo đúng tên và thứ tự trong src/streaming/contract.py (hợp đồng
chung của nhóm), cộng `_source_file`. Cột thêm (ví dụ `_source_row` sau này) được chấp nhận và ghi
nhận, không làm hỏng việc đọc.

ID flow:
- Nếu Silver có `_source_row`: flow_id = "<tên file nguồn>:<_source_row>" (kind = "source_row").
- Nếu không: chỉ cho phép ID TẠM cho fixture khi vị trí dòng được XÁC MINH bằng cách đối chiếu
  từng dòng Silver với Raw (kind = "fixture_raw_verified"). ID này không phải flow ID ổn định cho
  tích hợp chính thức. Không có cơ sở xác minh thì dừng, không tự đánh số.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Dict, List, Optional

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from streaming.contract import SOURCE_COLUMNS

SOURCE_FILE_COL = "_source_file"
SOURCE_ROW_COL = "_source_row"
ARROW_TYPE = {"long": pa.int64(), "double": pa.float64(), "string": pa.string()}
FLOW_ID_SOURCE_ROW = "source_row"
FLOW_ID_FIXTURE = "fixture_raw_verified"


class SilverSchemaError(ValueError):
    """Silver không khớp hợp đồng; không được chấm điểm."""


class FlowIdError(ValueError):
    """Không có cơ sở hợp lệ để tạo flow_id."""


@dataclass
class SilverInput:
    frame: pd.DataFrame
    files: List[Dict]
    extra_columns: List[str] = field(default_factory=list)


def expected_columns() -> List[str]:
    return [name for name, _ in SOURCE_COLUMNS] + [SOURCE_FILE_COL]


def validate_schema(schema: pa.Schema) -> List[str]:
    """Trả về danh sách cột thêm; raise nếu thiếu cột, sai thứ tự hoặc sai kiểu."""
    names = schema.names
    expected = expected_columns()
    if names[:len(expected)] != expected:
        missing = [c for c in expected if c not in names]
        raise SilverSchemaError(
            f"Silver không đúng tên/thứ tự 55 cột nguồn + {SOURCE_FILE_COL}. Thiếu: {missing}. "
            f"{len(expected)} cột đầu thực tế: {names[:len(expected)]}")
    wrong = {}
    for name, kind in SOURCE_COLUMNS + [(SOURCE_FILE_COL, "string")]:
        actual = schema.field(name).type
        if actual != ARROW_TYPE[kind]:
            wrong[name] = (str(actual), str(ARROW_TYPE[kind]))
    if SOURCE_ROW_COL in names and schema.field(SOURCE_ROW_COL).type != pa.int64():
        wrong[SOURCE_ROW_COL] = (str(schema.field(SOURCE_ROW_COL).type), "int64")
    if wrong:
        raise SilverSchemaError(f"Sai kiểu dữ liệu (thực tế, hợp đồng): {wrong}")
    return names[len(expected):]


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def read_silver(silver_dir: Path) -> SilverInput:
    """Đọc mọi file Parquet trong thư mục Silver theo thứ tự tên file, giữ thứ tự dòng trong file."""
    silver_dir = Path(silver_dir)
    files = sorted(p for p in silver_dir.rglob("*.parquet") if not p.name.startswith(("_", ".")))
    if not files:
        raise FileNotFoundError(f"Không có file Parquet trong {silver_dir}")
    tables, info, extras = [], [], None
    for p in files:
        pf = pq.ParquetFile(p)
        extra = validate_schema(pf.schema_arrow)
        if extras is None:
            extras = extra
        elif extra != extras:
            raise SilverSchemaError(f"Các file Silver có cột thêm khác nhau: {extras} vs {extra} ({p.name})")
        t = pf.read()
        tables.append(t)
        info.append({"path": p.relative_to(silver_dir).as_posix(), "rows": t.num_rows,
                     "bytes": p.stat().st_size, "sha256": _sha256(p)})
    table = pa.concat_tables(tables)
    if table.num_rows == 0:
        raise SilverSchemaError("Silver không có dòng nào")
    frame = table.to_pandas()
    for c in ["FLOW_START_MILLISECONDS", "FLOW_END_MILLISECONDS", SOURCE_FILE_COL]:
        if frame[c].isna().any():
            raise SilverSchemaError(f"{c} có NULL; Silver hợp lệ không được có NULL ở cột này")
    return SilverInput(frame=frame, files=info, extra_columns=list(extras or []))


def source_file_name(value: str) -> str:
    """Tên file gốc từ `_source_file` (hiện Batch ghi đường dẫn tương đối lồng nhau)."""
    return PurePosixPath(str(value).replace("\\", "/")).name


def _normalize_rates(frame: pd.DataFrame) -> pd.DataFrame:
    """Áp quy tắc Silver cho Raw để so sánh: cột double -> float64, NaN/Inf -> NULL."""
    out = frame.copy()
    for name, kind in SOURCE_COLUMNS:
        if kind == "double":
            out[name] = pd.to_numeric(out[name], errors="coerce").astype("float64").replace([np.inf, -np.inf], np.nan)
    return out


def verify_fixture_positions(frame: pd.DataFrame, raw_dir: Path) -> Dict:
    """Xác minh dòng thứ k (theo thứ tự đọc) của mỗi file nguồn trong Silver = dòng vật lý k của file Raw.

    Chỉ đọc phần đầu file Raw đủ số dòng cần so sánh. Trả về báo cáo; raise FlowIdError nếu lệch.
    """
    raw_dir = Path(raw_dir)
    cols = [name for name, _ in SOURCE_COLUMNS]
    report = {}
    names = frame[SOURCE_FILE_COL].map(source_file_name)
    for name, group in frame.groupby(names, sort=True):
        raw_path = raw_dir / name
        if not raw_path.is_file():
            raise FlowIdError(f"Không có file Raw để xác minh vị trí dòng: {raw_path}")
        need = len(group)
        pf = pq.ParquetFile(raw_path)
        if need > pf.metadata.num_rows:
            raise FlowIdError(f"Silver có {need} dòng của {name} nhưng Raw chỉ có {pf.metadata.num_rows}")
        batches, got = [], 0
        for batch in pf.iter_batches(batch_size=min(need, 65_536), columns=cols, use_threads=False):
            batches.append(batch)
            got += batch.num_rows
            if got >= need:
                break
        raw = _normalize_rates(pa.Table.from_batches(batches).slice(0, need).to_pandas())
        silver = group[cols].reset_index(drop=True)
        mismatched = []
        for c in cols:
            a, b = silver[c], raw[c]
            same = (a.astype("float64").to_numpy() == b.astype("float64").to_numpy()) | (a.isna().to_numpy() & b.isna().to_numpy()) \
                if a.dtype.kind == "f" or b.dtype.kind == "f" else (a.to_numpy() == b.to_numpy())
            if not bool(np.all(same)):
                mismatched.append(c)
        if mismatched:
            raise FlowIdError(f"{name}: Silver KHÔNG khớp dòng vật lý 0..{need - 1} của Raw ở cột {mismatched}; "
                              "không thể dùng vị trí làm ID tạm")
        report[name] = {"rows_verified": need, "raw_positions": [0, need - 1], "raw_file_rows": pf.metadata.num_rows}
    return report


def assign_flow_ids(frame: pd.DataFrame, raw_dir: Optional[Path]) -> Dict:
    """Thêm cột source_file_name, fixture/source row và flow_id vào frame (tại chỗ). Trả về thông tin ID."""
    frame["source_file_name"] = frame[SOURCE_FILE_COL].map(source_file_name)
    if SOURCE_ROW_COL in frame.columns:
        if frame[SOURCE_ROW_COL].isna().any():
            raise FlowIdError(f"{SOURCE_ROW_COL} có NULL")
        frame["source_row"] = frame[SOURCE_ROW_COL].astype("int64")
        kind, verification = FLOW_ID_SOURCE_ROW, None
    else:
        if raw_dir is None:
            raise FlowIdError(f"Silver chưa có {SOURCE_ROW_COL}. Cần raw_dir để xác minh vị trí dòng trước khi "
                              "dùng ID tạm cho fixture; không tự đánh số khi chưa xác minh.")
        verification = verify_fixture_positions(frame, raw_dir)
        frame["source_row"] = frame.groupby("source_file_name", sort=False).cumcount().astype("int64")
        kind = FLOW_ID_FIXTURE
    frame["flow_id"] = frame["source_file_name"] + ":" + frame["source_row"].astype(str)
    frame["flow_id_kind"] = kind
    dup = frame["flow_id"].duplicated()
    if dup.any():
        raise FlowIdError(f"flow_id trùng: {frame.loc[dup, 'flow_id'].head(5).tolist()}")
    return {"kind": kind, "stable_for_integration": kind == FLOW_ID_SOURCE_ROW, "verification": verification}
