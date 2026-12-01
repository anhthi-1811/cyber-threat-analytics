"""Kiểu kết quả chung cho mọi nguồn dữ liệu và các hàm đọc file có kiểm tra schema.

Nguyên tắc: không bao giờ tự điền số. Nguồn thiếu → NOT_CONNECTED; file rỗng → EMPTY;
thiếu cột bắt buộc → SCHEMA_ERROR; lỗi đọc → ERROR. Chỉ đọc, không ghi.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Iterable, List, Optional, Sequence

import pandas as pd


class Status(str, Enum):
    OK = "ok"
    NOT_CONNECTED = "not_connected"
    EMPTY = "empty"
    SCHEMA_ERROR = "schema_error"
    ERROR = "error"


@dataclass
class SourceResult:
    name: str
    status: Status
    path: Optional[str] = None
    data: Any = None
    message: str = ""
    warnings: List[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.status == Status.OK


def missing_columns(columns: Iterable[str], required: Sequence[str]) -> List[str]:
    present = set(columns)
    return [c for c in required if c not in present]


def _schema_error(name: str, path: Path, missing: List[str], actual: Iterable[str]) -> SourceResult:
    return SourceResult(name, Status.SCHEMA_ERROR, str(path),
                        message=f"Thiếu cột bắt buộc: {missing}. Cột hiện có: {list(actual)}")


def read_csv_source(name: str, path: Path, required: Sequence[str]) -> SourceResult:
    if not path.is_file():
        return SourceResult(name, Status.NOT_CONNECTED, str(path), message="File không tồn tại")
    try:
        df = pd.read_csv(path)
    except pd.errors.EmptyDataError:
        return SourceResult(name, Status.EMPTY, str(path), message="File rỗng")
    except Exception as exc:  # noqa: BLE001 - báo lỗi đọc cho người dùng thay vì crash
        return SourceResult(name, Status.ERROR, str(path), message=f"Không đọc được CSV: {exc}")
    miss = missing_columns(df.columns, required)
    if miss:
        return _schema_error(name, path, miss, df.columns)
    if df.empty:
        return SourceResult(name, Status.EMPTY, str(path), message="Có header nhưng không có dòng dữ liệu")
    return SourceResult(name, Status.OK, str(path), data=df)


def _has_parquet(path: Path) -> bool:
    if path.is_file():
        return True
    return any(p.suffix == ".parquet" and not p.name.startswith(("_", "."))
               for p in path.rglob("*.parquet"))


def read_parquet_source(name: str, path: Path, required: Sequence[str]) -> SourceResult:
    if not path.exists():
        return SourceResult(name, Status.NOT_CONNECTED, str(path), message="Đường dẫn không tồn tại")
    if not _has_parquet(path):
        return SourceResult(name, Status.NOT_CONNECTED, str(path), message="Thư mục chưa có file Parquet")
    try:
        df = pd.read_parquet(path)
    except Exception as exc:  # noqa: BLE001
        return SourceResult(name, Status.ERROR, str(path), message=f"Không đọc được Parquet: {exc}")
    miss = missing_columns(df.columns, required)
    if miss:
        return _schema_error(name, path, miss, df.columns)
    if df.empty:
        return SourceResult(name, Status.EMPTY, str(path), message="Bảng không có dòng nào")
    return SourceResult(name, Status.OK, str(path), data=df)


def read_json_source(name: str, path: Path, required_keys: Sequence[str] = ()) -> SourceResult:
    if not path.is_file():
        return SourceResult(name, Status.NOT_CONNECTED, str(path), message="File không tồn tại")
    try:
        text = path.read_text(encoding="utf-8")
    except Exception as exc:  # noqa: BLE001
        return SourceResult(name, Status.ERROR, str(path), message=f"Không đọc được file: {exc}")
    if not text.strip():
        return SourceResult(name, Status.EMPTY, str(path), message="File rỗng")
    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        return SourceResult(name, Status.ERROR, str(path), message=f"JSON không hợp lệ: {exc}")
    if not isinstance(obj, dict):
        return SourceResult(name, Status.SCHEMA_ERROR, str(path), message="JSON gốc không phải object")
    miss = [k for k in required_keys if k not in obj]
    if miss:
        return SourceResult(name, Status.SCHEMA_ERROR, str(path),
                            message=f"Thiếu khóa bắt buộc: {miss}. Khóa hiện có: {sorted(obj)}")
    return SourceResult(name, Status.OK, str(path), data=obj)


def to_numeric(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    """Ép kiểu số; giá trị không hợp lệ thành NaN (hiển thị 'không có'), không thay bằng 0."""
    out = df.copy()
    for c in columns:
        if c in out.columns:
            out[c] = pd.to_numeric(out[c], errors="coerce")
    return out


def to_utc(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, errors="coerce")
