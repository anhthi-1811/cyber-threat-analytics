"""Kiểm tra đầu vào/đầu ra của pipeline (chỉ đọc). Chạy được độc lập hoặc qua Airflow.

    PYTHONPATH=src python3 -m orchestration.checks raw-inventory --raw-dir data/BigFlow-NIDS-V2-Merged-Parquet
    PYTHONPATH=src python3 -m orchestration.checks silver-ready --silver-dir data/batch/week1/dev-v1/silver [--require-success]

In một dòng JSON ra stdout (Airflow BashOperator đẩy dòng cuối vào XCom). Exit 0 đạt, 2 không đạt.
Chỉ đọc footer/metadata Parquet, không đọc dữ liệu dòng.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Dict

import pyarrow.parquet as pq

EXPECTED_RAW_FILES = 67
EXPECTED_RAW_ROWS = 66_935_021
RATE_COLUMNS = ["SRC_TO_DST_SECOND_BYTES", "DST_TO_SRC_SECOND_BYTES"]


class CheckFailed(RuntimeError):
    pass


def raw_inventory(raw_dir: Path, expected_files: int = EXPECTED_RAW_FILES,
                  expected_rows: int = EXPECTED_RAW_ROWS) -> Dict:
    raw_dir = Path(raw_dir)
    files = sorted(raw_dir.glob("merged_part_*.parquet"))
    if not files:
        raise CheckFailed(f"Không có merged_part_*.parquet trong {raw_dir}")
    rows, groups, columns = 0, {}, None
    for f in files:
        meta = pq.ParquetFile(f)
        rows += meta.metadata.num_rows
        names = meta.schema_arrow.names
        if columns is None:
            columns = names
        elif names != columns:
            raise CheckFailed(f"{f.name}: tập/thứ tự cột khác file đầu tiên")
        key = ",".join(str(meta.schema_arrow.field(c).type) for c in RATE_COLUMNS)
        groups[key] = groups.get(key, 0) + 1
    report = {"check": "raw_inventory", "raw_dir": str(raw_dir), "files": len(files), "rows": rows,
              "columns": len(columns), "rate_type_groups": groups}
    problems = []
    if len(files) != expected_files:
        problems.append(f"số file {len(files)} ≠ {expected_files}")
    if rows != expected_rows:
        problems.append(f"số dòng {rows} ≠ {expected_rows}")
    if problems:
        raise CheckFailed("; ".join(problems) + f" | {json.dumps(report)}")
    return report


def silver_ready(silver_dir: Path, require_success: bool) -> Dict:
    """Silver sẵn sàng cho Detection: có Parquet, đúng schema hợp đồng, (tuỳ chọn) có _SUCCESS."""
    from detection.silver import SilverSchemaError, validate_schema  # dùng chung kiểm tra schema với adapter

    silver_dir = Path(silver_dir)
    if not silver_dir.is_dir():
        raise CheckFailed(f"Không có thư mục Silver: {silver_dir}")
    files = sorted(p for p in silver_dir.rglob("*.parquet") if not p.name.startswith(("_", ".")))
    if not files:
        raise CheckFailed(f"Thư mục Silver không có Parquet: {silver_dir}")
    rows, extras = 0, set()
    for f in files:
        pf = pq.ParquetFile(f)
        try:
            extras.update(validate_schema(pf.schema_arrow))
        except SilverSchemaError as exc:
            raise CheckFailed(f"{f.name}: {exc}") from exc
        rows += pf.metadata.num_rows
    has_success = (silver_dir / "_SUCCESS").is_file()
    manifest = silver_dir.parent / "manifest.json"
    warnings = []
    if not has_success:
        msg = "thiếu _SUCCESS (dấu hoàn thành theo C4)"
        if require_success:
            raise CheckFailed(f"{silver_dir}: {msg}")
        warnings.append(msg + "; chấp nhận vì require_success=False (fixture dev)")
    if "_source_row" not in extras:
        warnings.append("Silver chưa có _source_row: Detection chỉ chạy được ID tạm của fixture (C2)")
    return {"check": "silver_ready", "silver_dir": str(silver_dir), "files": len(files), "rows": rows,
            "extra_columns": sorted(extras), "has_success_marker": has_success,
            "batch_manifest_found": manifest.is_file(), "warnings": warnings}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m orchestration.checks")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("raw-inventory")
    r.add_argument("--raw-dir", type=Path, required=True)
    r.add_argument("--expected-files", type=int, default=EXPECTED_RAW_FILES)
    r.add_argument("--expected-rows", type=int, default=EXPECTED_RAW_ROWS)
    s = sub.add_parser("silver-ready")
    s.add_argument("--silver-dir", type=Path, required=True)
    s.add_argument("--require-success", action="store_true")
    a = p.parse_args(argv)
    try:
        if a.cmd == "raw-inventory":
            report = raw_inventory(a.raw_dir, a.expected_files, a.expected_rows)
        else:
            report = silver_ready(a.silver_dir, a.require_success)
    except CheckFailed as exc:
        print(f"CHECK FAILED: {exc}", file=sys.stderr)
        return 2
    print(json.dumps({"status": "ok", **report}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
