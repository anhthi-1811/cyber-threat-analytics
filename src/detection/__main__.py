"""Entrypoint dòng lệnh (Airflow có thể gọi qua BashOperator sau này).

Chạy từ root repository:
    PYTHONPATH=src python -m detection \
        --silver-dir data/batch/week1/dev-v1/silver \
        --raw-dir data/BigFlow-NIDS-V2-Merged-Parquet \
        --output-root data/detection/runs \
        --run-id fixture-20261201-001 --processed-at 2026-12-01T00:00:00Z

Exit code: 0 thành công (có _SUCCESS) · 2 lỗi đầu vào/schema/config/ID · 3 run đã tồn tại · 1 lỗi khác.
--if-exists verify (dùng cho retry của Airflow): nếu run đã publish và trùng nội dung/đầu vào/config
thì trả 0 ("already_published"), khác thì trả 3. Không bao giờ ghi đè.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .pipeline import OutputExistsError, compare_with_published, run_detection, run_dir, write_outputs
from .rules import RuleConfigError
from .silver import FlowIdError, SilverSchemaError


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m detection", description=__doc__.split("\n")[0])
    p.add_argument("--silver-dir", type=Path, required=True)
    p.add_argument("--output-root", type=Path, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--baseline-config", type=Path, default=Path("notebooks/detection/baseline_config.json"))
    p.add_argument("--split-v1", type=Path, default=Path("notebooks/detection/split_v1.json"))
    p.add_argument("--raw-dir", type=Path, default=None,
                   help="Chỉ cần khi Silver chưa có _source_row: xác minh vị trí dòng cho ID tạm của fixture")
    p.add_argument("--processed-at", default=None, help="ISO-8601 có múi giờ; mặc định là thời điểm hiện tại (UTC)")
    p.add_argument("--dry-run", action="store_true", help="Tính và in manifest, không ghi file")
    p.add_argument("--if-exists", choices=["fail", "verify"], default="fail",
                   help="Khi run_id đã có output: fail (exit 3) hoặc verify (exit 0 nếu trùng nội dung)")
    a = p.parse_args(argv)
    try:
        result = run_detection(a.silver_dir, a.baseline_config, a.split_v1, a.run_id,
                               raw_dir=a.raw_dir, processed_at=a.processed_at)
        if a.dry_run:
            print(json.dumps(result.manifest["counts"]))
            return 0
        target = run_dir(a.output_root, a.run_id)
        if target.exists() and a.if_exists == "verify":
            diff = compare_with_published(result, target)
            if diff:
                print(f"ERROR output: {target} đã tồn tại nhưng khác ở {diff}; không ghi đè", file=sys.stderr)
                return 3
            print(json.dumps({"output": str(target), "status": "already_published", **result.manifest["counts"]},
                             ensure_ascii=False))
            return 0
        target = write_outputs(result, a.output_root)
    except (SilverSchemaError, FlowIdError, RuleConfigError, FileNotFoundError, ValueError) as exc:
        print(f"ERROR input: {exc}", file=sys.stderr)
        return 2
    except OutputExistsError as exc:
        print(f"ERROR output: {exc}", file=sys.stderr)
        return 3
    print(json.dumps({"output": str(target), "status": "published", **result.manifest["counts"],
                      "flow_id_kind": result.manifest["flow_id"]["kind"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
