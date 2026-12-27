"""CLI Detection v2 (chạy từ root repository).

    PYTHONPATH=src python -m detection.v2 freeze-split \
        --silver-dir <silver> --out notebooks/detection/split_v2.json
    PYTHONPATH=src python -m detection.v2 select \
        --silver-dir <silver> --split notebooks/detection/split_v2.json \
        --output-root data/detection/v2 --run-id <id> [--allow-tentative]
    PYTHONPATH=src python -m detection.v2 evaluate-test \
        --selection-dir data/detection/v2/<select_id> --raw-dir <raw> \
        --equivalence-silver-dir <silver dev> --split notebooks/detection/split_v2.json \
        --output-root data/detection/v2-test --run-id <id>      # D18: chỉ chạy một lần

Exit code: 0 thành công · 2 lỗi đầu vào/protocol/split · 3 output đã tồn tại · 4 Raw ≠ Silver · 1 lỗi khác.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ..silver import SilverSchemaError
from .protocol import ProtocolError
from .run import OutputExistsError, freeze_split, run_selection, write_selection
from .test_eval import EquivalenceError, run_test

DEFAULT_PROTOCOL = Path("notebooks/detection/protocol_v2.json")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m detection.v2", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    fz = sub.add_parser("freeze-split", help="Đóng băng mốc validation (chỉ đọc timestamp)")
    fz.add_argument("--silver-dir", type=Path, required=True)
    fz.add_argument("--protocol", type=Path, default=DEFAULT_PROTOCOL)
    fz.add_argument("--out", type=Path, required=True)
    sel = sub.add_parser("select", help="Sinh ứng viên trên Train, chọn trên Validation theo D13")
    sel.add_argument("--silver-dir", type=Path, required=True)
    sel.add_argument("--protocol", type=Path, default=DEFAULT_PROTOCOL)
    sel.add_argument("--split", type=Path, required=True)
    sel.add_argument("--output-root", type=Path, required=True)
    sel.add_argument("--run-id", required=True)
    sel.add_argument("--allow-tentative", action="store_true",
                     help="Cho phép chạy khi tiêu chí chưa locked (chỉ dùng cho dữ liệu dev/giả lập)")
    te = sub.add_parser("evaluate-test", help="D18: chấm Test một lần cho rule mức phụ đã khoá")
    te.add_argument("--selection-dir", type=Path, required=True)
    te.add_argument("--raw-dir", type=Path, required=True)
    te.add_argument("--equivalence-silver-dir", type=Path, required=True)
    te.add_argument("--protocol", type=Path, default=DEFAULT_PROTOCOL)
    te.add_argument("--split", type=Path, required=True)
    te.add_argument("--output-root", type=Path, required=True)
    te.add_argument("--run-id", required=True)
    a = p.parse_args(argv)
    try:
        if a.cmd == "evaluate-test":
            target = run_test(a.selection_dir, a.raw_dir, a.equivalence_silver_dir, a.protocol, a.split,
                              a.output_root, a.run_id)
            r = json.loads((target / "test_report.json").read_text(encoding="utf-8"))
            print(json.dumps({"output": str(target), "test_rows": r["test_rows"],
                              "equivalence": r["equivalence_raw_vs_silver"]["result"],
                              "results": {x["level"]: {k: x["test"][k] for k in ("fpr", "recall", "precision")}
                                          for x in r["results"]}}, ensure_ascii=False))
            return 0
        if a.cmd == "freeze-split":
            split = freeze_split(a.silver_dir, a.protocol, a.out)
            print(json.dumps({"out": str(a.out), "validation_cutoff_utc": split["validation_cutoff_utc"],
                              "counts": split["counts"]}, ensure_ascii=False))
            return 0
        result = run_selection(a.silver_dir, a.protocol, a.split, a.run_id, allow_tentative=a.allow_tentative)
        target = write_selection(result, a.output_root)
    except EquivalenceError as exc:
        print(f"ERROR equivalence: {exc}", file=sys.stderr)
        return 4
    except (ProtocolError, SilverSchemaError, FileNotFoundError, ValueError, KeyError) as exc:
        print(f"ERROR input: {exc}", file=sys.stderr)
        return 2
    except (OutputExistsError, FileExistsError) as exc:
        print(f"ERROR output: {exc}", file=sys.stderr)
        return 3
    r = result.report
    print(json.dumps({"output": str(target), "outcome": r["outcome"], "selected_rule_id": r["selected_rule_id"],
                      "candidates": r["candidates"]["generated"],
                      "levels": {e["level"]: (e["best"]["id"] if e["best"] else None) for e in r["levels"]},
                      "tentative_criteria": r["protocol"]["ran_with_tentative_criteria"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
