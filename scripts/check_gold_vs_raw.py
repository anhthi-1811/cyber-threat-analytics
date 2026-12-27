"""Đối chiếu độc lập: đếm lại 3 bảng Gold từ file Raw bằng PyArrow (không dùng Spark, không dùng code Batch).

Mục đích: kiểm tra số trên Dashboard (đọc từ Gold) đúng với dữ liệu gốc. Mỗi bảng được đếm lại
theo đúng khoá nhóm của Gold rồi so từng nhóm:
  label_summary          Label × Attack                     → flow_count
  flow_counts_by_hour    giờ UTC của FLOW_START_MILLISECONDS × Label → flow_count
  protocol_port_summary  PROTOCOL × L4_DST_PORT × Label      → flow_count

Điều kiện để so với Raw thay cho Silver: Silver của run có 0 dòng quarantine, tức là cùng tập
dòng với Raw. Script kiểm điều này bằng cách so tổng số dòng Raw với `input_rows` trong
manifest.json của run Gold (khác nhau → báo FAIL, không kết luận).

Chỉ đọc 5 cột (Label, Attack, FLOW_START_MILLISECONDS, PROTOCOL, L4_DST_PORT). Với 67 file
(66.935.021 dòng): khoảng 15 giây, đỉnh RAM khoảng 0,5 GB (đo 27/12 trên M1 8 GB, 2 tiến trình).

Chạy trên máy (cần pandas + pyarrow):
  python scripts/check_gold_vs_raw.py \
      --raw data/BigFlow-NIDS-V2-Merged-Parquet \
      --gold data/gold/run_id=gold-full-20261218 \
      --out reports/gold/gold_vs_raw_gold-full-20261218.csv
Exit code 0 khi mọi phép kiểm ĐẠT, 1 khi có phép KHÔNG ĐẠT.
"""
from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

COLUMNS = ["Label", "Attack", "FLOW_START_MILLISECONDS", "PROTOCOL", "L4_DST_PORT"]
TABLES = {
    "label_summary": ["Label", "Attack"],
    "flow_counts_by_hour": ["hour_utc", "Label"],
    "protocol_port_summary": ["PROTOCOL", "L4_DST_PORT", "Label"],
}


def count_file(path: str) -> dict:
    """Đếm theo khoá của từng bảng trong một file Raw."""
    t = pq.read_table(path, columns=COLUMNS)
    hour = pc.floor_temporal(t["FLOW_START_MILLISECONDS"].cast(pa.int64()).cast(pa.timestamp("ms", tz="UTC")),
                             unit="hour")
    t = t.append_column("hour_utc", hour)
    out = {"rows": t.num_rows}
    for name, keys in TABLES.items():
        out[name] = t.group_by(keys).aggregate([([], "count_all")]).to_pandas()
    return out


def _to_utc(s: pd.Series) -> pd.Series:
    # Spark ghi hour_utc kiểu INT96 nên pyarrow đọc ra không kèm múi giờ; giá trị là giờ UTC.
    return pd.to_datetime(s, utc=True)


def compare(name: str, gold: pd.DataFrame, raw: pd.DataFrame) -> dict:
    keys = TABLES[name]
    raw = raw.groupby(keys, as_index=False, dropna=False)["count_all"].sum()
    if "hour_utc" in keys:
        gold = gold.assign(hour_utc=_to_utc(gold.hour_utc))
        raw = raw.assign(hour_utc=_to_utc(raw.hour_utc))
    m = gold[keys + ["flow_count"]].merge(raw, on=keys, how="outer", indicator=True)
    diff = m[(m._merge != "both") | (m.flow_count != m.count_all)]
    return {
        "check": f"{name}: từng nhóm khớp Raw",
        "result": "PASS" if diff.empty else "FAIL",
        "gold_groups": len(gold), "raw_groups": len(raw), "mismatched_groups": len(diff),
        "gold_flows": int(gold.flow_count.sum()), "raw_flows": int(raw.count_all.sum()),
        "detail": "" if diff.empty else diff.head(5).to_json(orient="records", date_format="iso"),
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--raw", required=True, help="Thư mục chứa file Parquet Raw (tìm đệ quy)")
    ap.add_argument("--gold", required=True, help="Thư mục một run Gold: data/gold/run_id=<id>")
    ap.add_argument("--out", required=True, help="File CSV kết quả")
    ap.add_argument("--workers", type=int, default=2, help="Số tiến trình (mặc định 2, hợp máy 8 GB)")
    a = ap.parse_args(argv)

    raw_files = sorted(str(p) for p in Path(a.raw).rglob("*.parquet"))
    gold_dir = Path(a.gold)
    manifest = json.loads((gold_dir / "manifest.json").read_text())
    if not raw_files:
        print(f"Không thấy file Parquet dưới {a.raw}", file=sys.stderr)
        return 1

    if a.workers <= 1:
        parts = [count_file(f) for f in raw_files]
    else:
        with ProcessPoolExecutor(max_workers=a.workers) as ex:
            parts = list(ex.map(count_file, raw_files))
    raw_rows = sum(p["rows"] for p in parts)

    rows = [{
        "check": "Số dòng Raw = input_rows của run Gold (Silver 0 quarantine)",
        "result": "PASS" if raw_rows == manifest.get("input_rows") else "FAIL",
        "gold_flows": manifest.get("input_rows"), "raw_flows": raw_rows,
        "detail": f"{len(raw_files)} file Raw",
    }]
    for name in TABLES:
        gold = pd.read_parquet(gold_dir / name)
        rows.append(compare(name, gold, pd.concat([p[name] for p in parts], ignore_index=True)))

    out = pd.DataFrame(rows)
    for c in ("gold_groups", "raw_groups", "mismatched_groups"):
        out[c] = out[c].astype("Int64")
    out.insert(0, "gold_run_id", manifest.get("run_id", gold_dir.name.split("=", 1)[-1]))
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(a.out, index=False)
    print(out.drop(columns="detail").to_string(index=False))
    return 0 if out.result.eq("PASS").all() else 1


if __name__ == "__main__":
    sys.exit(main())
