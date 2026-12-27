"""Script scripts/check_gold_vs_raw.py: ĐẠT khi Gold khớp Raw, KHÔNG ĐẠT khi lệch một nhóm hoặc lệch số dòng."""
from __future__ import annotations

import importlib.util
import json

import pandas as pd
import pytest

from dashboard_test_paths import SRC

_spec = importlib.util.spec_from_file_location("check_gold_vs_raw", SRC.parent / "scripts" / "check_gold_vs_raw.py")
CHK = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(CHK)

RAW = pd.DataFrame({
    "Label": [0, 1, 1, 0],
    "Attack": ["Benign", "DDoS", "DDoS", "Benign"],
    # 2019-04-23 16:05 và 16:59 UTC rơi vào giờ 16:00; 17:00 sang giờ kế tiếp.
    "FLOW_START_MILLISECONDS": [1556035500000, 1556038740000, 1556035500000, 1556038800000],
    "PROTOCOL": [6, 6, 17, 6],
    "L4_DST_PORT": [80, 80, 53, 443],
    "IPV4_SRC_ADDR": ["a", "b", "c", "d"],  # cột không đọc
})


def _gold(tmp_path, input_rows=4):
    g = tmp_path / "gold" / "run_id=t"
    hours = pd.to_datetime(RAW.FLOW_START_MILLISECONDS, unit="ms").dt.floor("h")  # naive như INT96 của Spark
    tables = {
        "label_summary": RAW.groupby(["Label", "Attack"]).size(),
        "flow_counts_by_hour": RAW.assign(hour_utc=hours).groupby(["hour_utc", "Label"]).size(),
        "protocol_port_summary": RAW.groupby(["PROTOCOL", "L4_DST_PORT", "Label"]).size(),
    }
    for name, s in tables.items():
        (g / name).mkdir(parents=True)
        s.rename("flow_count").reset_index().to_parquet(g / name / "part-0.parquet")
    (g / "manifest.json").write_text(json.dumps({"run_id": "t", "input_rows": input_rows}))
    return g


def _run(tmp_path, gold):
    raw = tmp_path / "raw"
    raw.mkdir(exist_ok=True)
    RAW.iloc[:2].to_parquet(raw / "merged_part_0.parquet")
    RAW.iloc[2:].to_parquet(raw / "merged_part_1.parquet")
    out = tmp_path / "out.csv"
    code = CHK.main(["--raw", str(raw), "--gold", str(gold), "--out", str(out), "--workers", "1"])
    return code, pd.read_csv(out)


def test_pass_when_gold_matches_raw(tmp_path):
    code, res = _run(tmp_path, _gold(tmp_path))
    assert code == 0 and res.result.eq("PASS").all() and len(res) == 4
    assert res.set_index("check").filter(like="by_hour", axis=0).raw_groups.iloc[0] == 3  # (16h,0) (16h,1) (17h,0)


@pytest.mark.parametrize("break_it", ["group", "rows"])
def test_fail_when_one_group_or_row_total_differs(tmp_path, break_it):
    gold = _gold(tmp_path, input_rows=5 if break_it == "rows" else 4)
    if break_it == "group":
        f = gold / "protocol_port_summary" / "part-0.parquet"
        t = pd.read_parquet(f)
        t.loc[0, "flow_count"] += 1
        t.to_parquet(f)
    code, res = _run(tmp_path, gold)
    assert code == 1
    failed = res[res.result.eq("FAIL")].check.tolist()
    assert len(failed) == 1 and (("protocol_port" in failed[0]) if break_it == "group" else ("input_rows" in failed[0]))
