"""D18: chấm Test một lần trên Raw sau khi chứng minh Raw ≡ Silver. Dữ liệu GIẢ LẬP, không dùng dữ liệu thật."""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from streaming.contract import SOURCE_COLUMNS
from detection.features import compute_features
from detection.v2.__main__ import main as cli
from detection.v2.candidates import candidate_mask
from detection.v2.run import OutputExistsError, freeze_split, run_selection, write_selection
from detection.v2.test_eval import EquivalenceError, frozen_rules, run_test

from test_v2 import ARROW, TEST_CUTOFF, _protocol, _silver_frame

SCHEMA = pa.schema([(c, ARROW[k]) for c, k in SOURCE_COLUMNS])


def _table(cols):
    return pa.Table.from_arrays([pa.array(cols[c], type=ARROW[k]) for c, k in SOURCE_COLUMNS], schema=SCHEMA)


@pytest.fixture
def setup(tmp_path):
    """Raw: 1 file dev (Train/Validation) + 1 file có vùng Test. Silver dev = nguyên file dev + lineage."""
    base = TEST_CUTOFF - 4_000 * 1000
    dev = _silver_frame(4_000, base, 1000, 50_000, 1)
    test = _silver_frame(300, TEST_CUTOFF, 1000, 50_000, 2)
    raw = tmp_path / "raw" / "nested"
    raw.mkdir(parents=True)
    pq.write_table(_table(dev), raw / "merged_part_0.parquet")
    pq.write_table(_table(test), raw / "merged_part_20.parquet")
    silver = tmp_path / "silver"
    silver.mkdir()
    t = _table(dev).append_column("_source_file", pa.array(["data/raw/merged_part_0.parquet"] * 4_000))
    t = t.append_column("_source_row", pa.array(np.arange(4_000), type=pa.int64()))
    pq.write_table(t.slice(2_000), silver / "part-00001.parquet")        # thứ tự file khác thứ tự dòng
    pq.write_table(t.slice(0, 2_000), silver / "part-00000.parquet")
    proto = _protocol(tmp_path, status="locked")
    split = tmp_path / "split_v2.json"
    freeze_split(silver, proto, split)
    sel = write_selection(run_selection(silver, proto, split, "sel-1"), tmp_path / "selection")
    return {"raw": tmp_path / "raw", "silver": silver, "proto": proto, "split": split, "sel": sel,
            "out": tmp_path / "v2-test", "test_cols": test}


def _run(s, run_id="t1"):
    return run_test(s["sel"], s["raw"], s["silver"], s["proto"], s["split"], s["out"], run_id)


def test_scores_only_test_rows_with_frozen_rules_and_runs_once(setup):
    out = _run(setup)
    r = json.loads((out / "test_report.json").read_text())
    assert r["equivalence_raw_vs_silver"]["result"] == "PASS"
    assert r["equivalence_raw_vs_silver"]["rows_compared"] == 4_000
    assert r["test_rows"] == 300 and r["test_labels"]["rows"] == 300 and r["conclusion_unchanged"] == "negative_result"
    report = json.loads((setup["sel"] / "report.json").read_text())
    rules = frozen_rules(report)
    assert [x["level"] for x in r["results"]] == [lv for lv, _ in rules]
    t = pd.DataFrame(setup["test_cols"])
    f, y = compute_features(t), t.Label.eq(1).to_numpy()
    for (level, cand), res in zip(rules, r["results"]):
        m = candidate_mask(f, cand)
        assert res["test"]["TP"] == int((m & y).sum()) and res["test"]["FP"] == int((m & ~y).sum())
        assert res["spec"] == cand.spec()
    per_attack = pd.read_csv(out / "test_per_attack.csv")
    assert set(per_attack.Attack) == {"DDoS", "scanning"}
    with pytest.raises(OutputExistsError, match="một lần"):
        _run(setup, "t2")                                       # chấm lại với run_id khác vẫn bị từ chối


def test_stops_before_reading_test_when_raw_differs_from_silver(setup):
    f = next(setup["raw"].rglob("merged_part_0.parquet"))
    t = pq.read_table(f).to_pandas()
    t.loc[1234, "OUT_PKTS"] += 1
    pq.write_table(pa.Table.from_pandas(t, schema=SCHEMA, preserve_index=False), f)
    with pytest.raises(EquivalenceError, match="OUT_PKTS"):
        _run(setup)
    assert not setup["out"].exists()


def test_refuses_when_protocol_changed_after_selection(setup):
    data = json.loads(setup["proto"].read_text())
    data["reporting"] = {"notes": "sửa sau khi chọn"}
    setup["proto"].write_text(json.dumps(data))
    with pytest.raises(ValueError, match="sha256 protocol"):
        _run(setup)


def test_cli_evaluate_test(setup, capsys):
    args = ["evaluate-test", "--selection-dir", str(setup["sel"]), "--raw-dir", str(setup["raw"]),
            "--equivalence-silver-dir", str(setup["silver"]), "--protocol", str(setup["proto"]),
            "--split", str(setup["split"]), "--output-root", str(setup["out"]), "--run-id", "c1"]
    assert cli(args) == 0 and json.loads(capsys.readouterr().out)["equivalence"] == "PASS"
    assert cli(args[:-1] + ["c2"]) == 3
