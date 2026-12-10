"""Test Detection v2 trên Silver GIẢ LẬP (đúng schema 55 cột + _source_file), không dùng dữ liệu thật."""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from detection_test_paths import ROOT, SILVER_DIR, needs_silver
from streaming.contract import SOURCE_COLUMNS
from detection.v2.__main__ import main as cli
from detection.v2.candidates import Condition, Candidate, candidate_mask, generate
from detection.v2.data import (DEVELOPMENT, PURGED_TEST, PURGED_VAL, TEST, TRAIN, VALIDATION, INVALID,
                               assign_split, derive_validation_cutoff, read_development)
from detection.v2.evaluate import LabelledSet, passes, rank_key, select
from detection.v2.protocol import Level, ProtocolError, load_protocol
from detection.v2.run import OutputExistsError, freeze_split, run_selection, write_selection

PROTOCOL = ROOT / "notebooks/detection/protocol_v2.json"
TEST_CUTOFF = 1556226571343
ARROW = {"long": pa.int64(), "double": pa.float64(), "string": pa.string()}


def _silver_frame(n, start0, step, attack_bytes, seed, attack_every=3, label_noise=False):
    """Flow giả lập: mỗi dòng thứ `attack_every` là Attack với IN_BYTES lớn (tín hiệu cài sẵn)."""
    rng = np.random.default_rng(seed)
    cols = {}
    for name, kind in SOURCE_COLUMNS:
        cols[name] = (rng.integers(0, 50, n) if kind == "long" else rng.random(n) if kind == "double"
                      else np.array(["10.0.0.1"] * n, dtype=object))
    start = start0 + np.arange(n, dtype=np.int64) * step
    cols["FLOW_START_MILLISECONDS"], cols["FLOW_END_MILLISECONDS"] = start, start + 10
    label = (np.arange(n) % attack_every == 0).astype(np.int64)
    if label_noise:
        label = rng.permutation(label)
    cols["Label"] = label
    cols["Attack"] = np.where(label == 1, np.where(np.arange(n) % 2 == 0, "DDoS", "scanning"), "Benign").astype(object)
    in_bytes = rng.integers(40, 400, n)
    if not label_noise:
        in_bytes = np.where(label == 1, attack_bytes + rng.integers(0, 1000, n), in_bytes)
    cols["IN_BYTES"], cols["OUT_BYTES"] = in_bytes, rng.integers(0, 100, n)
    cols["IN_PKTS"], cols["OUT_PKTS"] = rng.integers(1, 20, n), rng.integers(0, 20, n)
    cols["PROTOCOL"] = np.full(n, 6)
    return cols


def _write_silver(path, files):
    path.mkdir(parents=True)
    for i, (name, cols) in enumerate(files):
        arrays = [pa.array(cols[c], type=ARROW[k]) for c, k in SOURCE_COLUMNS]
        n = len(cols["Label"])
        arrays.append(pa.array([f"data/raw/{name}"] * n, type=pa.string()))
        schema = pa.schema([(c, ARROW[k]) for c, k in SOURCE_COLUMNS] + [("_source_file", pa.string())])
        pq.write_table(pa.Table.from_arrays(arrays, schema=schema), path / f"part-{i:05d}.parquet")
    return path


def _protocol(tmp_path, status="tentative", **over):
    data = json.loads(PROTOCOL.read_text(encoding="utf-8"))
    data["criteria_status"] = status
    for k, v in over.items():
        data[k] = v
    p = tmp_path / f"protocol-{status}.json"
    p.write_text(json.dumps(data), encoding="utf-8")
    return p


@pytest.fixture
def silver(tmp_path):
    base = TEST_CUTOFF - 3_000 * 1000
    files = [("merged_part_0.parquet", _silver_frame(3_000, base, 1000, 50_000, 1)),
             ("merged_part_10.parquet", _silver_frame(3_000, base + 500, 1000, 50_000, 2))]
    # 200 dòng vùng Test có nhãn đều là Attack: nếu bị đọc, label summary sẽ lộ ra
    test_part = _silver_frame(200, TEST_CUTOFF, 1000, 50_000, 3, attack_every=1)
    files.append(("merged_part_20.parquet", test_part))
    return _write_silver(tmp_path / "silver", files)


# --------------------------------------------------------------------------- split
def test_assign_split_boundaries():
    v, t = 100, 200
    start = np.array([10, 95, 100, 150, 195, 200, 250, 50])
    end = np.array([20, 100, 110, 160, 200, 210, 260, 40])
    got = assign_split(start, end, t, v).tolist()
    assert got == [TRAIN, PURGED_VAL, VALIDATION, VALIDATION, PURGED_TEST, TEST, TEST, INVALID]
    assert assign_split(start, end, t).tolist()[:4] == [DEVELOPMENT] * 4


def test_validation_cutoff_is_nearest_quantile():
    assert derive_validation_cutoff(np.arange(1, 11), 0.2) == 8
    with pytest.raises(ValueError):
        derive_validation_cutoff([], 0.2)


def test_read_development_drops_test_rows(silver):
    dev = read_development(silver, TEST_CUTOFF, TEST_CUTOFF - 1_000 * 1000)
    assert dev.counts[TEST] == 200
    assert set(dev.frame.split) == {TRAIN, VALIDATION}
    assert dev.frame.FLOW_START_MILLISECONDS.max() < TEST_CUTOFF
    assert "merged_part_20.parquet" not in set(dev.frame.source_file_name)
    assert not any(c.startswith("IPV4") for c in dev.frame.columns)


def test_row_hash_flags_cross_file_duplicates(tmp_path):
    cols = _silver_frame(10, TEST_CUTOFF - 10**7, 1000, 50_000, 7)
    path = _write_silver(tmp_path / "dup", [("merged_part_1.parquet", cols), ("merged_part_2.parquet", cols)])
    dev = read_development(path, TEST_CUTOFF, TEST_CUTOFF - 1)
    assert dev.frame.row_hash.duplicated().sum() == 10      # _source_file không nằm trong khoá


# --------------------------------------------------------------------------- protocol
def test_repo_protocol_matches_d13():
    p = load_protocol(PROTOCOL)
    lv = {x.name: x for x in p.levels}
    assert (lv["primary"].fpr_max, lv["primary"].source_fpr_max, lv["primary"].source_min_benign,
            lv["primary"].recall_min) == (0.01, 0.05, 100, 0.10)
    assert (lv["secondary_1"].fpr_max, lv["secondary_1"].recall_min) == (0.02, 0.10)
    assert (lv["secondary_2"].fpr_max, lv["secondary_2"].recall_min) == (0.01, 0.05)
    assert p.primary.name == "primary" and p.data["split"]["test_cutoff_ms"] == TEST_CUTOFF


def test_protocol_rejects_feature_outside_allowlist(tmp_path):
    data = json.loads(PROTOCOL.read_text(encoding="utf-8"))
    data["candidates"]["families"]["H1_volume"]["features"].append("IPV4_SRC_ADDR")
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ProtocolError):
        load_protocol(bad)


# --------------------------------------------------------------------------- evaluate
def test_per_source_fpr_can_reject_rule_with_low_overall_fpr():
    # file A: 1000 Benign, 0 FP; file B: 100 Benign, 8 FP → FPR toàn tập 0,73% nhưng file B 8% > 5%
    y = np.r_[np.zeros(1000), np.zeros(100), np.ones(100)].astype(int)
    files = ["a"] * 1000 + ["b"] * 100 + ["a"] * 100
    mask = np.zeros(len(y), bool)
    mask[1000:1008] = True
    mask[1100:1150] = True
    m = LabelledSet(y, ["Benign"] * 1100 + ["DDoS"] * 100, files).metrics(mask, 100)
    lv = Level("primary", "select", 0.01, 0.05, 100, 0.10)
    assert m["fpr"] < 0.01 and m["worst_source_fpr"] == pytest.approx(0.08)
    assert not passes(m, lv)
    assert passes(m, Level("x", "report_only", 0.01, 0.10, 100, 0.10))


def test_priority_recall_then_precision_then_conditions_then_id():
    rows = [{"id": "b", "recall": 0.2, "precision": 0.5, "n_conditions": 1},
            {"id": "a", "recall": 0.2, "precision": 0.5, "n_conditions": 1},
            {"id": "c", "recall": 0.2, "precision": 0.9, "n_conditions": 3},
            {"id": "d", "recall": 0.3, "precision": 0.1, "n_conditions": 3}]
    assert [r["id"] for r in sorted(rows, key=rank_key)] == ["d", "c", "a", "b"]


def test_per_attack_reports_only_present_types():
    ls = LabelledSet([1, 1, 1, 0], ["DDoS", "DDoS", "xss", "Benign"], ["f"] * 4)
    out = ls.per_attack(np.array([True, False, False, False]), seen_in_train=["DDoS"])
    assert out == [{"Attack": "DDoS", "n": 2, "detected": 1, "recall": 0.5, "seen_in_train": True},
                   {"Attack": "xss", "n": 1, "detected": 0, "recall": 0.0, "seen_in_train": False}]


def test_recall_by_seen_uses_exact_labels():
    ls = LabelledSet([1, 1, 1, 1, 0], ["DDoS", "DDOS_attack-HOIC", "scanning", "scanning", "Benign"], ["f"] * 5)
    out = ls.recall_by_seen(np.array([True, False, True, False, True]), seen_in_train=["DDOS_attack-HOIC", "scanning"])
    # "DDoS" không khớp chính xác "DDOS_attack-HOIC" -> unseen; FP trên Benign không tính vào Recall
    assert out["seen_exact_labels"] == {"attack_flows": 3, "detected": 1, "recall": 1 / 3}
    assert out["unseen_exact_labels"] == {"attack_flows": 1, "detected": 1, "recall": 1.0}


def test_repo_protocol_reporting_is_report_only():
    p = load_protocol(PROTOCOL)
    assert p.data["criteria"]["metric_units"]["recall"].startswith("theo flow")
    assert "không chứng nhận" in p.data["criteria_meaning"] and p.data["reporting"]["role"].startswith("Chỉ báo cáo")
    assert p.data["reporting"]["test_history"]


def test_null_feature_never_alerts():
    f = pd.DataFrame({"total_bytes": [np.nan, np.inf, 10.0]})
    c = Candidate("x", "f", "and", (Condition("total_bytes", "<=", 1e9),))
    assert candidate_mask(f, c).tolist() == [False, False, True]


# --------------------------------------------------------------------------- end-to-end
def test_select_refuses_tentative_criteria_without_flag(silver, tmp_path):
    proto = _protocol(tmp_path)
    split = tmp_path / "split_v2.json"
    freeze_split(silver, proto, split)
    with pytest.raises(ProtocolError, match="locked"):
        run_selection(silver, proto, split, "r1")


def test_end_to_end_selects_planted_rule_and_never_reads_test(silver, tmp_path):
    proto = _protocol(tmp_path, status="locked")
    split_path = tmp_path / "split_v2.json"
    split = freeze_split(silver, proto, split_path)
    assert split["counts"][TEST] == 200 and split["test_evaluated"] is False
    with pytest.raises(OutputExistsError):
        freeze_split(silver, proto, split_path)                     # đã đóng băng thì không suy ra lại

    res = run_selection(silver, proto, split_path, "sel-1")
    r = res.report
    assert r["outcome"] == "selected" and r["test_evaluated"] is False and r["test_rows_dropped_unread"] == 200
    assert r["split"]["input_matches_split_derivation"] is True
    assert r["duplicates"]["validation_rows_in_train"] == 0
    total = r["labels"]["train"]["rows"] + r["labels"]["validation"]["rows"]
    assert total == sum(v for k, v in split["counts"].items() if k in (TRAIN, VALIDATION))
    best = r["levels"][0]["best"]
    assert best["validation"]["recall"] >= 0.10 and best["validation"]["fpr"] <= 0.01
    assert any(c["feature"] in {"total_bytes", "in_bytes_per_packet"} for c in best["spec"]["conditions"])
    assert {a["Attack"] for a in best["per_attack"]} == {"DDoS", "scanning"}
    seen_split = best["recall_by_seen_exact_labels"]
    assert seen_split["seen_exact_labels"]["attack_flows"] + seen_split["unseen_exact_labels"]["attack_flows"] \
        == r["labels"]["validation"]["attack"]
    comp = r["validation_attack_composition"]
    assert comp["seen_exact_labels"] + comp["unseen_exact_labels"] == r["labels"]["validation"]["attack"]
    assert 0 < r["labels"]["validation"]["attack_share"] < 1 and "test_usage" in r
    assert {"recall_seen_exact_labels", "recall_unseen_exact_labels"} <= set(res.validation_results.columns)
    assert "Label" not in json.dumps(res.selected_rule) and res.selected_rule["status"].endswith("not_tested")

    out = write_selection(res, tmp_path / "out")
    assert {p.name for p in out.iterdir()} == {"report.json", "train_screen.csv", "validation_results.csv",
                                                "selected_rule.json", "_SUCCESS"}
    with pytest.raises(OutputExistsError):
        write_selection(res, tmp_path / "out")


def test_negative_result_when_no_rule_meets_criteria(tmp_path):
    base = TEST_CUTOFF - 4_000 * 1000
    path = _write_silver(tmp_path / "noise", [("merged_part_0.parquet",
                                               _silver_frame(4_000, base, 1000, 0, 5, label_noise=True))])
    proto = _protocol(tmp_path, status="locked")
    freeze_split(path, proto, tmp_path / "split.json")
    res = run_selection(path, proto, tmp_path / "split.json", "neg-1")
    assert res.report["outcome"] == "negative_result" and res.selected_rule is None
    out = write_selection(res, tmp_path / "out")
    assert not (out / "selected_rule.json").exists()


def test_cli_exit_codes(silver, tmp_path, capsys):
    proto = _protocol(tmp_path)
    split = tmp_path / "split.json"
    assert cli(["freeze-split", "--silver-dir", str(silver), "--protocol", str(proto), "--out", str(split)]) == 0
    assert cli(["freeze-split", "--silver-dir", str(silver), "--protocol", str(proto), "--out", str(split)]) == 3
    args = ["select", "--silver-dir", str(silver), "--protocol", str(proto), "--split", str(split),
            "--output-root", str(tmp_path / "o"), "--run-id", "c1"]
    assert cli(args) == 2                                      # tiêu chí chưa locked
    assert cli(args + ["--allow-tentative"]) == 0
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["tentative_criteria"] is True
    assert cli(args + ["--allow-tentative"]) == 3


@needs_silver
def test_freeze_split_runs_on_real_silver_sample(tmp_path):
    """Silver mẫu dev-v1 (20.000 dòng, toàn vùng Train v1): chỉ kiểm tra đọc được, không đóng băng thật."""
    split = freeze_split(SILVER_DIR, PROTOCOL, tmp_path / "split.json")
    assert split["counts"].get(TEST, 0) == 0
    assert sum(split["counts"].values()) == 20_000
