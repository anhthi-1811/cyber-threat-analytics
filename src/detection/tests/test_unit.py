"""Unit test: feature, rule, schema, flow_id. Dữ liệu nhỏ dựng tại chỗ hoặc file tạm trong tmp_path."""
from __future__ import annotations

import json
import shutil
import sqlite3

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from detection_test_paths import CONFIG, SILVER_DIR, SPLIT_V1, needs_silver
from detection.features import FEATURE_SQL, FEATURES, FORBIDDEN, INPUT_COLUMNS, compute_features
from detection.rules import FrozenRule, RuleConfigError, load_frozen_rule, predict, to_sql
from detection.silver import (FlowIdError, SilverSchemaError, assign_flow_ids, expected_columns,
                              read_silver, source_file_name, validate_schema)


def _rows(**over):
    base = dict(IN_BYTES=[100, 0, 50, 10], OUT_BYTES=[20, 0, 0, 5], IN_PKTS=[2, 0, 1, 3], OUT_PKTS=[1, 0, 0, 0],
                FLOW_DURATION_MILLISECONDS=[5, 0, 1, 7], LONGEST_FLOW_PKT=[60, 0, 50, 4],
                NUM_PKTS_UP_TO_128_BYTES=[3, 0, 1, 3], PROTOCOL=[6, 6, 17, 6], TCP_FLAGS=[2, 4, 0, np.nan])
    base.update(over)
    return pd.DataFrame(base)


def test_feature_definitions_and_edge_cases():
    x = compute_features(_rows())
    assert list(x.columns) == FEATURES
    assert x.total_bytes.tolist() == [120, 0, 50, 15]
    assert np.isnan(x.duration_ms[1]) and x.duration_ms[0] == 5           # duration 0 -> NULL
    assert np.isnan(x.in_bytes_per_packet[1]) and x.in_bytes_per_packet[0] == 50
    assert np.isnan(x.small_packet_fraction[1])                            # mẫu số 0 -> NULL
    assert x.tcp_syn.tolist()[:3] == [1.0, 0.0, 0.0] and np.isnan(x.tcp_syn[3])   # UDP không giải mã flag
    assert x.tcp_rst.tolist()[:3] == [0.0, 1.0, 0.0]
    assert x.is_tcp.tolist() == [1.0, 1.0, 0.0, 1.0]


def test_features_only_read_allowlisted_columns():
    assert not FORBIDDEN & set(INPUT_COLUMNS) and not any(c.startswith("_") for c in INPUT_COLUMNS)
    df = _rows()
    df["Label"] = [1, 0, 1, 0]
    df["Attack"] = "x"
    pd.testing.assert_frame_equal(compute_features(df), compute_features(_rows()))


def test_sql_features_match_pandas_on_edge_cases():
    df = _rows()
    con = sqlite3.connect(":memory:")
    df.to_sql("t", con, index=False)
    x = compute_features(df)
    for name, expr in FEATURE_SQL.items():
        got = pd.read_sql(f"SELECT {expr} AS v FROM t", con).v.astype("float64").to_numpy()
        np.testing.assert_allclose(got, x[name].to_numpy(dtype="float64"), equal_nan=True, err_msg=name)


def _rule(conditions):
    return FrozenRule("t:r", "t", "r", "test", "0" * 64, {"kind": "and", "conditions": conditions})


def test_predicate_inclusive_boundary_and_nonfinite_false():
    feats = pd.DataFrame({"total_bytes": [10.0, 9.99, np.nan, np.inf]})
    rule = _rule([{"feature": "total_bytes", "op": ">=", "threshold": 10.0}])
    assert predict(feats.replace(np.inf, np.nan), rule).tolist() == [True, False, False, False]
    assert predict(pd.DataFrame({"total_bytes": [np.inf]}), rule).tolist() == [False]


def test_sql_predicate_matches_pandas():
    df = _rows(IN_BYTES=[100, 0, 30, 10], OUT_BYTES=[20, 0, 0, 5])
    rule = _rule([{"feature": "total_bytes", "op": ">=", "threshold": 30.0},
                  {"feature": "in_bytes_per_packet", "op": "<=", "threshold": 50.0}])
    con = sqlite3.connect(":memory:")
    df.to_sql("t", con, index=False)
    got = pd.read_sql(f"SELECT {to_sql(rule)} AS p FROM t", con).p.astype(bool).tolist()
    assert got == predict(compute_features(df), rule).tolist() == [True, False, True, False]


def test_frozen_rule_loads_and_is_not_deployable():
    rule = load_frozen_rule(CONFIG, SPLIT_V1)
    assert rule.rule_id == "raw-rule-poc-v1:single:total_bytes:4"
    assert rule.deployable is False and "not_tested" in rule.status
    assert rule.features_used == ["total_bytes"]
    assert to_sql(rule) == "(COALESCE((IN_BYTES + OUT_BYTES) >= 30691.78000000031, FALSE))"


def test_changed_config_rejected(tmp_path):
    bad = tmp_path / "baseline_config.json"
    cfg = json.loads(CONFIG.read_text())
    cfg["selected_rule"]["conditions"][0]["threshold"] = 1.0
    bad.write_text(json.dumps(cfg))
    with pytest.raises(RuleConfigError, match="đã thay đổi"):
        load_frozen_rule(bad, SPLIT_V1)
    with pytest.raises(RuleConfigError):
        load_frozen_rule(CONFIG, None)


def test_source_file_name_normalization():
    assert source_file_name("BigFlow-NIDS-V2-Merged-Parquet/BigFlow-NIDS-V2-Merged-Parquet/merged_part_0.parquet") \
        == "merged_part_0.parquet"
    assert source_file_name("merged_part_10.parquet") == "merged_part_10.parquet"
    assert source_file_name(r"a\b\merged_part_3.parquet") == "merged_part_3.parquet"


@needs_silver
def test_schema_validation_rejects_order_and_type_changes():
    schema = pq.ParquetDataset(SILVER_DIR).schema
    assert validate_schema(schema) == []
    names = schema.names
    swapped = pa.schema([schema.field(n) for n in [names[1], names[0]] + names[2:]])
    with pytest.raises(SilverSchemaError, match="thứ tự"):
        validate_schema(swapped)
    retyped = schema.set(schema.get_field_index("Label"), pa.field("Label", pa.int32()))
    with pytest.raises(SilverSchemaError, match="Sai kiểu"):
        validate_schema(retyped)
    assert validate_schema(schema.append(pa.field("_source_row", pa.int64()))) == ["_source_row"]


@needs_silver
def test_flow_id_requires_verification_or_source_row(tmp_path):
    frame = read_silver(SILVER_DIR).frame.head(5).copy()
    with pytest.raises(FlowIdError, match="raw_dir"):
        assign_flow_ids(frame.copy(), raw_dir=None)
    with_row = frame.copy()
    with_row["_source_row"] = np.arange(100, 105, dtype="int64")
    info = assign_flow_ids(with_row, raw_dir=None)
    assert info["kind"] == "source_row" and info["stable_for_integration"] is True
    assert with_row.flow_id.iloc[0] == "merged_part_0.parquet:100"


@needs_silver
def test_fixture_ids_rejected_when_rows_do_not_match_raw(tmp_path):
    from detection_test_paths import RAW_DIR
    if not (RAW_DIR / "merged_part_0.parquet").is_file():
        pytest.skip("Chưa có Raw")
    frame = read_silver(SILVER_DIR).frame
    part0 = frame[frame._source_file.str.endswith("merged_part_0.parquet")].head(50)
    shuffled = part0.iloc[::-1].reset_index(drop=True)          # đảo thứ tự -> vị trí không còn đúng
    with pytest.raises(FlowIdError, match="KHÔNG khớp"):
        assign_flow_ids(shuffled, raw_dir=RAW_DIR)
    ok = part0.reset_index(drop=True)
    info = assign_flow_ids(ok, raw_dir=RAW_DIR)
    assert info["kind"] == "fixture_raw_verified" and info["stable_for_integration"] is False
    assert ok.flow_id.tolist()[:2] == ["merged_part_0.parquet:0", "merged_part_0.parquet:1"]


@needs_silver
def test_read_silver_rejects_missing_column(tmp_path):
    src = sorted(SILVER_DIR.glob("*.parquet"))[0]
    t = pq.read_table(src).drop(["TCP_FLAGS"])
    d = tmp_path / "silver"
    d.mkdir()
    pq.write_table(t, d / "x.parquet")
    with pytest.raises(SilverSchemaError, match="TCP_FLAGS"):
        read_silver(d)
    assert expected_columns()[-1] == "_source_file"
