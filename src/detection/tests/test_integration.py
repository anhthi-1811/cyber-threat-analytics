"""Integration test trên Silver mẫu THẬT (20.000 flow từ Batch).

Chỉ kiểm tra tính đúng của đường ống (số lượng, lineage, schema, thời gian, ổn định, parity với
định nghĩa đã đóng băng). KHÔNG tính Precision/Recall/F1 hay metric nào từ ground truth.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from detection_test_paths import CONFIG, NB01, RAW_DIR, SILVER_DIR, SPLIT_V1, needs_raw, needs_silver
from detection.__main__ import main as cli
from detection.features import FEATURE_SQL, INPUT_COLUMNS, compute_features
from detection.pipeline import OutputExistsError, run_detection, write_outputs
from detection.rules import load_frozen_rule, predict, to_sql
from detection.silver import read_silver

pytestmark = [needs_silver, needs_raw]
TS = "2026-12-01T00:00:00Z"


@pytest.fixture(scope="module")
def result():
    return run_detection(SILVER_DIR, CONFIG, SPLIT_V1, "it-a", raw_dir=RAW_DIR, processed_at=TS)


def _notebook_functions():
    """Thực thi đúng make_features / condition_mask / predict từ cell [11] của notebook 01 (đã đóng băng)."""
    nb = json.loads(NB01.read_text(encoding="utf-8"))
    src = "".join(nb["cells"][11]["source"])
    code = src.split("X_train=make_features(train)")[0] + "\n" + \
        src[src.index("def condition_mask"):src.index("# Meaningful metric")]
    ns = {"pd": pd, "np": np}
    exec(compile(code, "01_detection_baseline.ipynb[11]", "exec"), ns)  # noqa: S102 - mã nguồn trong repo
    return ns["make_features"], ns["predict"]


def test_counts_lineage_and_no_duplicates(result):
    p, a, g = result.predictions, result.alerts, result.ground_truth
    n = sum(pq.read_metadata(f).num_rows for f in SILVER_DIR.glob("*.parquet"))
    assert n == 20_000 and len(p) == n and len(g) == n
    assert p.flow_id.is_unique and g.flow_id.is_unique and a.flow_id.is_unique
    assert set(a.flow_id) <= set(p.flow_id) and len(a) == int(p.prediction.sum())
    assert set(p.prediction.unique()) <= {0, 1}
    assert p.groupby("source_file_name").size().to_dict() == {"merged_part_0.parquet": 10_000,
                                                              "merged_part_10.parquet": 10_000}
    assert p.groupby("source_file_name").source_row.agg(["min", "max"]).to_dict("list") == \
        {"min": [0, 0], "max": [9_999, 9_999]}
    assert (p.flow_id_kind == "fixture_raw_verified").all()
    assert result.manifest["flow_id"]["stable_for_integration"] is False


def test_alerts_traceable_to_predictions(result):
    p, a = result.predictions.set_index("flow_id"), result.alerts.set_index("flow_id")
    common = [c for c in a.columns if c in p.columns]
    pd.testing.assert_frame_equal(a[common], p.loc[a.index, common])
    assert (a.alert_time == a.event_end_time).all()


def test_ground_truth_kept_separate(result):
    for frame in (result.predictions, result.alerts):
        assert not {"Label", "Attack"} & set(frame.columns)
    assert list(result.ground_truth.columns) == ["detection_run_id", "flow_id", "Label", "Attack"]
    assert result.manifest["evaluation_metrics_computed"] is False


def test_time_semantics_utc(result):
    p = result.predictions
    silver = read_silver(SILVER_DIR).frame
    assert str(p.event_time.dt.tz) == "UTC" and str(p.processed_at_utc.dt.tz) == "UTC"
    assert (p.event_time.astype("int64") // 10**6 == silver.FLOW_START_MILLISECONDS.to_numpy()).all()
    assert (p.event_end_time.astype("int64") // 10**6 == silver.FLOW_END_MILLISECONDS.to_numpy()).all()
    assert p.processed_at_utc.nunique() == 1 and p.processed_at_utc.iloc[0] == pd.Timestamp(TS)
    assert (p.event_end_time >= p.event_time).all()


def test_parity_with_frozen_notebook_definitions(result):
    make_features, nb_predict = _notebook_functions()
    silver = read_silver(SILVER_DIR).frame
    ours = compute_features(silver)
    theirs = make_features(silver)
    pd.testing.assert_frame_equal(ours, theirs[ours.columns], check_dtype=False)
    cfg = json.loads(CONFIG.read_text())
    expected = nb_predict(theirs, cfg["selected_rule"])
    assert np.array_equal(result.predictions.prediction.to_numpy(dtype=bool), expected)


def test_spark_sql_expressions_match_on_real_silver(result):
    """Biểu thức SQL (dùng cho Spark sau này) chạy trên SQLite cho cùng kết quả với pandas."""
    silver = read_silver(SILVER_DIR).frame[INPUT_COLUMNS]
    con = sqlite3.connect(":memory:")
    silver.to_sql("silver", con, index=False)
    ours = compute_features(silver)
    for name, expr in FEATURE_SQL.items():
        got = pd.read_sql(f"SELECT {expr} AS v FROM silver", con).v.astype("float64").to_numpy()
        np.testing.assert_allclose(got, ours[name].to_numpy(dtype="float64"), equal_nan=True, err_msg=name)
    rule = load_frozen_rule(CONFIG, SPLIT_V1)
    sql_pred = pd.read_sql(f"SELECT {to_sql(rule)} AS p FROM silver", con).p.astype(bool).to_numpy()
    assert np.array_equal(sql_pred, result.predictions.prediction.to_numpy(dtype=bool))


def test_rerun_is_stable(result):
    again = run_detection(SILVER_DIR, CONFIG, SPLIT_V1, "it-b", raw_dir=RAW_DIR, processed_at="2027-01-01T00:00:00Z")
    assert again.manifest["content_sha256"] == result.manifest["content_sha256"]
    cols = [c for c in result.predictions.columns if c not in ("detection_run_id", "processed_at_utc")]
    pd.testing.assert_frame_equal(again.predictions[cols], result.predictions[cols])


def _sha_dir(path):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(path.glob("*.parquet"))}


def test_write_outputs_atomic_and_no_overwrite(result, tmp_path):
    before = _sha_dir(SILVER_DIR)
    target = write_outputs(result, tmp_path / "runs")
    assert (target / "_SUCCESS").exists() and target.name == "it-a"
    man = json.loads((target / "_manifest.json").read_text())
    for name in ("predictions", "alerts", "ground_truth"):
        back = pq.read_table(target / name).to_pandas()
        assert len(back) == man["counts"][name]
    for name in ("predictions", "alerts", "ground_truth"):          # đọc theo thư mục như Spark/Dashboard
        t = pq.read_table(target / name)
        assert t.num_rows == man["counts"][name]
        for f in t.schema:
            if str(f.type).startswith("timestamp"):
                assert f.type == pq.read_schema(target / name / "part-0.parquet").field(f.name).type
                assert str(f.type) == "timestamp[us, tz=UTC]", (name, f.name, f.type)
    back = pq.read_table(target / "predictions").to_pandas()
    assert str(back.event_time.dt.tz) == "UTC"
    pd.testing.assert_series_equal(back.event_time, result.predictions.event_time, check_dtype=False)
    with pytest.raises(OutputExistsError):
        write_outputs(result, tmp_path / "runs")
    assert not [p for p in (tmp_path / "runs").iterdir() if p.name.startswith(".detection-")]  # không còn thư mục tạm
    assert _sha_dir(SILVER_DIR) == before                                                     # Silver không bị sửa


def test_cli_exit_codes(tmp_path, capsys):
    args = ["--silver-dir", str(SILVER_DIR), "--output-root", str(tmp_path / "out"), "--run-id", "cli-1",
            "--baseline-config", str(CONFIG), "--split-v1", str(SPLIT_V1), "--processed-at", TS]
    assert cli(args + ["--raw-dir", str(RAW_DIR)]) == 0
    assert (tmp_path / "out" / "cli-1" / "_SUCCESS").exists()
    assert cli(args + ["--raw-dir", str(RAW_DIR)]) == 3                 # run đã tồn tại
    assert cli([*args[:5], "cli-2", *args[6:]]) == 2                   # thiếu --raw-dir: không có cơ sở ID
    assert cli(args[:5] + ["../x"] + args[6:] + ["--raw-dir", str(RAW_DIR)]) == 2   # run_id không hợp lệ


def test_cli_if_exists_verify_for_retries(tmp_path, capsys):
    base = ["--silver-dir", str(SILVER_DIR), "--output-root", str(tmp_path / "out"), "--run-id", "retry-1",
            "--baseline-config", str(CONFIG), "--split-v1", str(SPLIT_V1), "--raw-dir", str(RAW_DIR),
            "--processed-at", TS]
    assert cli(base) == 0
    target = tmp_path / "out" / "retry-1"
    before = {p.name: p.stat().st_mtime_ns for p in target.rglob("*") if p.is_file()}
    capsys.readouterr()
    assert cli(base + ["--if-exists", "verify"]) == 0                       # retry: cùng nội dung -> OK
    assert '"already_published"' in capsys.readouterr().out
    assert before == {p.name: p.stat().st_mtime_ns for p in target.rglob("*") if p.is_file()}   # không ghi lại
    man = json.loads((target / "_manifest.json").read_text())
    man["rule"]["config_sha256"] = "x"
    (target / "_manifest.json").write_text(json.dumps(man))
    assert cli(base + ["--if-exists", "verify"]) == 3                       # khác config -> không chấp nhận
    (target / "_SUCCESS").unlink()
    assert cli(base + ["--if-exists", "verify"]) == 3                       # run dở dang -> không chấp nhận
