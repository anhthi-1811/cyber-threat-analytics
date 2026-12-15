"""Test tầng data.

- Nhóm 'real': chạy trên file thật trong repo (reports/, baseline_config.json).
- Nhóm 'contract': dùng file tạm trong tmp_path để kiểm tra xử lý thiếu file, file rỗng, schema đổi.
  File tạm chỉ tồn tại trong lúc test, không được Dashboard hiển thị như dữ liệu thật.
"""
from __future__ import annotations

import hashlib
import json

import pandas as pd
import pytest

from dashboard.config import load_config
from dashboard.data import detection as D
from dashboard.data import gold as G
from dashboard.data import streaming as S
from dashboard.data.base import Status

CFG = load_config({})


def _cfg(tmp_path, **paths):
    env = {"CTA_DASHBOARD_ROOT": str(tmp_path)}
    env.update(paths)
    return load_config(env)


# ---------- real repository files ----------

def test_real_run_metrics():
    res = S.load_run_metrics(CFG)
    assert res.status == Status.OK, res.message
    assert len(res.data) >= 1 and res.data.run_id.is_unique
    assert str(res.data.measure_start_utc.dt.tz) == "UTC"


def test_real_reports_per_run():
    runs = S.load_run_metrics(CFG).data
    for run_id, overall in zip(runs.run_id, runs.reconciliation):
        rec = S.load_reconciliation(CFG, run_id)
        assert rec.status == Status.OK, (run_id, rec.message)
        assert set(rec.data.result) <= {"PASS", "FAIL"}
        assert (overall == "PASS") == bool(rec.data.result.eq("PASS").all())
        flow = S.load_flow_counts(CFG, run_id)
        assert flow.status == Status.OK and flow.data.step_no.notna().all()
        valid = flow.data.loc[flow.data.step_no.eq(8), "count"].iloc[0]
        assert valid == runs.set_index("run_id").loc[run_id, "records_valid"]


def test_real_baseline():
    res = D.load_baseline(CFG)
    assert res.status == Status.OK, res.message
    d = res.data
    assert d["accounting_ok"] and d["integrity"]["matches_split_v1"] is True
    assert d["raw"]["split"]["test_evaluated"] is False
    assert d["feasible_stats"]["candidates"] == len(d["results"])
    assert d["selected_rule_text"].startswith("total_bytes ≥")


def test_real_gold_not_connected_here():
    # Gold chưa có trên máy local.
    if CFG.gold_dir.exists():
        pytest.skip("Gold đã có trên máy này")
    assert all(r.status == Status.NOT_CONNECTED for r in G.load_all_gold(CFG).values())


def test_real_sample_run():
    # Run mẫu Streaming chia sẻ trên main (03/12): 21 micro-batch, 200.000 flow hợp lệ.
    run_id = "run-20261130-082237"
    if run_id not in S.list_local_runs(CFG):
        pytest.skip("Chưa có run mẫu trên máy này")
    batches = S.load_batch_metrics(CFG, run_id)
    assert batches.status == Status.OK and len(batches.data) == 21
    assert batches.data.records_valid.sum() == 200_000
    agg = S.load_stream_event_aggregates(CFG, run_id)
    assert agg.status == Status.OK and agg.data["table"].flows.sum() == 200_000


def test_loaders_do_not_modify_sources():
    files = [CFG.reports_dir / "streaming_metrics.csv", CFG.detection_baseline, CFG.split_v1]
    before = {f: hashlib.sha256(f.read_bytes()).hexdigest() for f in files}
    S.load_run_metrics(CFG); D.load_baseline(CFG); G.load_all_gold(CFG)
    assert before == {f: hashlib.sha256(f.read_bytes()).hexdigest() for f in files}


# ---------- contract / error handling ----------

def test_missing_empty_and_schema_change(tmp_path):
    cfg = _cfg(tmp_path)
    assert S.load_run_metrics(cfg).status == Status.NOT_CONNECTED
    (tmp_path / "reports").mkdir()
    (tmp_path / "reports" / "streaming_metrics.csv").write_text("")
    assert S.load_run_metrics(cfg).status == Status.EMPTY
    (tmp_path / "reports" / "streaming_metrics.csv").write_text("run_id,status\nr1,stopped\n")
    res = S.load_run_metrics(cfg)
    assert res.status == Status.SCHEMA_ERROR and "replay_version" in res.message


def test_optional_metric_columns_reported_not_filled(tmp_path):
    cfg = _cfg(tmp_path)
    (tmp_path / "reports").mkdir()
    (tmp_path / "reports" / "streaming_metrics.csv").write_text(
        "run_id,replay_version,status,reconciliation\nr1,v1,stopped,pass\n")
    res = S.load_run_metrics(cfg)
    assert res.ok and res.warnings and "throughput_overall_rps" not in res.data
    assert res.data.reconciliation.iloc[0] == "PASS"


def test_unknown_check_result_flagged(tmp_path):
    cfg = _cfg(tmp_path)
    (tmp_path / "reports" / "w").mkdir(parents=True)
    (tmp_path / "reports" / "w" / "reconciliation_r1.csv").write_text(
        "kiểm tra,kết quả,chi tiết\na,ĐẠT,\nb,KHÔNG ĐẠT,x\nc,???,\n")
    res = S.load_reconciliation(cfg, "r1")
    assert res.ok and res.data.result.tolist() == ["PASS", "FAIL", "UNKNOWN"] and res.warnings


def test_silver_lineage_keeps_group_and_is_optional(tmp_path):
    cfg = _cfg(tmp_path)
    assert S.load_silver_lineage(cfg, "r1").status == Status.NOT_CONNECTED      # run replay từ Raw: không có báo cáo
    (tmp_path / "reports" / "week4").mkdir(parents=True)
    (tmp_path / "reports" / "week4" / "silver_lineage_r1.csv").write_text(
        "nhóm,kiểm tra,kết quả,chi tiết\nA,khoá duy nhất,ĐẠT,0 khoá trùng\nB,nối đúng 1 dòng,KHÔNG ĐẠT,3 ID\n")
    res = S.load_silver_lineage(cfg, "r1")
    assert res.ok and res.data.group.tolist() == ["A", "B"] and res.data.result.tolist() == ["PASS", "FAIL"]


def test_run_id_path_traversal_rejected(tmp_path):
    cfg = _cfg(tmp_path)
    assert S.load_reconciliation(cfg, "../secret").status == Status.NOT_CONNECTED
    assert S.load_batch_metrics(cfg, "../x").status == Status.ERROR


def test_baseline_errors(tmp_path):
    p = tmp_path / "b.json"
    cfg = _cfg(tmp_path, CTA_DETECTION_BASELINE=str(p))
    assert D.load_baseline(cfg).status == Status.NOT_CONNECTED
    p.write_text("{not json")
    assert D.load_baseline(cfg).status == Status.ERROR
    p.write_text(json.dumps({"version": "x"}))
    assert D.load_baseline(cfg).status == Status.SCHEMA_ERROR


def test_gold_schema_contract(tmp_path):
    cfg = _cfg(tmp_path)
    d = tmp_path / "data" / "gold" / "label_summary"
    d.mkdir(parents=True)
    assert G.load_gold_table(cfg, "label_summary").status == Status.NOT_CONNECTED  # thư mục rỗng
    pd.DataFrame({"label": [0], "n": [1]}).to_parquet(d / "part-0.parquet")
    res = G.load_gold_table(cfg, "label_summary")
    assert res.status == Status.SCHEMA_ERROR and "flow_count" in res.message
    pd.DataFrame({"Label": [0, 1, 2], "Attack": ["Benign", "DDoS", "x"], "flow_count": [5, 3, 1]}).to_parquet(
        d / "part-0.parquet")
    res = G.load_gold_table(cfg, "label_summary")
    assert res.ok and len(res.data) == 2 and res.warnings  # Label=2 bị loại và được cảnh báo


def test_stream_event_aggregates_contract(tmp_path):
    cfg = _cfg(tmp_path)
    d = tmp_path / "data" / "streaming" / "runs" / "r1" / "aggregates" / S.EVENT_AGG_TABLE
    d.mkdir(parents=True)
    pd.DataFrame({"window_start_utc": pd.to_datetime(["2019-04-23 00:00"], utc=True), "Label": [1],
                  "Attack": ["scanning"], "flows": [7]}).to_parquet(d / "p.parquet")
    assert S.list_local_runs(cfg) == ["r1"]
    res = S.load_stream_event_aggregates(cfg, "r1")
    assert res.ok and res.data["table"].flows.sum() == 7 and res.data["manifest"] is None
