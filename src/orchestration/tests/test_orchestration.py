"""Test tầng điều phối không cần Airflow (chạy bằng .venv của dự án)."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

SRC = Path(__file__).resolve().parents[2]
ROOT = SRC.parent
sys.path.insert(0, str(SRC))

from orchestration import checks, run_record as RR  # noqa: E402
from orchestration.stages import STAGES, skip_reason  # noqa: E402

RAW = ROOT / "data/BigFlow-NIDS-V2-Merged-Parquet"
SILVER = ROOT / "data/batch/week1/dev-v1/silver"


@pytest.mark.skipif(not RAW.is_dir(), reason="Chưa có Raw")
def test_raw_inventory_real_footers():
    r = checks.raw_inventory(RAW)
    assert r["files"] == 67 and r["rows"] == 66_935_021 and r["columns"] == 55
    assert r["rate_type_groups"] == {"int64,int64": 14, "double,double": 53}
    with pytest.raises(checks.CheckFailed, match="số dòng"):
        checks.raw_inventory(RAW, expected_rows=1)


def test_raw_inventory_missing_dir(tmp_path):
    with pytest.raises(checks.CheckFailed, match="Không có"):
        checks.raw_inventory(tmp_path)


@pytest.mark.skipif(not SILVER.is_dir(), reason="Chưa có Silver mẫu")
def test_silver_ready_marker_policy(tmp_path):
    r = checks.silver_ready(SILVER, require_success=False)
    assert r["rows"] == 20_000 and r["has_success_marker"] is False and len(r["warnings"]) == 2
    with pytest.raises(checks.CheckFailed, match="_SUCCESS"):
        checks.silver_ready(SILVER, require_success=True)
    # Bản sao có _SUCCESS và _source_row -> đạt, không cảnh báo
    d = tmp_path / "silver"
    d.mkdir()
    t = pq.read_table(sorted(SILVER.glob("*.parquet"))[0])
    t = t.append_column("_source_row", pa.array(range(t.num_rows), pa.int64()))
    pq.write_table(t, d / "p.parquet")
    (d / "_SUCCESS").write_text("")
    r = checks.silver_ready(d, require_success=True)
    assert r["warnings"] == [] and r["extra_columns"] == ["_source_row"]


@pytest.mark.skipif(not SILVER.is_dir(), reason="Chưa có Silver mẫu")
def test_silver_ready_schema_error(tmp_path):
    d = tmp_path / "silver"
    d.mkdir()
    pq.write_table(pq.read_table(sorted(SILVER.glob("*.parquet"))[0]).drop(["Label"]), d / "p.parquet")
    with pytest.raises(checks.CheckFailed, match="Label"):
        checks.silver_ready(d, require_success=False)


def test_cli_exit_codes(tmp_path, capsys):
    assert checks.main(["silver-ready", "--silver-dir", str(tmp_path / "none")]) == 2
    if SILVER.is_dir():
        assert checks.main(["silver-ready", "--silver-dir", str(SILVER)]) == 0
        assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["status"] == "ok"


def test_stages_have_owner_and_blocker_or_command():
    for key, stage in STAGES.items():
        assert stage.owner == "batch" and stage.owner in skip_reason(stage)
        if stage.status == "pending":
            assert stage.blocker and not stage.command
        else:
            assert stage.status == "command" and stage.command and "silver_build_mode=skip" in skip_reason(stage)
    assert STAGES["bronze_silver_build"].status == "command" and "src.batch.week2" in STAGES["bronze_silver_build"].command
    assert STAGES["gold_build"].status == "command" and "src.batch.gold" in STAGES["gold_build"].command


def test_run_record_status_and_no_overwrite(tmp_path):
    states = {"check_raw_inventory": "success", "bronze": "skipped", "detection": "success"}
    rec = RR.summarize("d", "manual__2026-12-01T00:00:00+00:00", "2026-12-01T00:00:00+00:00", states,
                       {"detection": RR.parse_last_json_line('{"status": "published"}')},
                       {"bronze": "chờ job", "gold_build": "chờ job"}, {"p": 1})
    assert rec["status"] == "partial" and rec["skip_reasons"] == {"bronze": "chờ job"}
    assert rec["outputs"]["detection"] == {"status": "published"}
    p1 = RR.write_record(rec, tmp_path)
    p2 = RR.write_record(rec, tmp_path)
    assert p1 != p2 and p1.name == "manual__2026-12-01T00_00_00_00_00.json" and p1.exists() and p2.exists()
    failed = RR.summarize("d", "r", "t", {**states, "detection": "upstream_failed"}, {}, {}, {})
    assert failed["status"] == "failed" and failed["failed_tasks"] == ["detection"]
    assert not list(tmp_path.glob(".run-*"))


def test_batch_manifest_summary(tmp_path):
    run = tmp_path / "run_id=af-x"
    (run / "silver").mkdir(parents=True)
    (run / "manifest.json").write_text(json.dumps({"run_id": "af-x", "bronze_rows": 20, "silver_rows": 19,
                                                   "quarantine_rows": 1, "extra": "bỏ"}), encoding="utf-8")
    got = RR.batch_manifest_summary(run / "silver")
    assert got["bronze_rows"] == 20 and got["silver_rows"] + got["quarantine_rows"] == 20 and "extra" not in got
    assert RR.batch_manifest_summary(tmp_path / "none" / "silver") is None
