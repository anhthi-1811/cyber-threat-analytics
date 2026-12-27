"""Chạy giao diện headless bằng streamlit.testing (AppTest): kiểm tra mỗi trang render không lỗi.

AppTest thực thi script thật nhưng không mở trình duyệt; nó KHÔNG kiểm tra bố cục/hình ảnh.
Các test 'connected' dùng Parquet tạm trong tmp_path chỉ để chạy nhánh code khi Gold/Streaming
đã có; dữ liệu này không bao giờ được Dashboard thật đọc.
"""
from __future__ import annotations

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from dashboard_test_paths import SRC
from dashboard.data.streaming import EVENT_AGG_TABLE

VIEWS = ["streaming_health", "detection", "traffic_overview", "attack_analytics"]


def _view_app(module: str) -> AppTest:
    script = (f"import sys\nsys.path.insert(0, {str(SRC)!r})\n"
              "from dashboard.config import load_config\n"
              f"from dashboard.views import {module}\n"
              f"{module}.render(load_config())\n")
    return AppTest.from_string(script, default_timeout=60)


def _texts(at: AppTest) -> str:
    parts = [m.value for m in at.markdown] + [m.value for m in at.info] + [m.value for m in at.warning] \
        + [m.value for m in at.error] + [m.value for m in at.caption]
    return "\n".join(str(p) for p in parts)


@pytest.mark.parametrize("module", VIEWS)
def test_view_renders_with_real_sources(module):
    at = _view_app(module).run()
    assert not at.exception, at.exception


def test_full_app_default_page():
    at = AppTest.from_file(str(SRC / "dashboard" / "app.py"), default_timeout=60).run()
    assert not at.exception, at.exception
    assert any("Streaming Health" in t.value for t in at.title)


def test_streaming_every_run_selectable():
    at = _view_app("streaming_health").run()
    runs = at.selectbox[0].options
    assert len(runs) >= 1
    for i, r in enumerate(runs):
        at.selectbox[0].select_index(i).run()
        assert not at.exception, (r, at.exception)
    assert not at.error, [e.value for e in at.error]  # không có cảnh báo lệch reconciliation


def test_streaming_opens_main_replay_run_by_default():
    at = _view_app("streaming_health").run()
    assert not at.exception, at.exception
    assert at.selectbox[0].value == "run-20261215-025200"
    assert not at.warning, [w.value for w in at.warning]  # run chính: không có cảnh báo


def test_detection_labels_and_toggle():
    at = _view_app("detection").run()
    text = _texts(at)
    assert "Research POC – Validation-tuned – Not deployed" in text
    assert "kết quả âm" in text.lower()
    at.toggle[0].set_value(True).run()
    assert not at.exception


def test_gold_pages_show_not_connected_without_numbers(tmp_path, monkeypatch):
    monkeypatch.setenv("CTA_GOLD_DIR", str(tmp_path / "gold"))  # không phụ thuộc máy đã có Gold hay chưa
    for module in ["traffic_overview", "attack_analytics"]:
        at = _view_app(module).run()
        assert "Chưa kết nối" in _texts(at) or "Chưa kết nối" in str(at.dataframe[0].value.to_dict() if at.dataframe else "")
        assert len(at.metric) == 0  # không có ô số liệu nào khi chưa có Gold


def test_views_with_connected_temp_sources(tmp_path, monkeypatch):
    gold = tmp_path / "gold"
    (gold / "label_summary").mkdir(parents=True)
    (gold / "flow_counts_by_hour").mkdir()
    (gold / "protocol_port_summary").mkdir()
    pd.DataFrame({"Label": [0, 1], "Attack": ["Benign", "scanning"], "flow_count": [10, 4]}).to_parquet(
        gold / "label_summary" / "p.parquet")
    pd.DataFrame({"hour_utc": pd.to_datetime(["2019-04-23 00:00", "2019-04-23 01:00"], utc=True),
                  "Label": [1, 0], "flow_count": [4, 10]}).to_parquet(gold / "flow_counts_by_hour" / "p.parquet")
    pd.DataFrame({"PROTOCOL": [6, 17], "L4_DST_PORT": [80, 53], "Label": [1, 0], "flow_count": [4, 10]}).to_parquet(
        gold / "protocol_port_summary" / "p.parquet")
    runs = tmp_path / "runs"
    agg = runs / "r1" / "aggregates" / EVENT_AGG_TABLE
    agg.mkdir(parents=True)
    pd.DataFrame({"window_start_utc": pd.to_datetime(["2019-04-23 00:00"], utc=True), "Label": [1],
                  "Attack": ["scanning"], "flows": [4]}).to_parquet(agg / "p.parquet")
    monkeypatch.setenv("CTA_GOLD_DIR", str(gold))
    monkeypatch.setenv("CTA_STREAMING_RUNS_DIR", str(runs))
    at = _view_app("traffic_overview").run()
    assert not at.exception, at.exception
    assert len(at.metric) == 4
    assert "không đại diện toàn dataset" in _texts(at)  # không có manifest thì không được coi là full
    at = _view_app("attack_analytics").run()
    assert not at.exception, at.exception
    at.button_group[0].set_value(["Streaming replay run"]).run()
    assert not at.exception, at.exception


def test_gold_run_picker_switches_every_time(tmp_path, monkeypatch):
    from test_data import _gold_run
    for run_id, created, rows in [("a", "2026-12-17", 10), ("b", "2026-12-18", 20), ("c", "2026-12-19", 30)]:
        _gold_run(tmp_path / "gold", run_id, created, rows)
    monkeypatch.setenv("CTA_GOLD_DIR", str(tmp_path / "gold"))
    at = _view_app("traffic_overview").run()
    assert at.selectbox[0].value == "c" and at.metric[0].value == "30"
    for run_id, rows in [("b", "20"), ("a", "10"), ("c", "30")]:
        at.selectbox[0].set_value(run_id).run()
        assert not at.exception and at.metric[0].value == rows


def test_detection_page_shows_v2_negative_result():
    at = _view_app("detection").run()
    assert not at.exception, at.exception
    assert "Kết quả âm: không chọn rule nào" in _texts(at) and "0/48" in _texts(at)
    assert "13,407,952 flow" in _texts(at) and "PASS" in _texts(at)     # mục chấm Test một lần (D18)
    assert not at.warning or all("Raw ≡ Silver không PASS" not in w.value for w in at.warning)


def test_periods_split_gaps_and_fill_missing_hours_with_zero():
    from dashboard.ui import charts, periods
    t = pd.to_datetime(["2015-02-18 00:00", "2018-02-20 00:00", "2018-02-20 03:00"], utc=True)
    df = pd.DataFrame({"hour_utc": t, "Label": [0, 0, 1], "flow_count": [5, 7, 9]})
    found = periods.find_periods(df.hour_utc)
    assert found == [(t[0], t[0]), (t[1], t[2])]
    part = df[df.hour_utc.between(*found[1])]
    filled = periods.fill_hours(part, "hour_utc", "flow_count", "Label")
    assert len(filled) == 4 * 2 and filled.flow_count.sum() == 16
    assert periods.fill_hours(part, "hour_utc", "flow_count").flow_count.tolist() == [7, 0, 0, 9]
    spec = charts.single_time_series(part, "hour_utc", "flow_count", title="t", y_title="y").to_dict()
    assert all(layer["encoding"]["x"]["scale"]["type"] == "utc" for layer in spec["layer"])  # không theo giờ trình duyệt
