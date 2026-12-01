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


def test_detection_labels_and_toggle():
    at = _view_app("detection").run()
    text = _texts(at)
    assert "Research POC – Validation-tuned – Not deployed" in text
    assert "kết quả âm" in text.lower()
    at.toggle[0].set_value(True).run()
    assert not at.exception


def test_gold_pages_show_not_connected_without_numbers():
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
    at = _view_app("attack_analytics").run()
    assert not at.exception, at.exception
    at.button_group[0].set_value(["Streaming replay run"]).run()
    assert not at.exception, at.exception
