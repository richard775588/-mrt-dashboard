"""Run the whole Streamlit page headlessly (no browser, no network)."""
import os
from datetime import datetime

import pytest

from etl import pipeline, scheduler

pytest.importorskip("streamlit.testing.v1")
import streamlit as st  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app.py")


@pytest.fixture(autouse=True)
def app_env(monkeypatch):
    # No real 5-minute background thread while testing the page.
    monkeypatch.setattr(scheduler, "start_scheduler", lambda *a, **k: None)
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def run_app():
    at = AppTest.from_file(APP, default_timeout=120).run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def test_page_renders_when_every_api_is_down():
    at = run_app()
    assert not at.error
    assert len(at.tabs) == 6
    # demo data is labelled as such
    assert any("示範資料" in c.value for c in at.sidebar.caption)


def test_page_renders_with_live_fixture_data(fake_api):
    at = run_app()
    assert not at.error
    assert pipeline.get_status()["youbike"]["mode"] == "live"
    assert not any("示範資料" in c.value for c in at.sidebar.caption)
    # second run (a Streamlit rerun) must not run the pipeline again
    n_calls = len(fake_api)
    at.run()
    assert not at.exception
    assert len(fake_api) == n_calls


def test_refresh_button_survives_an_outage(fake_api, monkeypatch):
    at = run_app()

    def down(url, params=None):
        raise ConnectionError("upstream is down")
    monkeypatch.setattr(pipeline, "_get_json", down)

    at.sidebar.button[0].click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert pipeline.get_status()["youbike"]["mode"] == "stale"
    assert any("顯示上次資料" in c.value for c in at.sidebar.caption)


def test_page_renders_in_february_with_only_current_year_selected(monkeypatch):
    """Only January exists for the selected year: no February bar to annotate,
    and "vs last month" has nothing to compare with inside the filter."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2027, 2, 10, 9, 0))
    at = run_app()
    at.sidebar.slider[0].set_value((2027, 2027)).run()
    assert not at.exception, [e.value for e in at.exception]


def test_page_renders_when_database_is_unusable(monkeypatch, tmp_path):
    bad = tmp_path / "not-a-db.db"
    bad.write_bytes(b"this is not a sqlite file" * 100)
    monkeypatch.setattr(pipeline, "DB_PATH", str(bad))
    at = AppTest.from_file(APP, default_timeout=120).run()
    assert not at.exception
    assert len(at.error) == 1                    # a readable message, not a traceback


# ── Trip-advice tab (needs a browser location; faked here) ───────────────────

def _fake_location(monkeypatch, lat=25.0408, lng=121.5648):
    import streamlit_js_eval
    monkeypatch.setattr(streamlit_js_eval, "get_geolocation",
                        lambda *a, **k: {"coords": {"latitude": lat, "longitude": lng}})


def _serve_trip_apis(monkeypatch, calls):
    """Answer the on-demand lookups from fixtures instead of the network."""
    import json
    import requests
    from conftest import load_fixture

    def fake_request(self, method, url, *args, **kwargs):
        calls.append(url)
        if "nominatim" in url:
            body = [{"lat": "25.0339", "lon": "121.5645", "display_name": "台北101<b>, 信義區, 臺北市"}]
        elif "open-meteo" in url:
            body = {"current": {"temperature_2m": 21.4, "precipitation": 0.0, "weathercode": 1}}
        elif "/Bus/Stop/" in url:
            body = load_fixture("tdx_bus_stops.json")
        elif "/Bus/EstimatedTimeOfArrival/" in url:
            body = load_fixture("tdx_bus_eta.json")
        else:
            raise AssertionError(f"unexpected request: {url}")
        resp = requests.Response()
        resp.status_code = 200
        resp._content = json.dumps(body).encode("utf-8")
        return resp

    monkeypatch.setattr(requests.sessions.Session, "request", fake_request)


def _markdown(at):
    return "\n".join(m.value for m in at.markdown)


def test_trip_advice_when_every_api_is_down(monkeypatch):
    _fake_location(monkeypatch)
    at = run_app()
    [b for b in at.button if "取得我的位置" in b.label][0].click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert "最近捷運站" in _markdown(at)              # advice card still rendered
    at.text_input(key="dest_input").set_value("台北101").run()
    assert not at.exception, [e.value for e in at.exception]
    assert any("暫時無法連線" in w.value for w in at.warning)


def test_trip_advice_with_bus_route(monkeypatch, fake_api):
    calls = []
    _fake_location(monkeypatch)
    _serve_trip_apis(monkeypatch, calls)
    at = run_app()
    [b for b in at.button if "取得我的位置" in b.label][0].click().run()
    at.text_input(key="dest_input").set_value("台北101").run()
    assert not at.exception, [e.value for e in at.exception]
    md = _markdown(at)
    assert "台北101&lt;b&gt;" in md and "台北101<b>" not in md   # API text is escaped

    at.button(key="mode_🚌 公車").click().run()
    assert not at.exception, [e.value for e in at.exception]
    md = _markdown(at)
    assert "→ 捷運市政府站" in md                    # nearest stop in the fixture
    assert "可搭：212、藍5｜最近班次 2 分鐘後到站" in md

    # further reruns are served from cache: no repeated geocoding / bus calls
    n = len(calls)
    at.button(key="mode_🚇 捷運").click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert len([u for u in calls[n:] if "nominatim" in u or "open-meteo" in u]) == 0
