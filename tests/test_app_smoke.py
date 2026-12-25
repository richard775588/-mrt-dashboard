"""Run the whole Streamlit page headlessly (no browser, no network)."""
import json
import os
import re
from datetime import datetime, timedelta

import pytest
import requests

from conftest import FIXTURE_FILES, json_response, load_fixture, ridership_fixture, serve_ridership
from etl import pipeline, scheduler
from test_database import make_main_branch_db
from test_ridership import DAMAGED, make_ods, realistic

pytest.importorskip("streamlit.testing.v1")
import streamlit as st  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app.py")
DEMO = "示範資料"


@pytest.fixture(autouse=True)
def app_env(monkeypatch):
    # No real 5-minute background thread while testing the page.
    monkeypatch.setattr(scheduler, "start_scheduler", lambda *a, **k: None)
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def ok(at):
    assert not at.exception, [e.value for e in at.exception]
    return at


def run_app():
    return ok(AppTest.from_file(APP, default_timeout=120).run())


def markdown(at):
    return "\n".join(m.value for m in at.markdown)


def cards(at):
    """KPI cards as {label start: (value, whole card html)}."""
    found = re.findall(r"<div class='metric-card'>(.*?)\n</div>", markdown(at), flags=re.S)
    out = {}
    for html in found:
        value = re.search(r"metric-value'>([^<]*)<", html).group(1)
        label = re.search(r"metric-label'>([^<]*)", html).group(1).strip()
        out[label] = (value, html)
    return out


def card(at, label_part):
    matches = [v for k, v in cards(at).items() if label_part in k]
    assert len(matches) == 1, (label_part, list(cards(at)))
    return matches[0]


def chart_titles(at):
    titles = []
    for chart in at.get("plotly_chart"):
        title = json.loads(chart.proto.spec).get("layout", {}).get("title", {})
        if isinstance(title, dict) and title.get("text"):
            titles.append(title["text"])
    return titles


def everything(at):
    """All text a visitor can read: markdown, captions, alerts, chart specs."""
    parts = [markdown(at)]
    parts += [c.value for c in at.caption] + [c.value for c in at.sidebar.caption]
    parts += [w.value for w in at.warning] + [i.value for i in at.info] + [e.value for e in at.error]
    parts += [chart.proto.spec for chart in at.get("plotly_chart")]
    return "\n".join(parts)


def serve_fixtures(monkeypatch, overrides=None):
    def fake(url, params=None):
        if overrides and url in overrides:
            return overrides[url]
        return load_fixture(FIXTURE_FILES[url])
    monkeypatch.setattr(pipeline, "_get_json", fake)
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "test-key-not-real")


# ── Generated numbers are never shown or credited as real data ───────────────

def test_all_apis_down_every_number_is_labelled_as_demo_data():
    at = run_app()
    assert not at.error
    assert len(at.tabs) == 6
    # every KPI card carries the label next to its number
    all_cards = cards(at)
    assert len(all_cards) == 5
    for label, (value, html) in all_cards.items():
        assert DEMO in html, label
    # every chart with a title says so in the title
    titles = chart_titles(at)
    assert len(titles) >= 12
    for title in titles:
        assert "示範" in title, title
    # every section header that sits above data carries the badge
    headers = re.findall(r"<div class='section-header'>(.*?)</div>", markdown(at))
    data_headers = [h for h in headers if "出行建議" not in h and "通勤時間" not in h]
    assert len(data_headers) >= 14
    for h in data_headers:
        assert DEMO in h, h
    # header line, sidebar and footer
    md = markdown(at)
    assert "YouBike 示範資料 · 天氣 示範資料 · AQI 示範資料 · 捷運進站人次 示範資料" in md
    caption = " ".join(c.value for c in at.sidebar.caption)
    for name in ("捷運進站人次", "YouBike", "天氣", "AQI"):
        assert f"{name}：{DEMO}" in caption
    assert "非即時" not in everything(at)        # nothing is passed off as old real data


def test_mrt_ridership_is_never_credited_as_open_data(fake_api):
    """Review H1: also when every other source is live."""
    at = run_app()
    text = everything(at)
    assert "台北捷運開放資料" not in text
    assert "臺北大眾捷運" not in text and "各站進出量統計" not in text   # the real source is not credited
    assert "捷運進站人次：**示範用模擬資料**" in text                     # sidebar source list
    assert "捷運進站人次為示範用模擬資料（非真實統計）" in text            # footer
    assert any("示範用模擬資料" in w.value for w in at.warning)       # MRT tab notice
    value, html = card(at, "捷運總進站人次")
    assert DEMO in html
    mrt_titles = [t for t in chart_titles(at) if "進站人次" in t or "年增率" in t or "捷運" in t]
    assert len(mrt_titles) >= 9
    for title in mrt_titles:
        assert "示範" in title, title
    assert f"捷運進站人次：{DEMO}" in " ".join(c.value for c in at.sidebar.caption)
    assert "捷運進站人次 示範資料" in markdown(at)


def test_live_sources_are_not_labelled_and_show_their_data_time(fake_api):
    at = run_app()
    assert not at.error
    for label in ("YouBike 可借車輛", "台北當前氣溫", "平均 AQI", "YouBike 活躍站點"):
        value, html = card(at, label)
        assert DEMO not in html and "非即時" not in html, label
    assert card(at, "YouBike 可借車輛")[0] == "57"
    assert card(at, "YouBike 活躍站點")[0] == "7"
    caption = " ".join(c.value for c in at.sidebar.caption)
    assert "YouBike" not in caption and "AQI" not in caption
    stamp = datetime.fromisoformat(pipeline.get_status()["youbike"]["last_success"])
    assert f"YouBike {stamp:%m/%d %H:%M}" in markdown(at)             # data time in the header
    for title in chart_titles(at):
        if "YouBike" in title and "捷運" not in title or "AQI" in title or "氣溫與降雨" in title:
            assert "示範" not in title, title
    # second run (a Streamlit rerun) must not run the pipeline again
    n_calls = len(fake_api)
    ok(at.run())
    assert len(fake_api) == n_calls


def test_label_stays_with_the_numbers_while_the_cache_is_older_than_the_database(monkeypatch):
    """Review M1: demo data is on screen (cached); the scheduler then stores
    live data.  The label must not disappear before the numbers do."""
    at = run_app()                               # network blocked: demo data, cached
    demo_value, html = card(at, "YouBike 可借車輛")
    assert DEMO in html
    serve_fixtures(monkeypatch)
    pipeline.refresh_live()                      # what the scheduler does
    assert pipeline.get_status()["youbike"]["mode"] == "live"
    ok(at.run())                                 # any click: cached rows are still shown
    value, html = card(at, "YouBike 可借車輛")
    assert value == demo_value and DEMO in html
    assert DEMO in card(at, "平均 AQI")[1] and DEMO in card(at, "台北當前氣溫")[1]
    assert f"YouBike：{DEMO}" in " ".join(c.value for c in at.sidebar.caption)
    st.cache_data.clear()                        # cache expiry
    ok(at.run())
    value, html = card(at, "YouBike 可借車輛")
    assert value == "57" and DEMO not in html


def test_upgraded_main_database_shows_no_old_generated_rows_as_real():
    """Review H2 at page level (no AQI key, APIs unreachable)."""
    make_main_branch_db()
    at = run_app()
    text = everything(at)
    assert "OLD-GENERATED" not in text
    assert "非即時" not in text and "顯示上次資料" not in text
    for label in ("YouBike 可借車輛", "台北當前氣溫", "平均 AQI"):
        assert DEMO in card(at, label)[1], label
    assert card(at, "平均 AQI")[0] != "77" and card(at, "台北當前氣溫")[0] != "32°C"


def test_page_never_invents_values_when_a_table_is_empty(fake_api):
    run_app()
    with pipeline.db() as conn:
        conn.execute("DELETE FROM weather_hourly")
        conn.execute("DELETE FROM aqi_snapshot")
    st.cache_data.clear()
    # keep ensure_data from refilling: make it think everything is current
    at = AppTest.from_file(APP, default_timeout=120)
    import etl.pipeline as p
    original = p.ensure_data
    p.ensure_data = lambda: False
    try:
        ok(at.run())
    finally:
        p.ensure_data = original
    assert card(at, "台北當前氣溫")[0] == "—"     # used to show an invented 25°C
    assert card(at, "平均 AQI")[0] == "—"         # used to show an invented 55


# ── Old data is not shown as current ─────────────────────────────────────────

def test_data_from_yesterday_is_refreshed_or_marked_with_its_time(fake_api, api_down, monkeypatch):
    """Review M2: the app was off for 26 hours."""
    real_now = pipeline.now_taipei()
    then = real_now - timedelta(hours=26)
    monkeypatch.setattr(pipeline, "now_taipei", lambda: then)
    pipeline.run_all()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now)

    # a) APIs reachable: the first page load refreshes, nothing is stale
    n_calls = len(fake_api)
    at = run_app()
    assert len(fake_api) > n_calls
    assert "非即時" not in card(at, "YouBike 可借車輛")[1]

    # b) APIs down from the start: yesterday's numbers carry yesterday's time
    st.cache_data.clear()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: then)
    pipeline.run_all()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now)
    api_down()
    at = run_app()
    # YouBike is dated by the feed's own update time (one minute before the fetch)
    for label, when in (("YouBike 可借車輛", then - timedelta(minutes=1)),
                        ("台北當前氣溫", then), ("平均 AQI", then)):
        stamp = f"{when:%m/%d %H:%M}"
        html = card(at, label)[1]
        assert f"非即時，{stamp} 的資料" in html and DEMO not in html, label
    yb_stamp = f"{then - timedelta(minutes=1):%m/%d %H:%M}"
    assert f"YouBike {yb_stamp}" in markdown(at)                      # header shows the data time
    assert f"顯示上次資料（{yb_stamp}）" in " ".join(c.value for c in at.sidebar.caption)
    assert any(f"{stamp} 的資料" in t for t in chart_titles(at) if "AQI" in t)


def test_refresh_button_survives_an_outage(fake_api, api_down):
    at = run_app()
    api_down()
    pipeline._last_run["finished"] = None        # more than a minute ago
    ok(at.sidebar.button[0].click().run())
    assert pipeline.get_status()["youbike"]["mode"] == "stale"
    assert "非即時" in card(at, "YouBike 可借車輛")[1]


def test_refresh_button_is_rate_limited(fake_api):
    at = run_app()
    n_calls = len(fake_api)
    ok(at.sidebar.button[0].click().run())       # under a minute after the first run
    assert len(fake_api) == n_calls
    assert any("1 分鐘" in i.value for i in at.sidebar.info)


# ── KPI correctness ──────────────────────────────────────────────────────────

def test_current_temperature_is_the_current_hour_not_tonights_forecast(fake_api, monkeypatch):
    """Fixture: 18.7 °C at 01:00, 13.0 °C forecast for 23:00."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2026, 12, 25, 1, 37))
    at = run_app()
    assert card(at, "台北當前氣溫")[0] == "19°C"


def test_kpi_names_the_month_it_shows(fake_api, monkeypatch):
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2026, 12, 25, 9, 0))
    at = run_app()
    value, html = card(at, "2026年11月捷運總進站人次")
    assert value.endswith("M") and "本月" not in html


def test_january_with_only_the_current_year_selected_shows_no_data(monkeypatch):
    """Review L5: used to show 0.0M riders."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2027, 1, 10, 9, 0))
    at = run_app()
    ok(at.sidebar.slider[0].set_value((2027, 2027)).run())
    value, html = card(at, "捷運總進站人次")
    assert value == "—" and "所選範圍無資料" in html


def test_page_renders_in_february_with_only_current_year_selected(monkeypatch):
    """Only January exists for the selected year: no February bar to annotate,
    and "vs last month" has nothing to compare with inside the filter."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2027, 2, 10, 9, 0))
    at = run_app()
    ok(at.sidebar.slider[0].set_value((2027, 2027)).run())
    assert card(at, "2027年1月捷運總進站人次")[0].endswith("M")


def test_page_renders_when_database_is_unusable(monkeypatch, tmp_path):
    bad = tmp_path / "not-a-db.db"
    bad.write_bytes(b"this is not a sqlite file" * 100)
    monkeypatch.setattr(pipeline, "DB_PATH", str(bad))
    at = AppTest.from_file(APP, default_timeout=120).run()
    assert not at.exception
    assert len(at.error) == 1                    # a readable message, not a traceback


# ── Trip-advice tab (needs a browser location; faked here) ───────────────────

HOSTILE_STATION = "X&Y[l](//e.example)*b*"      # markdown link + emphasis, fits the 16-char card
HOSTILE_STOP = "站&牌[l](//e.example)"
HOSTILE_PLACE = "台北101[l](//e.example)<b>"


def fake_location(monkeypatch, lat=25.0408, lng=121.5648):
    import streamlit_js_eval
    monkeypatch.setattr(streamlit_js_eval, "get_geolocation",
                        lambda *a, **k: {"coords": {"latitude": lat, "longitude": lng}})


def serve_trip_apis(monkeypatch, calls, geocoder=None, stop_name=None, params_log=None):
    """Answer the on-demand lookups from fixtures instead of the network."""
    def fake_request(self, method, url, *args, **kwargs):
        calls.append(url)
        if params_log is not None:
            params_log.append((url, kwargs.get("params")))
        if "nominatim" in url:
            body = geocoder if geocoder is not None else [
                {"lat": "25.0339", "lon": "121.5645", "display_name": HOSTILE_PLACE + ", 信義區, 臺北市"}]
        elif "open-meteo" in url:
            body = {"current": {"temperature_2m": 21.4, "precipitation": 0.0, "weathercode": 1}}
        elif "/Bus/Stop/" in url:
            body = load_fixture("tdx_bus_stops.json")
            if stop_name:
                for stop in body:
                    stop["StopName"]["Zh_tw"] = stop_name
        elif "/Bus/EstimatedTimeOfArrival/" in url:
            body = load_fixture("tdx_bus_eta.json")
        else:
            raise AssertionError(f"unexpected request: {url}")
        return json_response(body)

    monkeypatch.setattr(requests.sessions.Session, "request", fake_request)


def locate(at):
    return ok([b for b in at.button if "取得我的位置" in b.label][0].click().run())


def hostile_youbike():
    """Fixture feed whose station next to the fake location has a hostile name."""
    stations = [s for s in load_fixture("youbike_immediate.json") if isinstance(s, dict)]
    stations[0] = dict(stations[0], sna="YouBike2.0_" + HOSTILE_STATION, sarea="信義區[d](//e.example)",
                       latitude=25.0409, longitude=121.5649)
    return stations


def test_trip_advice_when_every_api_is_down(monkeypatch):
    fake_location(monkeypatch)
    at = locate(run_app())
    md = markdown(at)
    assert "最近捷運站" in md                     # advice card still rendered
    # the advice is computed from demo values: it says so, next to each value
    card_html = re.search(r"border-radius:14px;padding:24px;'>(.*?)</div>\s*</div>\s*</div>", md, flags=re.S).group(1)
    assert "此建議依據" in card_html
    assert card_html.count(DEMO) >= 4            # basis line + weather + AQI + YouBike
    assert any(DEMO in h for h in re.findall(r"section-header'>(附近 YouBike 站點.*?)</div>", md))
    ok(at.text_input(key="dest_input").set_value("台北101").run())
    assert any("暫時無法連線" in w.value for w in at.warning)
    # visitors are told where their location goes
    assert any("Open-Meteo" in c.value and "Nominatim" in c.value and "TDX" in c.value for c in at.caption)


def test_third_party_names_cannot_inject_html_or_markdown(monkeypatch):
    """Review M3/M7: station name (list and card), district, place name and
    bus stop name all reach HTML that Streamlit also parses as Markdown."""
    calls = []
    fake_location(monkeypatch)
    serve_fixtures(monkeypatch, {pipeline.YOUBIKE_URL: hostile_youbike()})
    serve_trip_apis(monkeypatch, calls, stop_name=HOSTILE_STOP)
    at = locate(run_app())
    ok(at.text_input(key="dest_input").set_value("台北101").run())
    ok(at.button(key="mode_🚌 公車").click().run())
    md = markdown(at)

    # the names are on the page, with every active character as an entity
    card_html = re.search(r"border-radius:14px;padding:24px;'>(.*?)</div>\s*</div>\s*</div>", md, flags=re.S).group(1)
    assert "X&#38;Y&#91;l&#93;&#40;//e.exa" in card_html                       # card (16 chars)
    assert "X&#38;Y&#91;l&#93;&#40;//e.example&#41;&#42;b&#42;" in md           # station list
    assert "信義區&#91;d&#93;&#40;//e.example&#41;" in md                        # district
    assert "站&#38;牌&#91;l&#93;&#40;//e.example&#41;" in md                     # bus stop in the steps
    assert "台北101&#91;l&#93;&#40;//e.example&#41;b" in md                      # place name
    # and nowhere in raw form
    for raw in ("[l](", "[d](", "X&Y", "站&牌", "*b*", "<b>"):
        assert raw not in md, raw


def test_names_already_in_the_database_are_cleaned_on_load(fake_api, monkeypatch):
    """Rows stored before names were cleaned, or written by another program."""
    fake_location(monkeypatch)
    run_app()
    with pipeline.db() as conn:
        conn.execute("UPDATE youbike_snapshot SET station_name = ?, district = ?, lat = 25.0409, lng = 121.5649 "
                     "WHERE id = (SELECT MIN(id) FROM youbike_snapshot)",
                     ("A\n\n[mdlink](https://evil.example/md) ![t](http://evil.example/x.png)\n\n<img src=x>",
                      "<a href='https://evil.example/'>S</a>"))
        conn.execute("UPDATE aqi_snapshot SET station = ?", ("<a href='https://evil.example/'>S</a>",))
    st.cache_data.clear()
    at = locate(run_app())
    text = everything(at)
    assert "<a href" not in text and "\\u003ca href" not in text       # HTML and Plotly labels
    assert "<img src=x" not in text
    md = markdown(at)                            # (Plotly hover text is not Markdown)
    assert "[mdlink](" not in md and "![t](" not in md
    assert "A &#91;mdlink&#93;&#40;https&#58;//evil.example/md&#41;" in md
    assert "\n\n[" not in md and "A\n" not in md


def test_trip_advice_with_bus_route_and_caching(monkeypatch, fake_api):
    calls = []
    fake_location(monkeypatch)
    serve_trip_apis(monkeypatch, calls)
    at = locate(run_app())
    ok(at.text_input(key="dest_input").set_value("台北101").run())
    ok(at.button(key="mode_🚌 公車").click().run())
    md = markdown(at)
    assert "→ 捷運市政府站" in md                    # nearest stop in the fixture
    assert "可搭：212、藍5｜最近班次 2 分鐘後到站" in md

    def n(part):
        return len([u for u in calls if part in u])

    assert (n("/Bus/Stop/"), n("/Bus/EstimatedTimeOfArrival/"), n("nominatim"), n("open-meteo")) == (1, 1, 1, 1)
    # reruns while the bus steps are on screen are served from the caches
    ok(at.run())
    ok(at.run())
    assert "→ 捷運市政府站" in markdown(at)
    assert (n("/Bus/Stop/"), n("/Bus/EstimatedTimeOfArrival/"), n("nominatim"), n("open-meteo")) == (1, 1, 1, 1)
    ok(at.button(key="mode_🚇 捷運").click().run())
    assert n("nominatim") == 1 and n("open-meteo") == 1


def test_aqi_on_the_card_is_the_nearest_station_that_has_a_reading(monkeypatch, fake_api):
    """Review M4: a visitor at Taipei 101 used to get the 士林 reading (31)."""
    payload = [dict(r, aqi="88", status="普通") if r["sitename"] == "松山" else r
               for r in load_fixture("moenv_aqi.json")]
    serve_fixtures(monkeypatch, {pipeline.AQI_URL: payload})
    fake_location(monkeypatch, 25.0339, 121.5645)
    at = locate(run_app())
    assert "88 普通（松山 測站）" in markdown(at)


@pytest.mark.parametrize("answer", [
    [{}], ["x"], [{"lat": "n/a", "lon": "1"}], {"error": "Unable to geocode"},
])
def test_malformed_geocoder_answer_is_an_outage_not_a_crash(monkeypatch, fake_api, answer):
    """Review M6."""
    calls = []
    fake_location(monkeypatch)
    serve_trip_apis(monkeypatch, calls, geocoder=answer)
    at = locate(run_app())
    ok(at.text_input(key="dest_input").set_value("台北101").run())
    assert any("暫時無法連線" in w.value for w in at.warning)
    assert len(at.tabs) == 6 and len(chart_titles(at)) >= 12           # the rest still renders
    # a bad answer is not cached: the next rerun asks again
    n = len([u for u in calls if "nominatim" in u])
    ok(at.run())
    assert len([u for u in calls if "nominatim" in u]) == n + 1


def test_geocoder_result_without_a_name_and_no_result(monkeypatch, fake_api):
    calls = []
    fake_location(monkeypatch)
    serve_trip_apis(monkeypatch, calls, geocoder=[{"lat": "25.0339", "lon": "121.5645", "display_name": None}])
    at = locate(run_app())
    ok(at.text_input(key="dest_input").set_value("台北101").run())
    assert "📍 台北101 · 直線距離" in markdown(at)                     # falls back to what was typed
    st.cache_data.clear()
    serve_trip_apis(monkeypatch, calls, geocoder=[])
    ok(at.text_input(key="dest_input").set_value("不存在的地方").run())
    assert any("找不到目的地" in w.value for w in at.warning)


# ── Real ridership (official monthly file) ───────────────────────────────────

MRT_NOW = datetime(2026, 12, 25, 9, 0)


def chart_by_title(at, part):
    found = []
    for chart in at.get("plotly_chart"):
        spec = json.loads(chart.proto.spec)
        title = spec.get("layout", {}).get("title", {})
        if isinstance(title, dict) and part in (title.get("text") or ""):
            found.append(spec)
    assert len(found) == 1, (part, chart_titles(at))
    return found[0]


def numbers(values):
    """Plotly sends NumPy arrays as base64; plain lists stay lists.
    A 2-D array (heat map) comes back flattened."""
    if isinstance(values, dict) and "bdata" in values:
        import base64
        import numpy as np
        return np.frombuffer(base64.b64decode(values["bdata"]), dtype=values["dtype"]).tolist()
    values = list(values)
    if values and isinstance(values[0], (list, tuple)):
        return [v for row in values for v in row]
    return values


def test_real_ridership_is_shown_with_its_month_and_source(fake_api, metro_files, monkeypatch):
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    at = run_app()
    text = everything(at)
    # the KPI is the official total with every station counted once
    # (67,946,914 entries; summing the per-line rows would give 88,032,755)
    value, html = card(at, "2026年11月捷運總進站人次")
    assert value == "67.9M"
    assert DEMO not in html and "非最新" not in html
    assert "— vs 上月" in html                                         # October is not loaded: no made-up change
    # month covered, source and gaps are stated
    md = markdown(at)
    assert "捷運進站人次 2026年11月" in md                              # header: data month, not a clock time
    assert "捷運進站人次：臺北大眾捷運股份有限公司「各站進出量統計」（每月公布，資料至 2026年11月）" in md   # sidebar
    assert "資料來源：捷運進站人次：臺北大眾捷運股份有限公司「各站進出量統計」" in md                       # footer
    captions = " ".join(c.value for c in at.caption)
    assert "已載入 1 個月：2026年11月 ～ 2026年11月" in captions
    assert "82 個月尚未載入" in captions and "不以估計值填補" in captions
    assert "沒有分路線，也沒有分時資料" in captions and "轉乘站會計入每一條經過的路線" in captions
    assert "環狀線" in captions and "可能不完整" in captions
    # nothing calls the real numbers demo data, and no demo month fills the gaps
    assert "示範用模擬資料" not in text
    assert not at.warning
    assert "捷運進站人次：示範資料" not in " ".join(c.value for c in at.sidebar.caption)
    mrt_titles = [t for t in chart_titles(at) if "進站人次" in t and "氣溫" not in t]
    assert len(mrt_titles) >= 7
    for title in mrt_titles:
        assert "示範" not in title, title
    # the one chart that has no real basis still says so
    assert any("氣溫 vs 進站人次（示範：以公式產生的模擬資料，非實測）" == t for t in chart_titles(at))
    # a year-over-year rate needs two years: none is invented from one month
    assert any("才能計算年增率" in i.value for i in at.info)
    assert not any("年增率" in t for t in chart_titles(at))
    # top stations: the official November figure for Taipei Main Station
    top = chart_by_title(at, "2026年11月進站人次前20站")["data"][0]
    assert dict(zip(top["y"], numbers(top["x"])))["台北車站"] == pytest.approx(4750.196)
    # an incomplete year is marked as such
    years = chart_by_title(at, "年度總進站人次")["data"][0]
    assert years["x"] == ["2026（1個月）"]
    # per-line chart: lines are not shares of a whole
    lines = chart_by_title(at, "轉乘站重複計入，不可相加")["data"][0]
    assert lines["type"] == "bar" and len(lines["y"]) == 6


def test_ridership_that_is_behind_schedule_says_so(fake_api, metro_files, monkeypatch):
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    pipeline.run_all()
    # 20 January: the December file should be out, but the source has none
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2027, 1, 20, 9, 0))
    at = run_app()
    value, html = card(at, "2026年11月捷運總進站人次")
    assert value == "67.9M" and "非最新，資料至 2026年11月" in html and DEMO not in html
    assert "捷運進站人次：非最新，資料至 2026年11月" in " ".join(c.value for c in at.sidebar.caption)
    assert any("非最新，資料至 2026年11月" in t for t in chart_titles(at) if "前20站" in t)


def test_ridership_rows_without_the_real_mark_are_shown_as_demo(fake_api, metro_files, monkeypatch):
    """Review N1 on the page: old code wrote into the table after the upgrade."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    pipeline.run_all()
    with pipeline.db() as conn:
        conn.execute("INSERT INTO mrt_monthly (year,month,station,line,passengers,fetched_at) "
                     "VALUES (2026,11,'假站','板南線',5000000,'2026-12-25T09:00:00')")
    at = run_app()
    value, html = card(at, "2026年11月捷運總進站人次")
    assert DEMO in html
    assert "臺北大眾捷運" not in everything(at)


def test_live_rows_overwritten_by_old_code_are_shown_as_demo(fake_api, monkeypatch):
    """Review N1: `main` ran again after the upgrade and added generated rows
    (no origin mark) while etl_status still says "live"."""
    pipeline.run_all()
    later = pipeline._stamp(pipeline.now_taipei() + timedelta(seconds=30))
    with pipeline.db() as conn:
        conn.execute("INSERT INTO youbike_snapshot (station_id,station_name,district,lat,lng,total_bikes,"
                     "available_bikes,available_slots,fetched_at) VALUES ('X1','假站','大安區',25.03,121.54,10,5,5,?)",
                     (later,))
        conn.execute("INSERT INTO aqi_snapshot (fetched_at,station,district,aqi,status,pm25,pm10) "
                     "VALUES (?,'中山','中山區',65,'普通',18.5,32.1)", (later,))
        assert pipeline._status_row(conn, "youbike")["mode"] == "live"
    at = run_app()
    value, html = card(at, "YouBike 可借車輛")
    assert value == "5" and DEMO in html
    assert DEMO in card(at, "平均 AQI")[1]
    assert DEMO not in card(at, "台北當前氣溫")[1]                       # untouched source stays real
    assert "YouBike 示範資料" in markdown(at) and "AQI 示範資料" in markdown(at)


# ── Second review: remaining labels (N2, N7, N8) ─────────────────────────────

def test_aqi_station_count_on_the_fifth_card_has_its_own_label(monkeypatch):
    """Review N8: YouBike live, AQI demo.  The card's YouBike label must not
    be what satisfies the check for the AQI number."""
    serve_fixtures(monkeypatch, {pipeline.AQI_URL: {"records": []}})
    at = run_app()
    value, html = card(at, "YouBike 活躍站點")
    label_line = re.search(r"metric-label'>(.*?)</div>", html, flags=re.S).group(1)
    aqi_line = re.search(r"metric-delta delta-up'>(.*?)</div>", html, flags=re.S).group(1)
    assert DEMO not in label_line                                      # YouBike is live
    assert "AQI 測站" in aqi_line and DEMO in aqi_line                 # the AQI count is demo data


def demo_trip(monkeypatch, params_log=None, lat=25.0408, lng=121.5648):
    """Pipeline sources down (demo data with bikes available), trip lookups served."""
    pipeline.run_all()
    with pipeline.db() as conn:
        conn.execute("UPDATE youbike_snapshot SET available_bikes = 5, available_slots = total_bikes - 5")
    fake_location(monkeypatch, lat, lng)
    serve_trip_apis(monkeypatch, [], params_log=params_log)
    at = locate(run_app())
    return ok(at.text_input(key="dest_input").set_value("台北101").run())


def test_commute_section_and_bike_count_are_labelled_in_demo_mode(monkeypatch):
    """Review N2 and N8: the YouBike travel time and the bike count in the
    steps are computed from demo data."""
    at = demo_trip(monkeypatch)
    md = markdown(at)
    header = re.search(r"section-header'>(🧭 通勤時間預測.*?)</div>", md).group(1)
    assert DEMO in header
    ok(at.button(key="mode_🚲 YouBike").click().run())
    assert re.search(r"目前最近站可借 5 輛（示範資料）", markdown(at))


def test_location_is_rounded_for_the_bus_lookup_and_map_tiles_are_disclosed(monkeypatch):
    """Review N7."""
    log = []
    at = demo_trip(monkeypatch, params_log=log, lat=25.040849, lng=121.564791)
    ok(at.button(key="mode_🚌 公車").click().run())
    filters = [p["$spatialFilter"] for url, p in log if "/Bus/Stop/" in url]
    assert filters == ["nearby(25.04100, 121.56500, 400)"]              # 3 decimals, about 100 m
    assert not any("25.0408" in str(p) or "121.5647" in str(p) for _, p in log)
    assert any("CARTO" in c.value and "IP" in c.value for c in at.caption)


def test_rows_and_their_status_are_read_in_one_transaction(fake_api, monkeypatch):
    """Review N8: without a shared read transaction the label could describe
    other rows than the ones on screen."""
    pipeline.run_all()
    real_conn = pipeline.get_conn
    logs = []

    def traced():
        conn = real_conn()
        log = []
        conn.set_trace_callback(log.append)
        logs.append(log)
        return conn

    monkeypatch.setattr(pipeline, "get_conn", traced)
    run_app()
    loads = [log for log in logs if any("FROM etl_status" in s for s in log)
             and any(t in s for s in log for t in ("mrt_monthly", "youbike_snapshot", "weather_hourly", "aqi_snapshot")
                     if s.lstrip().upper().startswith("SELECT") or "SELECT *" in s)]
    loads = [log for log in loads if any("SELECT *" in s for s in log)]
    assert len(loads) == 4                                             # one per source
    for log in loads:
        assert log[0].strip() == "BEGIN", log[:3]
        rows_at = next(i for i, s in enumerate(log) if "SELECT *" in s)
        status_at = next(i for i, s in enumerate(log) if "FROM etl_status" in s)
        assert 0 < rows_at < status_at
        assert not any(s.strip() in ("COMMIT", "ROLLBACK") for s in log[:status_at])


# ── Third review ─────────────────────────────────────────────────────────────

NOV_TOTAL = 67.946914          # million entries in the official file, every station once


def test_every_chart_total_counts_each_station_once(fake_api, metro_files, monkeypatch):
    """L4: the ranking, year totals, heat map and seasonal chart, not only the KPI.
    Counting an interchange station once per line would give 88.0 M and 9,500 K."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    at = run_app()
    top = chart_by_title(at, "前20站")["data"][0]
    ranking = dict(zip(top["y"], numbers(top["x"])))
    assert ranking["台北車站"] == pytest.approx(4750.196) and max(ranking.values()) == pytest.approx(4750.196)
    assert numbers(chart_by_title(at, "年度總進站人次")["data"][0]["y"]) == [pytest.approx(NOV_TOTAL)]
    assert numbers(chart_by_title(at, "熱力圖")["data"][0]["z"]) == [pytest.approx(NOV_TOTAL)]
    assert numbers(chart_by_title(at, "各月份平均進站人次")["data"][0]["y"]) == [pytest.approx(NOV_TOTAL)]


def test_year_labels_are_drawn_as_categories_not_numbers(fake_api, monkeypatch):
    """M1: Plotly guessed a numeric axis from labels like "2025" and silently
    dropped "2026（11個月）".  Seen in a browser: 6 of 7 bars."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    serve_ridership(monkeypatch, {(2026, 11): ridership_fixture(),
                                  (2025, 11): make_ods(2025, 11, realistic(2025, 11, scale=0.9)),
                                  (2025, 10): make_ods(2025, 10, realistic(2025, 10, scale=0.9))})
    at = run_app()
    years = chart_by_title(at, "年度總進站人次")
    assert years["data"][0]["x"] == ["2025（2個月）", "2026（1個月）"]
    assert years["layout"]["xaxis"]["type"] == "category"
    growth = chart_by_title(at, "年增率")
    assert [t["x"] for t in growth["data"]] == [["2026（1個月同期）"]]
    assert growth["layout"]["xaxis"]["type"] == "category"
    assert chart_by_title(at, "月均進站人次")["layout"]["xaxis"]["type"] == "category"
    assert chart_by_title(at, "熱力圖")["layout"]["yaxis"]["type"] == "category"
    # every other bar chart of the page uses labels that Plotly cannot mistake for numbers
    for part in ("前20站", "轉乘站重複計入", "各月份平均"):
        data = chart_by_title(at, part)["data"][0]
        labels = data["y"] if data.get("orientation") == "h" else data["x"]
        assert not any(re.fullmatch(r"[\d.]+", str(label)) for label in labels), part


def test_missing_months_are_gaps_in_the_trend_line(fake_api, monkeypatch):
    """Missed breakage 5: September and November loaded, October not."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    serve_ridership(monkeypatch, {(2026, 11): ridership_fixture(),
                                  (2026, 9): make_ods(2026, 9, realistic(2026, 9))})
    at = run_app()
    trend = chart_by_title(at, "各路線車站月進站人次（百萬")
    assert len(trend["data"]) == 6
    for trace in trend["data"]:
        assert trace["connectgaps"] is False
        values = numbers(trace["y"])
        assert len(values) == 3 and values[1] != values[1]              # October is NaN: a gap, not a bridge
    assert any("2026/10" in c.value for c in at.caption)


def test_month_without_some_stations_is_marked_wherever_its_number_appears(fake_api, monkeypatch):
    """M3: three stations have an empty day in the official file."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    stations = realistic(2026, 11, holes=("台北車站", "西門", "市政府"))
    stations["X&Y[l](//e.example)"] = 5000                               # a column that is no station of the page
    serve_ridership(monkeypatch, {(2026, 11): make_ods(2026, 11, stations)})
    at = run_app()
    value, html = card(at, "2026年11月捷運總進站人次")
    assert float(value.rstrip("M")) < 60                                 # lower than the real 67.9 M ...
    assert "1 個月份缺部分車站" in html and DEMO not in html             # ... and the card says why
    warnings = [w.value for w in at.warning]
    assert len(warnings) == 2                                            # ridership tab and trend tab
    for text in warnings:
        assert "2026年11月" in text and "偏低" in text
        assert "部分日期缺值：台北車站、市政府、西門" in text
        assert "本頁未列的車站：X&#38;Y&#91;l&#93;&#40;//e.example&#41;" in text and "[l](" not in text
    assert "捷運進站人次：1 個月份缺部分車站" in " ".join(c.value for c in at.sidebar.caption)
    for title in chart_titles(at):
        if "進站人次" in title and "氣溫" not in title:
            assert "1 個月份缺部分車站" in title, title


def test_note_about_missing_stations_follows_the_selected_years(fake_api, monkeypatch):
    """November 2025 lacks a station, November 2026 is complete."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    serve_ridership(monkeypatch, {
        (2026, 11): ridership_fixture(),
        (2025, 11): make_ods(2025, 11, realistic(2025, 11, without=("淡水",)))})
    at = run_app()
    assert all("2025年11月" in w.value and "檔案中沒有這一站：淡水" in w.value for w in at.warning) and len(at.warning) == 2
    assert "1 個月份缺部分車站" in card(at, "2026年11月捷運總進站人次")[1]   # the card's change compares with 2025
    at = ok(at.sidebar.slider[0].set_value((2026, 2026)).run())
    assert not at.warning
    assert "缺部分車站" not in card(at, "2026年11月捷運總進站人次")[1]
    assert "缺部分車站" not in " ".join(chart_titles(at))


def test_complete_months_carry_no_note(fake_api, metro_files, monkeypatch):
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    at = run_app()
    assert "缺部分車站" not in everything(at)


def test_damaged_newest_file_on_a_new_database_does_not_leave_the_page_empty(fake_api, monkeypatch):
    """M2: the page showed "—" and downloaded the same file on every rerun."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    calls = serve_ridership(monkeypatch, {(2026, 11): DAMAGED["corrupt compressed data"]()})
    at = run_app()
    value, html = card(at, "2026年11月捷運總進站人次")
    assert value.endswith("M") and DEMO in html                          # labelled demo rows, not an empty card
    assert any("示範用模擬資料" in w.value for w in at.warning)
    downloads = len(calls)
    for _ in range(3):
        ok(at.run())
    assert len(calls) == downloads and calls.count(calls[0]) == 1        # no download on page reruns


def test_circular_line_warning_is_on_both_tabs_that_compare_over_time(fake_api, metro_files, monkeypatch):
    """L1."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    at = run_app()
    notes = [c.value for c in at.caption if "環狀線：官方檔案自 2023 年 5 月起" in c.value]
    assert len(notes) == 2                                               # ridership tab and trend tab
    assert all("地震" in n and "年增率" in n for n in notes)
    at = ok(at.sidebar.multiselect[0].set_value(["板南線"]).run())
    assert not [c.value for c in at.caption if "環狀線：官方檔案" in c.value]


def test_a_selection_of_lines_is_not_called_the_total(fake_api, metro_files, monkeypatch):
    """L3."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    at = run_app()
    assert any("全系統旅運量" in c.value and "自行車" in c.value for c in at.caption)
    at = ok(at.sidebar.multiselect[0].set_value(["環狀線"]).run())
    labels = list(cards(at))
    assert "2026年11月所選路線進站人次" in labels and not any("總進站人次" in label for label in labels)
    titles = chart_titles(at)
    assert any("年度所選路線進站人次" in t for t in titles) and not any("總進站人次" in t for t in titles)

