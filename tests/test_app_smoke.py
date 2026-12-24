"""Run the whole Streamlit page headlessly (no browser, no network)."""
import json
import os
import re
from datetime import datetime, timedelta

import pytest
import requests

from conftest import FIXTURE_FILES, json_response, load_fixture
from etl import pipeline, scheduler
from test_database import make_main_branch_db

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
    assert "YouBike 示範資料 · 天氣 示範資料 · AQI 示範資料 · 捷運旅次 示範資料" in md
    caption = " ".join(c.value for c in at.sidebar.caption)
    for name in ("捷運旅次", "YouBike", "天氣", "AQI"):
        assert f"{name}：{DEMO}" in caption
    assert "非即時" not in everything(at)        # nothing is passed off as old real data


def test_mrt_ridership_is_never_credited_as_open_data(fake_api):
    """Review H1: also when every other source is live."""
    at = run_app()
    text = everything(at)
    assert "台北捷運開放資料" not in text
    assert "捷運旅次：**示範用模擬資料**" in text                     # sidebar source list
    assert "捷運旅次為示範用模擬資料（非真實統計）" in text            # footer
    assert any("示範用模擬資料" in w.value for w in at.warning)       # MRT tab notice
    value, html = card(at, "捷運總旅次")
    assert DEMO in html
    mrt_titles = [t for t in chart_titles(at) if "旅次" in t or "年增率" in t or "捷運" in t]
    assert len(mrt_titles) >= 9
    for title in mrt_titles:
        assert "示範" in title, title
    assert f"捷運旅次：{DEMO}" in " ".join(c.value for c in at.sidebar.caption)
    assert "捷運旅次 示範資料" in markdown(at)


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
    stamp = f"{then:%m/%d %H:%M}"
    for label in ("YouBike 可借車輛", "台北當前氣溫", "平均 AQI"):
        html = card(at, label)[1]
        assert f"非即時，{stamp} 的資料" in html and DEMO not in html, label
    assert f"YouBike {stamp}" in markdown(at)                         # header shows the data time
    assert f"顯示上次資料（{stamp}）" in " ".join(c.value for c in at.sidebar.caption)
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
    value, html = card(at, "2026年11月捷運總旅次")
    assert value.endswith("M") and "本月" not in html


def test_january_with_only_the_current_year_selected_shows_no_data(monkeypatch):
    """Review L5: used to show 0.0M riders."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2027, 1, 10, 9, 0))
    at = run_app()
    ok(at.sidebar.slider[0].set_value((2027, 2027)).run())
    value, html = card(at, "捷運總旅次")
    assert value == "—" and "所選範圍無資料" in html


def test_page_renders_in_february_with_only_current_year_selected(monkeypatch):
    """Only January exists for the selected year: no February bar to annotate,
    and "vs last month" has nothing to compare with inside the filter."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: datetime(2027, 2, 10, 9, 0))
    at = run_app()
    ok(at.sidebar.slider[0].set_value((2027, 2027)).run())
    assert card(at, "2027年1月捷運總旅次")[0].endswith("M")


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


def serve_trip_apis(monkeypatch, calls, geocoder=None, stop_name=None):
    """Answer the on-demand lookups from fixtures instead of the network."""
    def fake_request(self, method, url, *args, **kwargs):
        calls.append(url)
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
