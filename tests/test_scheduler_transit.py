"""Scheduler start-once behaviour and the trip-advice helpers."""
import threading
import time

import pandas as pd
import pytest

from conftest import load_fixture
from etl import scheduler, transit


def _scheduler_threads():
    return [t for t in threading.enumerate() if t.name == scheduler.THREAD_NAME and t.is_alive()]


def _wait_until(cond, timeout=5):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


def test_scheduler_starts_only_once_and_refreshes():
    calls = []
    stop = scheduler.start_scheduler(interval=0.02, refresh=lambda: calls.append(1))
    try:
        assert stop is not None
        # what a Streamlit rerun / second session does
        assert scheduler.start_scheduler(interval=0.02, refresh=lambda: calls.append(1)) is None
        assert scheduler.start_scheduler() is None
        assert len(_scheduler_threads()) == 1
        assert _wait_until(lambda: len(calls) >= 2)
    finally:
        stop.set()
    assert _wait_until(lambda: not _scheduler_threads())


def test_scheduler_start_is_thread_safe():
    results = []
    barrier = threading.Barrier(8)

    def racer():
        barrier.wait()
        results.append(scheduler.start_scheduler(interval=60, refresh=lambda: None))

    threads = [threading.Thread(target=racer) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    started = [r for r in results if r is not None]
    try:
        assert len(started) == 1
        assert len(_scheduler_threads()) == 1
    finally:
        for s in started:
            s.set()
    assert _wait_until(lambda: not _scheduler_threads())


def test_scheduler_survives_a_failing_refresh():
    calls = []

    def flaky():
        calls.append(1)
        raise RuntimeError("database is locked")

    stop = scheduler.start_scheduler(interval=0.02, refresh=flaky)
    try:
        assert _wait_until(lambda: len(calls) >= 3)   # kept going after errors
    finally:
        stop.set()
    assert _wait_until(lambda: not _scheduler_threads())


# ── transit helpers ──────────────────────────────────────────────────────────

def test_haversine():
    assert transit.haversine(25.04, 121.56, 25.04, 121.56) == 0
    # Taipei Main Station -> Taipei City Hall station is about 4.8 km
    d = transit.haversine(25.0478, 121.5171, 25.0406, 121.5648)
    assert 4700 < d < 4950


def test_nearest_bus_stop_from_fixture():
    stops = load_fixture("tdx_bus_stops.json")
    stop = transit.nearest_bus_stop(stops, 25.0408, 121.5648)
    assert stop["uid"].startswith("TPE") and stop["name"]
    assert 0 < stop["distance_m"] <= 400
    assert stop["distance_m"] == min(
        transit.haversine(25.0408, 121.5648, s["StopPosition"]["PositionLat"], s["StopPosition"]["PositionLon"])
        for s in stops)


def test_nearest_bus_stop_ignores_bad_records():
    bad = [{"StopUID": "TPE1"}, None, "x",
           {"StopUID": "x' or 1 eq 1 or StopUID eq '", "StopName": {"Zh_tw": "注入"},
            "StopPosition": {"PositionLat": 25.0408, "PositionLon": 121.5648}}]
    assert transit.nearest_bus_stop(bad, 25.0408, 121.5648) is None
    assert transit.nearest_bus_stop([], 25.0, 121.5) is None
    assert transit.nearest_bus_stop({"Message": "error"}, 25.0, 121.5) is None


@pytest.mark.parametrize("uid, ok", [("TPE10188", True), ("NWT-12_3", True), ("", False),
                                     ("a'b", False), ("a b", False), (None, False), (123, False)])
def test_stop_uid_validation(uid, ok):
    assert transit.is_valid_stop_uid(uid) is ok


def test_next_buses_from_fixture():
    buses = transit.next_buses(load_fixture("tdx_bus_eta.json"))
    # not-running routes (StopStatus != 0) are dropped, soonest first
    assert buses == [("212", 2), ("藍5", 9)]
    assert transit.next_buses([]) == []
    assert transit.next_buses({"Message": "error"}) == []
    assert transit.next_buses([None, {"StopStatus": 0, "EstimateTime": 60}]) == []


def _mrt(rows):
    return pd.DataFrame(rows, columns=["year", "month", "passengers"])


def test_month_over_month_same_year():
    total, delta, when = transit.month_over_month(_mrt([(2026, 10, 100), (2026, 11, 60), (2026, 11, 60)]))
    assert total == 120 and delta == pytest.approx(20.0) and when == (2026, 11)


def test_month_over_month_across_new_year():
    # latest month is January: it must be compared with December, not "month 0"
    total, delta, when = transit.month_over_month(_mrt([(2026, 11, 500), (2026, 12, 200), (2027, 1, 150)]))
    assert total == 150 and delta == pytest.approx(-25.0) and when == (2027, 1)
    assert transit.month_over_month(_mrt([(2026, 12, 200)]))[2] == (2026, 12)


def test_month_over_month_without_previous_month():
    assert transit.month_over_month(_mrt([(2027, 1, 150)])) == (150, None, (2027, 1))
    # an empty selection is "no data", not 0 riders
    assert transit.month_over_month(_mrt([])) == (None, None, None)


def test_bus_names_are_cleaned():
    stops = load_fixture("tdx_bus_stops.json")
    for s in stops:
        s["StopName"]["Zh_tw"] = "站\n\n[l](//evil.example)<img src=x>"
    name = transit.nearest_bus_stop(stops, 25.0408, 121.5648)["name"]
    assert "\n" not in name and "<" not in name
    etas = [{"StopStatus": 0, "EstimateTime": 120, "RouteName": {"Zh_tw": "<b>212</b>\n\nx"}},
            {"StopStatus": 0, "EstimateTime": 10 ** 12, "RouteName": {"Zh_tw": "far"}},
            {"StopStatus": 0, "EstimateTime": -60, "RouteName": {"Zh_tw": "neg"}}]
    assert transit.next_buses(etas) == [("b212/b x", 2)]


# ── AQI station choice (review M4) ───────────────────────────────────────────

LIVE_STATIONS = ["士林", "中山", "萬華", "古亭", "松山", "大同", "陽明"]


@pytest.mark.parametrize("lat, lng, expected", [
    (25.0339, 121.5645, "松山"),     # Taipei 101: used to get the first row (士林)
    (25.0143, 121.5343, "古亭"),     # 公館: 古亭 could never be chosen before
    (25.1700, 121.5400, "陽明"),
    (25.0938, 121.5258, "士林"),
])
def test_nearest_aqi_station_among_live_stations(lat, lng, expected):
    assert transit.nearest_aqi_station(LIVE_STATIONS, lat, lng) == expected


def test_nearest_aqi_station_only_uses_stations_with_data():
    assert transit.nearest_aqi_station(["士林"], 25.0339, 121.5645) == "士林"
    assert transit.nearest_aqi_station(["信義", "士林"], 25.0339, 121.5645) == "信義"   # demo set
    assert transit.nearest_aqi_station(["不存在的站"], 25.0339, 121.5645) is None
    assert transit.nearest_aqi_station([], 25.0339, 121.5645) is None


def test_every_live_taipei_station_has_coordinates():
    names = [r["sitename"] for r in load_fixture("moenv_aqi.json") if r["county"] == "臺北市"]
    assert set(names) <= set(transit.AQI_STATION_COORDS)
    for r in load_fixture("moenv_aqi.json"):
        if r["county"] == "臺北市":
            lat, lng = transit.AQI_STATION_COORDS[r["sitename"]]
            assert transit.haversine(lat, lng, float(r["latitude"]), float(r["longitude"])) < 50


# ── Geocoder answers (review M6) ─────────────────────────────────────────────

def test_parse_geocode_good_and_empty():
    data = [{"lat": "25.0339", "lon": "121.5645", "display_name": "台北101<b>, 信義區, 臺北市"}]
    assert transit.parse_geocode(data) == (25.0339, 121.5645, "台北101b")
    assert transit.parse_geocode([]) is None
    assert transit.parse_geocode([{"lat": "25", "lon": "121", "display_name": None}]) == (25.0, 121.0, "")


@pytest.mark.parametrize("data", [
    [{}], ["x"], [None], [{"lat": "n/a", "lon": "1"}], [{"lat": "25"}], {"error": "x"}, "oops", None,
    [{"lat": "NaN", "lon": "121"}], [{"lat": "999", "lon": "121"}], [{"lat": "1e999", "lon": "1"}],
])
def test_parse_geocode_malformed_raises_value_error(data):
    with pytest.raises(ValueError):
        transit.parse_geocode(data)


# ── ridership summaries ──────────────────────────────────────────────────────

def _ridership(rows):
    import pandas as pd
    return pd.DataFrame(rows, columns=["year", "month", "station", "line", "passengers"])


def test_interchange_station_is_counted_once_in_totals():
    df = _ridership([
        (2026, 11, "台北車站", "板南線", 100), (2026, 11, "台北車站", "淡水信義線", 100),
        (2026, 11, "西門", "板南線", 10), (2026, 10, "台北車站", "板南線", 80),
    ])
    once = transit.station_months(df)
    assert len(once) == 3
    assert transit.month_over_month(once)[0] == 110            # not 210


def test_yearly_totals_say_how_many_months_they_cover():
    df = _ridership([(2025, m, "A", "L", 10) for m in range(1, 13)] + [(2026, m, "A", "L", 20) for m in (1, 2, 3)])
    assert transit.yearly_totals(df) == [(2025, 120, 12), (2026, 60, 3)]
    assert transit.yearly_totals(df.iloc[0:0]) == []


def test_yearly_growth_compares_the_same_months_only():
    df = _ridership([(2025, m, "A", "L", 10) for m in range(1, 13)] + [(2026, m, "A", "L", 20) for m in (1, 2, 3)])
    # Jan-Mar 2026 (60) against Jan-Mar 2025 (30), not against the whole of 2025 (120)
    assert transit.yearly_growth(df) == {2026: 100.0}
    # 2026 has a month that 2025 lacks: no rate rather than a wrong one
    gap = _ridership([(2025, 1, "A", "L", 10), (2026, 1, "A", "L", 20), (2026, 2, "A", "L", 20)])
    assert transit.yearly_growth(gap) == {}
    assert transit.yearly_growth(df.iloc[0:0]) == {}


def test_youbike_dock_is_matched_to_a_station_by_its_whole_name():
    names = ["中山", "台北車站", "大安"]
    assert transit.youbike_station_for("捷運中山站(2號出口)", names) == "中山"
    assert transit.youbike_station_for("捷運中山國中站", names) is None      # not 中山
    assert transit.youbike_station_for("捷運大安森林公園站", names) is None  # not 大安
    assert transit.youbike_station_for("中山公園", names) is None
