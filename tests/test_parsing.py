"""Parsing of saved API responses (pure functions, no database)."""
from datetime import datetime

import pytest

from conftest import load_fixture
from etl import pipeline

STAMP = "2026-12-25T01:30:00"


# ── YouBike ──────────────────────────────────────────────────────────────────

def test_youbike_parses_active_stations_only():
    rows = pipeline.parse_youbike(load_fixture("youbike_immediate.json"), STAMP)
    # 7 active stations; 1 out of service, 2 malformed and 1 non-dict are skipped
    assert len(rows) == 7
    ids = [r[0] for r in rows]
    assert "BAD-LATLNG" not in ids and "" not in ids


def test_youbike_row_shape_and_values():
    rows = pipeline.parse_youbike(load_fixture("youbike_immediate.json"), STAMP)
    sid, name, district, lat, lng, total, avail, slots, fetched_at = rows[0]
    assert sid == "500101001"
    assert name == "捷運科技大樓站"          # "YouBike2.0_" prefix removed
    assert district == "大安區"
    assert (lat, lng) == (25.02605, 121.5436)
    assert (total, avail, slots) == (28, 10, 18)
    assert fetched_at == STAMP
    for r in rows:
        assert isinstance(r[3], float) and isinstance(r[4], float)
        assert all(isinstance(v, int) and v >= 0 for v in r[5:8])


def test_youbike_accepts_wrapped_payload():
    wrapped = {"data": load_fixture("youbike_immediate.json")}
    assert len(pipeline.parse_youbike(wrapped, STAMP)) == 7


@pytest.mark.parametrize("payload", [[], {}, {"data": []}, "oops", None, [{"sno": "1"}]])
def test_youbike_rejects_unusable_payload(payload):
    with pytest.raises(ValueError):
        pipeline.parse_youbike(payload, STAMP)


# ── Weather ──────────────────────────────────────────────────────────────────

def test_weather_parses_every_hour():
    rows = pipeline.parse_weather(load_fixture("open_meteo_hourly.json"))
    assert len(rows) == 72                       # past 2 days + today
    assert rows[0][0] == "2026-12-23T00:00"
    assert rows[-1][0] == "2026-12-25T23:00"     # includes forecast hours
    for t, temp, precip, wind, code in rows:
        assert isinstance(temp, float) and isinstance(precip, float)
        assert isinstance(wind, float) and isinstance(code, int)


def test_weather_skips_hours_without_temperature():
    payload = load_fixture("open_meteo_hourly.json")
    payload["hourly"]["temperature_2m"][5] = None
    payload["hourly"]["precipitation"][6] = None
    payload["hourly"]["temperature_2m"][7] = 999
    payload["hourly"]["windspeed_10m"][8] = None
    rows = pipeline.parse_weather(payload)
    by_time = {r[0]: r for r in rows}
    assert len(rows) == 69
    # no temperature, no rainfall, absurd temperature: skipped, never filled in
    for t in ("2026-12-23T05:00", "2026-12-23T06:00", "2026-12-23T07:00"):
        assert t not in by_time
    assert by_time["2026-12-23T08:00"][3] is None    # wind is optional


def test_weather_rejects_bad_payloads():
    with pytest.raises(KeyError):
        pipeline.parse_weather({"error": True, "reason": "rate limited"})
    payload = load_fixture("open_meteo_hourly.json")
    payload["hourly"]["precipitation"].pop()
    with pytest.raises(ValueError):
        pipeline.parse_weather(payload)


def test_current_weather_is_not_tonights_forecast():
    rows = pipeline.parse_weather(load_fixture("open_meteo_hourly.json"))
    times = [r[0] for r in rows]
    now = datetime(2026, 12, 25, 1, 37)
    assert times[pipeline.current_weather_index(times, now)] == "2026-12-25T01:00"
    # order of the sequence does not matter (the app loads it newest first)
    rev = list(reversed(times))
    assert rev[pipeline.current_weather_index(rev, now)] == "2026-12-25T01:00"


def test_current_weather_edge_cases():
    times = ["2026-12-25T10:00", "2026-12-25T11:00"]
    assert pipeline.current_weather_index([], datetime(2026, 12, 25)) is None
    # everything is in the future -> the earliest reading
    assert pipeline.current_weather_index(times, datetime(2026, 12, 25, 3, 0)) == 0
    # everything is in the past -> the latest reading
    assert pipeline.current_weather_index(times, datetime(2026, 12, 26, 3, 0)) == 1
    # timestamps with seconds (synthetic / older rows) still compare correctly
    assert pipeline.current_weather_index(
        ["2026-12-25T10:00:00.123456", "2026-12-25T12:00"], datetime(2026, 12, 25, 10, 0)) == 0


# ── AQI ──────────────────────────────────────────────────────────────────────

def test_aqi_keeps_only_taipei_stations_with_a_reading():
    rows = pipeline.parse_aqi(load_fixture("moenv_aqi.json"), STAMP)
    stations = [r[1] for r in rows]
    # 4 stations from other counties dropped; 陽明 has no AQI (maintenance)
    assert stations == ["士林", "中山", "萬華", "古亭", "松山", "大同"]
    assert {r[2] for r in rows} == {"臺北市"}
    assert all(r[0] == STAMP for r in rows)


def test_aqi_values_and_non_numeric_readings():
    rows = {r[1]: r for r in pipeline.parse_aqi(load_fixture("moenv_aqi.json"), STAMP)}
    assert rows["士林"][3:] == (31, "良好", 14.0, 5.0)
    # "ND" / "" particulate readings are stored as missing (not as 0, which
    # would be an invented number) and do not fail the batch
    assert rows["大同"][3:] == (50, "良好", None, None)


def test_aqi_accepts_records_wrapper_and_other_county():
    payload = {"records": load_fixture("moenv_aqi.json")}
    assert len(pipeline.parse_aqi(payload, STAMP)) == 6
    assert len(pipeline.parse_aqi(payload, STAMP, county=None)) == 10


@pytest.mark.parametrize("payload", [[], {}, {"records": "x"}, [{"county": "高雄市", "aqi": "1"}]])
def test_aqi_rejects_unusable_payload(payload):
    with pytest.raises(ValueError):
        pipeline.parse_aqi(payload, STAMP)


# ── MRT demo data / helpers ──────────────────────────────────────────────────

@pytest.mark.parametrize("now, expected", [
    (datetime(2026, 12, 25), (2026, 11)),
    (datetime(2027, 1, 1), (2026, 12)),
    (datetime(2027, 3, 31), (2027, 2)),
])
def test_last_completed_month(now, expected):
    assert pipeline.last_completed_month(now) == expected


def test_mrt_rows_are_deterministic_and_bounded():
    a = pipeline.build_mrt_rows(2021, 2, STAMP)
    b = pipeline.build_mrt_rows(2021, 2, STAMP)
    assert a == b
    n_station_lines = sum(len(v) for v in pipeline.MRT_STATIONS.values())
    assert len(a) == n_station_lines * 14            # 2020-01 .. 2021-02
    assert max((r[0], r[1]) for r in a) == (2021, 2)
    assert all(r[4] > 0 for r in a)


def test_mrt_rows_do_not_reseed_global_random():
    import random
    random.seed(1)
    expected = random.random()
    random.seed(1)
    pipeline.build_mrt_rows(2020, 3, STAMP)
    assert random.random() == expected


@pytest.mark.parametrize("value, expected", [
    ("12", 12.0), (3, 3.0), ("", None), (None, None), ("ND", None), ("-", None), (float("nan"), None),
    ("Infinity", None), ("-inf", None), (float("inf"), None), ("1e999", None), (True, None),
])
def test_to_float(value, expected):
    assert pipeline._to_float(value) == expected


def test_safe_error_never_leaks_the_api_key(monkeypatch):
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "super-secret-key")
    text = pipeline._safe_error(RuntimeError("404 for url https://x/?api_key=super-secret-key&limit=1"))
    assert "super-secret-key" not in text and "***" in text


def test_to_float_range_and_to_int_never_raise():
    assert pipeline._to_float("5", lo=0, hi=10) == 5.0
    assert pipeline._to_float("-1", lo=0) is None
    assert pipeline._to_float("11", hi=10) is None
    assert pipeline._to_int("Infinity") is None          # used to raise OverflowError
    assert pipeline._to_int("7.9") == 7


# ── Review findings: broken feeds must not be stored as real data ────────────

def _stations():
    return [s for s in load_fixture("youbike_immediate.json") if isinstance(s, dict)]


def test_youbike_renamed_count_fields_are_not_stored_as_zero():
    rename = {"Quantity": "qty", "available_rent_bikes": "rent", "available_return_bikes": "ret"}
    renamed = [{rename.get(k, k): v for k, v in s.items()} for s in _stations()]
    with pytest.raises(ValueError):
        pipeline.parse_youbike(renamed, STAMP)


@pytest.mark.parametrize("field, value", [
    ("Quantity", "Infinity"), ("Quantity", None), ("available_rent_bikes", "n/a"),
    ("available_return_bikes", -3), ("Quantity", 10 ** 9),
    ("latitude", 9999), ("longitude", 0), ("latitude", "NaN"),
])
def test_youbike_one_bad_value_skips_only_that_station(field, value):
    stations = _stations()
    good = pipeline.parse_youbike(stations, STAMP)
    stations[0] = dict(stations[0], **{field: value})
    rows = pipeline.parse_youbike(stations, STAMP)
    assert len(rows) == len(good) - 1
    assert stations[0]["sno"] not in [r[0] for r in rows]


def test_youbike_names_are_cleaned_when_parsed():
    stations = _stations()
    stations[0] = dict(stations[0], sna="YouBike2.0_A\n\n[md](https://evil.example/md)\n\n<img src=x>",
                       sarea="<a href='https://evil.example/'>S</a>")
    name, district = pipeline.parse_youbike(stations, STAMP)[0][1:3]
    assert name == "A [md](https://evil.example/md) img src=x"
    assert "<" not in district and ">" not in district


@pytest.mark.parametrize("aqi", ["-1", "5000", "Infinity", "abc"])
def test_aqi_implausible_values_are_skipped(aqi):
    payload = load_fixture("moenv_aqi.json")
    payload = [dict(r, aqi=aqi) if r["sitename"] == "士林" else r for r in payload]
    stations = [r[1] for r in pipeline.parse_aqi(payload, STAMP)]
    assert "士林" not in stations and len(stations) == 5


def test_aqi_names_are_cleaned_when_parsed():
    payload = [dict(r, sitename="<a href='//evil.example'>S</a>", status="良好\n\n[x](//e)")
               for r in load_fixture("moenv_aqi.json")]
    for row in pipeline.parse_aqi(payload, STAMP):
        assert "<" not in row[1] and "\n" not in row[4]


@pytest.mark.parametrize("env_value", ["super-secret-key\n", "  super-secret-key  ", "super-secret-key"])
def test_safe_error_scrubs_the_key_even_with_surrounding_whitespace(monkeypatch, env_value):
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, env_value)
    text = pipeline._safe_error(RuntimeError("404 for url https://x/?api_key=super-secret-key&limit=1"))
    assert "super-secret-key" not in text


# ── source_state: what the page may claim about a source ─────────────────────

NOW = datetime(2026, 12, 25, 12, 0, 0)


@pytest.mark.parametrize("row, kind", [
    (None, "generated"),                                                    # origin unknown
    ({}, "generated"),
    ({"mode": "synthetic", "last_success": None}, "generated"),
    ({"mode": "live", "last_success": None}, "generated"),                  # no proof of a real fetch
    ({"mode": "weird", "last_success": "2026-12-25T11:59:00"}, "generated"),
    ({"mode": "live", "last_success": "2026-12-25T11:55:00"}, "live"),
    ({"mode": "live", "last_success": "2026-12-25T11:30:00"}, "stale"),     # too old to call current
    ({"mode": "live", "last_success": "2026-12-24T10:00:00"}, "stale"),
    ({"mode": "stale", "last_success": "2026-12-25T11:59:00"}, "stale"),    # last attempt failed
    ({"mode": "live", "last_success": "garbage"}, "generated"),
])
def test_source_state(row, kind):
    state = pipeline.source_state(row, NOW)
    assert state["kind"] == kind
    assert (state["as_of"] is None) == (kind == "generated")
