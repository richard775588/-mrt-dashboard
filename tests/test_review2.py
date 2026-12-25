"""Second review (N1-N7): one test per finding, at the pipeline level.
The page-level checks are in test_app_smoke.py."""
import socket
import threading
import time
from datetime import timedelta

import pytest
import requests

from conftest import FIXTURE_FILES, json_response, load_fixture
from etl import pipeline


def serve(monkeypatch, overrides=None):
    def fake(url, params=None):
        if overrides and url in overrides:
            return overrides[url]
        return load_fixture(FIXTURE_FILES[url])
    monkeypatch.setattr(pipeline, "_get_json", fake)
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "test-key-not-real")


def marks(table):
    with pipeline.db() as conn:
        return {r[0] for r in conn.execute(f"SELECT DISTINCT origin FROM {table}")}


# ── N1: every row carries its origin ─────────────────────────────────────────

def test_rows_are_marked_real_or_generated(fake_api, api_down):
    pipeline.run_all()
    for table in ("youbike_snapshot", "weather_hourly", "aqi_snapshot"):
        assert marks(table) == {pipeline.REAL}, table
    assert marks("mrt_monthly") == {pipeline.GENERATED}       # no ridership file was reachable


def test_first_run_without_any_api_marks_everything_generated():
    pipeline.run_all()
    for table in pipeline._TABLES:
        assert marks(table) == {pipeline.GENERATED}, table


MAIN_INSERTS = {
    # exactly the statements the code on `main` uses: no origin column
    "youbike": ("youbike_snapshot",
                "INSERT INTO youbike_snapshot (station_id,station_name,district,lat,lng,total_bikes,"
                "available_bikes,available_slots,fetched_at) VALUES ('X1','假站','大安區',25.03,121.54,10,5,5,?)"),
    "aqi": ("aqi_snapshot",
            "INSERT INTO aqi_snapshot (fetched_at,station,district,aqi,status,pm25,pm10) "
            "VALUES (?,'中山','中山區',65,'普通',18.5,32.1)"),
    "weather": ("weather_hourly",
                "INSERT INTO weather_hourly (fetched_at,temperature,precipitation,windspeed,weathercode) "
                "VALUES (?,30.0,0.0,5.0,1)"),
}


@pytest.mark.parametrize("source", ["youbike", "aqi", "weather"])
def test_rows_written_by_main_after_the_upgrade_are_not_real(source, fake_api, api_down):
    """Going back to `main` and upgrading again: `main` adds generated rows
    without the mark while etl_status still says the source is real."""
    pipeline.run_all()
    table, insert = MAIN_INSERTS[source]
    later = pipeline._stamp(pipeline.now_taipei() + timedelta(minutes=5))
    with pipeline.db() as conn:
        if source == "weather":
            conn.execute("DELETE FROM weather_hourly")           # main replaces the whole table
        conn.execute(insert, (later,))
        assert pipeline._status_row(conn, source)["mode"] == "live"   # the status was not touched
        assert pipeline._shows_real_rows(conn, source, table) is False

    api_down()                                                   # API down: must not become "stale" (= real)
    assert pipeline.run_steps(pipeline.LIVE_STEPS)[source] == "synthetic"
    assert pipeline.source_state(pipeline.get_status()[source])["kind"] == "generated"


def test_next_real_batch_removes_rows_without_the_mark(fake_api):
    pipeline.run_all()
    table, insert = MAIN_INSERTS["youbike"]
    with pipeline.db() as conn:
        conn.execute(insert, (pipeline._stamp(pipeline.now_taipei() - timedelta(minutes=5)),))
    pipeline.fetch_youbike()
    assert marks(table) == {pipeline.REAL}


def test_origin_column_is_added_to_tables_from_older_versions(fake_api):
    """A database from the first version of this work (no origin column)."""
    pipeline.init_db()
    with pipeline.db() as conn:
        for table in pipeline._TABLES:
            conn.execute(f"ALTER TABLE {table} DROP COLUMN origin")
        conn.execute("ALTER TABLE mrt_monthly DROP COLUMN exits")
    pipeline.run_all()
    assert marks("youbike_snapshot") == {pipeline.REAL}
    with pipeline.db() as conn:
        assert "exits" in {r[1] for r in conn.execute("PRAGMA table_info(mrt_monthly)")}


# ── N3: a server that is slow to send its headers ────────────────────────────

def test_slow_headers_hit_the_total_time_limit():
    """The header is dripped one byte every 0.4 s: no single read times out,
    and before the fix the total limit only started with the body."""
    port = []

    def server():
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port.append(srv.getsockname()[1])
        conn, _ = srv.accept()
        conn.recv(65536)
        try:
            for byte in b"HTTP/1.1 200 OK\r\nX-Slow: " + b"a" * 30:
                conn.sendall(bytes([byte]))
                time.sleep(0.4)
        except OSError:
            pass
        finally:
            conn.close()
            srv.close()

    threading.Thread(target=server, daemon=True).start()
    while not port:
        time.sleep(0.01)
    started = time.time()
    with pytest.raises(requests.Timeout):
        pipeline.get_json(f"http://127.0.0.1:{port[0]}/", timeout=(2, 2), total_timeout=1.5)
    assert time.time() - started < 3


def test_response_size_limit_is_enforced(monkeypatch):
    """Review N8: removing the size check must fail a test."""
    monkeypatch.setattr(pipeline, "HTTP_MAX_BYTES", 1000)
    monkeypatch.setattr(requests.sessions.Session, "request",
                        lambda self, method, url, **kw: json_response(["x" * 5000]))
    with pytest.raises(ValueError, match="too large"):
        pipeline.get_json("https://example.invalid/big")
    monkeypatch.setattr(requests.sessions.Session, "request",
                        lambda self, method, url, **kw: json_response(["x" * 500]))
    assert pipeline.get_json("https://example.invalid/small") == ["x" * 500]


# ── N4: a short or old weather answer ────────────────────────────────────────

def test_short_weather_answer_does_not_replace_the_good_one(monkeypatch):
    pipeline.init_db()
    serve(monkeypatch)
    assert pipeline.fetch_weather() == "live"
    short = load_fixture("open_meteo_hourly.json")
    now_hour = pipeline.now_taipei().isoformat(timespec="minutes")[:13]
    keep = [i for i, t in enumerate(short["hourly"]["time"]) if t[:13] == now_hour]
    for key in short["hourly"]:
        short["hourly"][key] = [short["hourly"][key][i] for i in keep]    # one valid, current hour
    serve(monkeypatch, {pipeline.WEATHER_URL: short})
    assert pipeline.fetch_weather() == "stale"
    with pipeline.db() as conn:
        assert conn.execute("SELECT COUNT(*) FROM weather_hourly").fetchone()[0] == 72
    assert "under 50%" in pipeline.get_status()["weather"]["detail"]


def test_weather_without_a_recent_reading_is_not_live(monkeypatch):
    pipeline.init_db()
    old = load_fixture("open_meteo_hourly.json")
    old["hourly"]["time"] = [
        (pipeline._parse_stamp(t) - timedelta(days=3)).isoformat(timespec="minutes") for t in old["hourly"]["time"]]
    serve(monkeypatch, {pipeline.WEATHER_URL: old})
    assert pipeline.fetch_weather() == "synthetic"                        # nothing real to fall back on
    assert "last two hours" in pipeline.get_status()["weather"]["detail"]
    # only forecast hours (all in the future) is not a current reading either
    future = load_fixture("open_meteo_hourly.json")
    future["hourly"]["time"] = [
        (pipeline._parse_stamp(t) + timedelta(days=3)).isoformat(timespec="minutes") for t in future["hourly"]["time"]]
    with pytest.raises(ValueError):
        pipeline._check_recent_weather(pipeline.parse_weather(future))


# ── N5: a feed that answers but no longer updates ────────────────────────────

def test_frozen_youbike_feed_is_dated_by_its_own_update_time(monkeypatch):
    pipeline.init_db()
    frozen = load_fixture("youbike_immediate.json")
    three_hours_ago = (pipeline.now_taipei() - timedelta(hours=3)).replace(microsecond=0)
    for record in frozen:
        if isinstance(record, dict):
            record["updateTime"] = record["srcUpdateTime"] = f"{three_hours_ago:%Y-%m-%d %H:%M:%S}"
    serve(monkeypatch, {pipeline.YOUBIKE_URL: frozen})
    assert pipeline.fetch_youbike() == "live"                             # the request itself worked
    state = pipeline.source_state(pipeline.get_status()["youbike"])
    assert state == {"kind": "stale", "as_of": three_hours_ago}           # but the numbers are 3 h old


def test_youbike_data_time_edge_cases():
    now = pipeline.now_taipei().replace(microsecond=0)
    assert pipeline.youbike_data_time([{"sno": "1"}]) is None            # no time in the feed
    assert pipeline.youbike_data_time({"unexpected": "shape"}) is None
    # the median of the readable times, not the newest
    assert pipeline.youbike_data_time(
        [{"updateTime": "2026-12-25 01:30:52"}, {"updateTime": "garbage"}, {"updateTime": "2026-12-25 01:28:00"},
         {"updateTime": "2026-12-25 01:29:00"}]
    ).isoformat() == "2026-12-25T01:29:00"
    # a clock ahead of ours never dates the data in the future
    pipeline.init_db()
    with pipeline.db() as conn:
        pipeline._set_status(conn, "youbike", "live", "x", row_count=1, as_of=now + timedelta(hours=2))
    assert pipeline._parse_stamp(pipeline.get_status()["youbike"]["last_success"]) <= pipeline.now_taipei()


# ── N6: the one-time clean-up runs inside one write transaction ──────────────

def test_upgrade_takes_the_write_lock_before_it_looks(monkeypatch):
    real_conn = pipeline.get_conn
    log = []

    def traced():
        conn = real_conn()
        conn.set_trace_callback(log.append)
        return conn

    monkeypatch.setattr(pipeline, "get_conn", traced)
    pipeline.init_db()
    statements = [s.strip() for s in log]
    lock = statements.index("BEGIN IMMEDIATE")
    check = next(i for i, s in enumerate(statements) if "sqlite_master" in s and "etl_status" in s)
    cleanup = next(i for i, s in enumerate(statements) if s.startswith("DELETE FROM youbike_snapshot"))
    commit = statements.index("COMMIT")
    assert lock < check < cleanup < commit
    assert statements.count("BEGIN IMMEDIATE") == 1 and statements.count("COMMIT") == 1


def test_one_fresh_record_does_not_make_a_frozen_feed_live(monkeypatch):
    """Third review L6: every station a day old except one."""
    pipeline.init_db()
    feed = load_fixture("youbike_immediate.json")
    now = pipeline.now_taipei().replace(microsecond=0)
    records = [r for r in feed if isinstance(r, dict)]
    for record in records[1:]:
        record["updateTime"] = record["srcUpdateTime"] = f"{now - timedelta(days=1):%Y-%m-%d %H:%M:%S}"
    records[0]["updateTime"] = f"{now:%Y-%m-%d %H:%M:%S}"
    serve(monkeypatch, {pipeline.YOUBIKE_URL: feed})
    assert pipeline.fetch_youbike() == "live"
    state = pipeline.source_state(pipeline.get_status()["youbike"])
    assert state == {"kind": "stale", "as_of": now - timedelta(days=1)}


def test_abandoned_request_stops_reading_at_the_deadline():
    """The caller gives up at the deadline (N3).  The worker thread must not
    keep reading a slow body for as long as the server likes to send it."""
    port = []

    def server():
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port.append(srv.getsockname()[1])
        conn, _ = srv.accept()
        conn.recv(65536)
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n[")
        end = time.time() + 8
        try:
            while time.time() < end:
                conn.sendall(b" ")
                time.sleep(0.2)
        except OSError:
            pass
        finally:
            conn.close()
            srv.close()

    threading.Thread(target=server, daemon=True).start()
    while not port:
        time.sleep(0.01)
    before = set(threading.enumerate())                  # workers of earlier tests may still be winding down

    def mine():
        return [t for t in threading.enumerate()
                if t.name == "taipei-pulse-http" and t.is_alive() and t not in before]

    with pytest.raises(requests.Timeout):
        pipeline.get_json(f"http://127.0.0.1:{port[0]}/", timeout=(2, 2), total_timeout=1.0)
    deadline = time.time() + 2.5
    while time.time() < deadline and mine():
        time.sleep(0.05)
    assert not mine()                                    # the server would have kept it busy for 8 s
