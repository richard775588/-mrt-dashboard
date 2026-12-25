"""Database behaviour of the ETL: schema, fallbacks, retention, concurrency."""
import sqlite3
import threading
from datetime import datetime, timedelta, timezone

import pytest

from etl import pipeline


def count(table):
    with pipeline.db() as conn:
        return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_init_db_is_idempotent_and_creates_indexes():
    pipeline.init_db()
    pipeline.init_db()
    with pipeline.db() as conn:
        names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")}
    assert {"mrt_monthly", "youbike_snapshot", "weather_hourly", "aqi_snapshot", "etl_status"} <= names
    assert {"idx_youbike_fetched", "idx_aqi_fetched", "idx_weather_fetched"} <= names


def make_main_branch_db():
    """A database as written by the code on `main`: no etl_status table, and
    rows whose origin (real or generated) was never recorded."""
    conn = sqlite3.connect(pipeline.DB_PATH)
    conn.execute("CREATE TABLE mrt_monthly (id INTEGER PRIMARY KEY AUTOINCREMENT, year INTEGER, month INTEGER, "
                 "station TEXT, line TEXT, passengers INTEGER, fetched_at TEXT)")
    conn.execute("CREATE TABLE youbike_snapshot (id INTEGER PRIMARY KEY AUTOINCREMENT, station_id TEXT, "
                 "station_name TEXT, district TEXT, lat REAL, lng REAL, total_bikes INTEGER, "
                 "available_bikes INTEGER, available_slots INTEGER, fetched_at TEXT)")
    conn.execute("CREATE TABLE weather_hourly (id INTEGER PRIMARY KEY AUTOINCREMENT, fetched_at TEXT, "
                 "temperature REAL, precipitation REAL, windspeed REAL, weathercode INTEGER)")
    conn.execute("CREATE TABLE aqi_snapshot (id INTEGER PRIMARY KEY AUTOINCREMENT, fetched_at TEXT, "
                 "station TEXT, district TEXT, aqi INTEGER, status TEXT, pm25 REAL, pm10 REAL)")
    conn.execute("INSERT INTO youbike_snapshot (station_id, station_name, district, lat, lng, total_bikes, "
                 "available_bikes, available_slots, fetched_at) "
                 "VALUES ('U0001', 'OLD-GENERATED', '信義區', 25.04, 121.56, 40, 33, 7, '2026-12-24T00:00:00')")
    conn.execute("INSERT INTO weather_hourly (fetched_at, temperature, precipitation) "
                 "VALUES ('2026-12-24T00:00', 31.7, 4.2)")
    conn.execute("INSERT INTO aqi_snapshot (fetched_at, station, district, aqi, status, pm25, pm10) "
                 "VALUES ('2026-12-24T00:00:00', '中山', '中山區', 77, '普通', 20.0, 30.0)")
    conn.commit()
    conn.close()


def test_upgrading_a_main_database_drops_rows_of_unknown_origin():
    make_main_branch_db()
    pipeline.init_db()
    assert count("youbike_snapshot") == 0
    assert count("weather_hourly") == 0
    assert count("aqi_snapshot") == 0
    pipeline.init_db()                           # only on the first upgrade
    assert pipeline.get_status() == {}


def test_upgraded_database_never_labels_old_generated_rows_as_real():
    """Review H2: after an upgrade with the APIs down, nothing may be 'stale'
    (= real data from an earlier fetch)."""
    make_main_branch_db()
    results = pipeline.run_all()                 # conftest: network blocked, no AQI key
    assert results == {"mrt": "synthetic", "youbike": "synthetic",
                       "weather": "synthetic", "aqi": "synthetic"}
    for source in pipeline.LIVE_SOURCES:
        assert pipeline.source_state(pipeline.get_status()[source])["kind"] == "generated"
    with pipeline.db() as conn:
        assert conn.execute("SELECT COUNT(*) FROM youbike_snapshot "
                            "WHERE station_name = 'OLD-GENERATED'").fetchone()[0] == 0


def test_rows_without_a_status_row_are_generated_not_stale(fake_api, api_down):
    """Belt and braces for H2: unknown origin is never reported as real."""
    pipeline.run_all()
    with pipeline.db() as conn:
        conn.execute("DELETE FROM etl_status")
    assert pipeline.source_state(pipeline.get_status().get("aqi"))["kind"] == "generated"
    api_down()
    assert pipeline.fetch_youbike() == "synthetic"
    assert pipeline.fetch_weather() == "synthetic"
    assert pipeline.fetch_aqi() == "synthetic"
    for source in pipeline.LIVE_SOURCES:
        assert pipeline.source_state(pipeline.get_status()[source])["kind"] == "generated"


def test_status_table_from_the_first_version_of_this_branch_is_upgraded(fake_api):
    conn = sqlite3.connect(pipeline.DB_PATH)
    conn.execute("CREATE TABLE etl_status (source TEXT PRIMARY KEY, mode TEXT, updated_at TEXT, detail TEXT)")
    conn.execute("INSERT INTO etl_status VALUES ('youbike', 'live', '2026-12-25T01:00:00', '7 stations')")
    conn.execute("INSERT INTO etl_status VALUES ('aqi', 'synthetic', '2026-12-25T01:00:00', 'x')")
    conn.commit()
    conn.close()
    pipeline.init_db()
    status = pipeline.get_status()
    assert status["youbike"]["last_success"] == "2026-12-25T01:00:00"
    assert status["aqi"]["last_success"] is None


def test_wal_mode_is_enabled():
    pipeline.init_db()
    with pipeline.db() as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"


def test_db_context_rolls_back_and_closes_on_error():
    pipeline.init_db()
    with pytest.raises(RuntimeError):
        with pipeline.db() as conn:
            conn.execute("INSERT INTO aqi_snapshot (station) VALUES ('x')")
            raise RuntimeError("boom")
    assert count("aqi_snapshot") == 0


def test_run_all_with_live_fixtures(fake_api):
    results = pipeline.run_all()
    assert results == {"mrt": "synthetic", "youbike": "live", "weather": "live", "aqi": "live"}
    assert count("youbike_snapshot") == 7
    assert count("weather_hourly") == 72
    assert count("aqi_snapshot") == 6
    assert count("mrt_monthly") > 0
    status = pipeline.get_status()
    assert {k: v["mode"] for k, v in status.items()} == results
    # the API key travels as a request parameter, never in a stored URL/status
    aqi_call = [c for c in fake_api if c[0] == pipeline.AQI_URL][0]
    assert aqi_call[1]["api_key"] == "test-key-not-real"
    assert "test-key-not-real" not in str(status)


def test_all_apis_down_on_first_run_seeds_demo_data():
    """conftest blocks the network: nothing may raise, tables get demo rows."""
    results = pipeline.run_all()
    assert results == {"mrt": "synthetic", "youbike": "synthetic",
                       "weather": "synthetic", "aqi": "synthetic"}
    assert count("youbike_snapshot") == 20
    assert count("weather_hourly") == 48
    assert count("aqi_snapshot") == 10
    assert "network disabled" in pipeline.get_status()["youbike"]["detail"]


def test_api_failure_keeps_last_good_data(fake_api, monkeypatch):
    pipeline.run_all()
    with pipeline.db() as conn:
        before = conn.execute("SELECT station_id, available_bikes, fetched_at FROM youbike_snapshot "
                              "ORDER BY id").fetchall()
        weather_before = conn.execute("SELECT * FROM weather_hourly ORDER BY id").fetchall()

    success_time = pipeline.get_status()["youbike"]["last_success"]

    def down(url, params=None):
        raise ConnectionError("upstream is down")
    monkeypatch.setattr(pipeline, "_get_json", down)
    real_now = pipeline.now_taipei()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now + timedelta(minutes=5))

    assert pipeline.fetch_youbike() == "stale"
    assert pipeline.fetch_weather() == "stale"
    assert pipeline.fetch_aqi() == "stale"

    with pipeline.db() as conn:
        after = conn.execute("SELECT station_id, available_bikes, fetched_at FROM youbike_snapshot "
                             "ORDER BY id").fetchall()
        weather_after = conn.execute("SELECT * FROM weather_hourly ORDER BY id").fetchall()
    assert after == before                       # no fake stations mixed in
    assert weather_after == weather_before       # real readings not wiped
    assert count("aqi_snapshot") == 6
    status = pipeline.get_status()["youbike"]
    assert status["mode"] == "stale"
    # the failed attempt is recorded, but the time of the data is not moved
    assert status["last_success"] == success_time
    assert status["updated_at"] > success_time
    assert status["row_count"] == 7


def test_malformed_response_is_treated_like_an_outage(monkeypatch):
    monkeypatch.setattr(pipeline, "_get_json", lambda url, params=None: {"unexpected": "shape"})
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "k")
    pipeline.init_db()
    assert pipeline.fetch_youbike() == "synthetic"
    assert pipeline.fetch_weather() == "synthetic"
    assert pipeline.fetch_aqi() == "synthetic"


def test_demo_data_is_not_relabelled_as_stale():
    pipeline.run_all()
    assert pipeline.fetch_youbike() == "synthetic"
    assert pipeline.get_status()["youbike"]["mode"] == "synthetic"
    assert count("youbike_snapshot") == 20       # and not duplicated


def test_aqi_without_key_makes_no_request(monkeypatch):
    called = []
    monkeypatch.setattr(pipeline, "_get_json", lambda *a, **k: called.append(a))
    pipeline.init_db()
    assert pipeline.fetch_aqi() == "synthetic"
    assert called == []
    assert pipeline.AQI_API_KEY_ENV in pipeline.get_status()["aqi"]["detail"]


def test_weather_refresh_replaces_instead_of_accumulating(fake_api):
    pipeline.init_db()
    pipeline.fetch_weather()
    pipeline.fetch_weather()
    assert count("weather_hourly") == 72


def test_old_snapshots_are_pruned(fake_api, monkeypatch):
    pipeline.init_db()
    real_now = pipeline.now_taipei()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now - timedelta(hours=30))
    pipeline.fetch_youbike()
    pipeline.fetch_aqi()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now - timedelta(hours=1))
    pipeline.fetch_youbike()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now)
    pipeline.fetch_youbike()
    pipeline.fetch_aqi()
    with pipeline.db() as conn:
        batches = conn.execute("SELECT COUNT(DISTINCT fetched_at) FROM youbike_snapshot").fetchone()[0]
    assert batches == 2                          # 30 h old batch removed
    assert count("youbike_snapshot") == 14
    assert count("aqi_snapshot") == 6


def test_latest_snapshot_query_returns_one_batch(fake_api, monkeypatch):
    """The query app.py uses for the map must only see the newest batch."""
    pipeline.init_db()
    real_now = pipeline.now_taipei()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now - timedelta(minutes=5))
    pipeline.fetch_youbike()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now)
    pipeline.fetch_youbike()
    with pipeline.db() as conn:
        rows = conn.execute("SELECT fetched_at FROM youbike_snapshot WHERE fetched_at = "
                            "(SELECT MAX(fetched_at) FROM youbike_snapshot)").fetchall()
    assert len(rows) == 7 and {r[0] for r in rows} == {real_now.isoformat(timespec="seconds")}


def test_mrt_data_is_generated_once_and_extends_with_the_calendar():
    pipeline.init_db()
    assert pipeline.fetch_mrt_data(datetime(2026, 12, 25)) == "synthetic"
    n = count("mrt_monthly")
    assert pipeline.fetch_mrt_data(datetime(2026, 12, 26)) == "synthetic"
    assert count("mrt_monthly") == n
    with pipeline.db() as conn:   # the same rows, not a rewrite on every run
        assert conn.execute("SELECT DISTINCT fetched_at FROM mrt_monthly").fetchall() == [("2026-12-25T00:00:00",)]
    # January: the last completed month is December of the previous year
    assert pipeline.fetch_mrt_data(datetime(2027, 1, 2)) == "synthetic"
    with pipeline.db() as conn:
        assert conn.execute("SELECT MAX(year*100+month) FROM mrt_monthly").fetchone()[0] == 202612
    assert count("mrt_monthly") > n


def test_one_failing_step_does_not_stop_the_others(fake_api, monkeypatch):
    def broken():
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(pipeline, "LIVE_STEPS",
                        (("youbike", broken), ("weather", pipeline.fetch_weather), ("aqi", pipeline.fetch_aqi)))
    results = pipeline.run_all()
    assert results["youbike"] == "error"
    assert results["weather"] == "live" and results["aqi"] == "live"


def test_ensure_data_runs_pipeline_only_when_needed(fake_api):
    assert pipeline.ensure_data() is True
    n_calls = len(fake_api)
    assert pipeline.ensure_data() is False
    assert len(fake_api) == n_calls


def test_timestamps_are_taipei_time():
    naive_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    delta = pipeline.now_taipei() - naive_utc
    assert abs(delta - timedelta(hours=8)) < timedelta(seconds=5)
    assert pipeline.now_taipei().tzinfo is None


def test_concurrent_writers_and_readers_do_not_fail(fake_api):
    """Scheduler thread writing while several sessions read and refresh."""
    pipeline.init_db()
    errors = []

    def writer():
        try:
            for _ in range(5):
                pipeline.fetch_youbike()
                pipeline.fetch_weather()
        except Exception as e:  # pragma: no cover - failure path
            errors.append(e)

    def reader():
        try:
            for _ in range(20):
                with pipeline.db() as conn:
                    conn.execute("SELECT COUNT(*) FROM youbike_snapshot").fetchone()
                    n = conn.execute("SELECT COUNT(*) FROM weather_hourly").fetchone()[0]
                    assert n in (0, 72)          # never a half-replaced table
        except Exception as e:  # pragma: no cover - failure path
            errors.append(e)

    threads = [threading.Thread(target=writer) for _ in range(3)]
    threads += [threading.Thread(target=reader) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert errors == []
    assert count("weather_hourly") == 72


# ── Review findings ──────────────────────────────────────────────────────────

def _youbike_batch():
    with pipeline.db() as conn:
        return conn.execute("SELECT station_id, available_bikes FROM youbike_snapshot WHERE fetched_at = "
                            "(SELECT MAX(fetched_at) FROM youbike_snapshot) ORDER BY station_id").fetchall()


def test_truncated_feed_does_not_replace_a_good_snapshot(fake_api, monkeypatch):
    """Review M5: one station instead of seven is a broken feed."""
    pipeline.run_all()
    before = _youbike_batch()
    real_now = pipeline.now_taipei()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now + timedelta(minutes=5))
    full = [s for s in __import__("conftest").load_fixture("youbike_immediate.json") if isinstance(s, dict)]
    monkeypatch.setattr(pipeline, "_get_json", lambda url, params=None: full[:1])
    assert pipeline.fetch_youbike() == "stale"
    assert _youbike_batch() == before
    assert "broken feed" in pipeline.get_status()["youbike"]["detail"]
    # a batch of at least half the previous size is accepted
    monkeypatch.setattr(pipeline, "_get_json", lambda url, params=None: full[:4])
    assert pipeline.fetch_youbike() == "live"
    assert len(_youbike_batch()) == 4


def test_lasting_change_in_feed_size_is_accepted_after_a_day(fake_api, monkeypatch):
    pipeline.run_all()
    real_now = pipeline.now_taipei()
    full = [s for s in __import__("conftest").load_fixture("youbike_immediate.json") if isinstance(s, dict)]
    monkeypatch.setattr(pipeline, "_get_json", lambda url, params=None: full[:1])
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now + timedelta(hours=25))
    assert pipeline.fetch_youbike() == "live"
    assert len(_youbike_batch()) == 1


def test_renamed_feed_fields_keep_the_last_good_snapshot(fake_api, monkeypatch):
    pipeline.run_all()
    before = _youbike_batch()
    renamed = [{("qty" if k == "Quantity" else k): v for k, v in s.items()}
               for s in __import__("conftest").load_fixture("youbike_immediate.json") if isinstance(s, dict)]
    monkeypatch.setattr(pipeline, "_get_json", lambda url, params=None: renamed)
    assert pipeline.fetch_youbike() == "stale"
    assert _youbike_batch() == before


def test_two_batches_in_the_same_second_are_not_both_shown(fake_api, monkeypatch):
    """Review L2: e.g. two app processes sharing one database."""
    pipeline.init_db()
    fixed = pipeline.now_taipei()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: fixed)
    pipeline.fetch_youbike()
    pipeline.fetch_youbike()
    pipeline.fetch_aqi()
    pipeline.fetch_aqi()
    assert len(_youbike_batch()) == 7
    assert count("aqi_snapshot") == 6


def test_first_real_batch_removes_the_demo_rows(monkeypatch):
    pipeline.run_all()                           # network blocked: demo data
    assert count("youbike_snapshot") == 20
    monkeypatch.setattr(pipeline, "_get_json",
                        lambda url, params=None: __import__("conftest").load_fixture(
                            __import__("conftest").FIXTURE_FILES[url]))
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "k")
    assert pipeline.fetch_youbike() == "live" and pipeline.fetch_aqi() == "live"
    with pipeline.db() as conn:
        ids = {r[0] for r in conn.execute("SELECT station_id FROM youbike_snapshot")}
        stations = {r[0] for r in conn.execute("SELECT station FROM aqi_snapshot")}
    assert not any(i.startswith("U00") for i in ids) and len(ids) == 7
    assert "信義" not in stations and len(stations) == 6


def test_day_old_data_is_refreshed_on_start(fake_api, monkeypatch):
    """Review M2: the app was off overnight."""
    real_now = pipeline.now_taipei()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now - timedelta(hours=26))
    pipeline.run_all()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now)
    old = pipeline.get_status()["youbike"]
    assert pipeline.source_state(old)["kind"] == "stale"      # not "live" any more
    n_calls = len(fake_api)
    assert pipeline.ensure_data() is True
    assert len(fake_api) > n_calls
    assert pipeline.source_state(pipeline.get_status()["youbike"])["kind"] == "live"
    assert pipeline.ensure_data() is False


def test_day_old_data_with_the_api_down_is_stale_with_its_real_time(fake_api, api_down, monkeypatch):
    real_now = pipeline.now_taipei()
    then = real_now - timedelta(hours=26)
    monkeypatch.setattr(pipeline, "now_taipei", lambda: then)
    pipeline.run_all()
    monkeypatch.setattr(pipeline, "now_taipei", lambda: real_now)
    api_down()
    assert pipeline.ensure_data() is True
    state = pipeline.source_state(pipeline.get_status()["youbike"])
    assert state["kind"] == "stale"
    # the time the feed itself reported (one minute before the fetch), not the fetch time
    assert state["as_of"] == then.replace(microsecond=0) - timedelta(minutes=1)
    # the failed attempt is remembered, so reruns do not retry on every click
    assert pipeline.ensure_data() is False


def test_parallel_ensure_data_runs_the_pipeline_once(monkeypatch):
    """Two browser sessions opening the app at the same moment."""
    import time as _time
    from conftest import FIXTURE_FILES, load_fixture
    calls = []

    def slow(url, params=None):
        calls.append(url)
        _time.sleep(0.3)
        return load_fixture(FIXTURE_FILES[url])

    monkeypatch.setattr(pipeline, "_get_json", slow)
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "k")
    pipeline.init_db()
    barrier = threading.Barrier(2)
    results, errors = [], []

    def session():
        try:
            barrier.wait()
            results.append(pipeline.ensure_data())
        except Exception as e:  # pragma: no cover - failure path
            errors.append(e)

    threads = [threading.Thread(target=session) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert errors == []
    assert sorted(results) == [False, True]
    assert calls.count(pipeline.YOUBIKE_URL) == 1
    assert len(_youbike_batch()) == 7


def test_manual_refresh_is_skipped_right_after_a_run(fake_api):
    assert pipeline.run_all() is not None
    n_calls = len(fake_api)
    assert pipeline.run_all(force=False) is None             # the refresh button
    assert len(fake_api) == n_calls
    pipeline._last_run["finished"] -= pipeline.MIN_RUN_INTERVAL + 1
    assert pipeline.run_all(force=False) is not None
    assert len(fake_api) > n_calls


def test_slow_dripping_server_hits_the_total_time_limit():
    """Review L1: the per-read timeout never fires when a byte arrives every
    half second; the total limit must."""
    import socket
    import time as _time
    import requests

    port = []

    def serve():
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port.append(srv.getsockname()[1])
        conn, _ = srv.accept()
        conn.recv(65536)
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n[")
        end = _time.time() + 8
        try:
            while _time.time() < end:
                conn.sendall(b" ")
                _time.sleep(0.4)
        except OSError:
            pass
        finally:
            conn.close()
            srv.close()

    threading.Thread(target=serve, daemon=True).start()
    while not port:
        _time.sleep(0.01)
    started = _time.time()
    with pytest.raises(requests.Timeout):
        pipeline.get_json(f"http://127.0.0.1:{port[0]}/", timeout=(2, 2), total_timeout=1.5)
    assert _time.time() - started < 4


def test_get_json_reads_a_normal_streamed_response(monkeypatch):
    import requests
    from conftest import json_response
    monkeypatch.setattr(requests.sessions.Session, "request",
                        lambda self, method, url, **kw: json_response({"ok": [1, 2, "台北"]}))
    assert pipeline.get_json("https://example.invalid/x") == {"ok": [1, 2, "台北"]}
    monkeypatch.setattr(requests.sessions.Session, "request",
                        lambda self, method, url, **kw: json_response({"error": 1}, status=503))
    with pytest.raises(requests.HTTPError):
        pipeline.get_json("https://example.invalid/x")


def test_get_json_reports_a_plain_text_answer_readably(monkeypatch):
    """The AQI API answers 200 with a text notice when the daily quota is used up."""
    import io
    import requests

    def notice(self, method, url, **kw):
        resp = requests.Response()
        resp.status_code = 200
        resp.raw = io.BytesIO("每日呼叫API的次數已達上限".encode("utf-8"))
        return resp

    monkeypatch.setattr(requests.sessions.Session, "request", notice)
    with pytest.raises(ValueError, match="not JSON.*每日呼叫API"):
        pipeline.get_json("https://example.invalid/x")
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "k")
    monkeypatch.setattr(pipeline, "_get_json", pipeline.get_json.__wrapped__ if hasattr(pipeline.get_json, "__wrapped__")
                        else (lambda url, params=None: pipeline.get_json(url, params=params)))
    pipeline.init_db()
    assert pipeline.fetch_aqi() == "synthetic"              # labelled demo data, not a crash
    assert "not JSON" in pipeline.get_status()["aqi"]["detail"]
