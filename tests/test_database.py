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


def test_init_db_upgrades_a_database_made_by_the_old_schema():
    conn = sqlite3.connect(pipeline.DB_PATH)
    conn.execute("CREATE TABLE youbike_snapshot (id INTEGER PRIMARY KEY AUTOINCREMENT, station_id TEXT, "
                 "station_name TEXT, district TEXT, lat REAL, lng REAL, total_bikes INTEGER, "
                 "available_bikes INTEGER, available_slots INTEGER, fetched_at TEXT)")
    conn.execute("INSERT INTO youbike_snapshot (station_id, fetched_at) VALUES ('old', '2026-12-25T00:00:00')")
    conn.commit()
    conn.close()
    pipeline.init_db()
    assert count("youbike_snapshot") == 1
    assert pipeline.get_status() == {}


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

    def down(url, params=None):
        raise ConnectionError("upstream is down")
    monkeypatch.setattr(pipeline, "_get_json", down)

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
    assert pipeline.get_status()["youbike"]["mode"] == "stale"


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
    assert pipeline.fetch_mrt_data(datetime(2026, 12, 26)) == "skipped"
    assert count("mrt_monthly") == n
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
