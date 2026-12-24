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
    total, delta = transit.month_over_month(_mrt([(2026, 10, 100), (2026, 11, 60), (2026, 11, 60)]))
    assert total == 120 and delta == pytest.approx(20.0)


def test_month_over_month_across_new_year():
    # latest month is January: it must be compared with December, not "month 0"
    total, delta = transit.month_over_month(_mrt([(2026, 11, 500), (2026, 12, 200), (2027, 1, 150)]))
    assert total == 150 and delta == pytest.approx(-25.0)


def test_month_over_month_without_previous_month():
    assert transit.month_over_month(_mrt([(2027, 1, 150)])) == (150, None)
    assert transit.month_over_month(_mrt([])) == (0, None)
