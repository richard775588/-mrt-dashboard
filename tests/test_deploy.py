"""The app's files are replaced while the process keeps running (deployment
check D1, D2, D3): the background thread of the old code must not go on."""
import sys
import threading
import time
import types
from datetime import datetime, timedelta

import pytest
import requests

from conftest import RIDERSHIP_FIXTURE, ridership_fixture, serve_ridership
from etl import pipeline, scheduler
from test_app_smoke import APP, DEMO, MRT_NOW, card, ok

pytest.importorskip("streamlit.testing.v1")
import streamlit as st  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

ROUND = 0.05


def threads():
    return [t for t in threading.enumerate() if t.name == scheduler.THREAD_NAME and t.is_alive()]


def wait_until(cond, timeout=5):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


@pytest.fixture(autouse=True)
def no_thread_left_behind():
    """A thread that outlived its test would write to the real data folder."""
    events = []
    st.cache_data.clear()
    yield events
    for t in threads():
        if getattr(t, "taipei_pulse_stop", None) is not None:
            t.taipei_pulse_stop.set()
    for event in events:
        event.set()
    assert wait_until(lambda: not threads())
    st.cache_data.clear()


def old_version_thread(events, refresh, stoppable=True):
    """The refresh thread as the version before this one started it: the same
    name, the loop below, and nothing that says which code it belongs to."""
    stop_event = threading.Event()
    events.append(stop_event)

    def _scheduler_loop(interval, stop_event, refresh):
        while not stop_event.wait(interval):
            try:
                refresh()
            except Exception:
                pass

    if stoppable:
        t = threading.Thread(target=_scheduler_loop, args=(ROUND, stop_event, refresh),
                             name=scheduler.THREAD_NAME, daemon=True)
    else:  # its stop event cannot be found from outside
        t = threading.Thread(target=lambda: _scheduler_loop(ROUND, stop_event, refresh),
                             name=scheduler.THREAD_NAME, daemon=True)
    t.start()
    return t


# ── a thread ends when its code is no longer the current code ────────────────

def test_thread_ends_by_itself_when_a_module_was_reloaded(monkeypatch):
    calls = []
    assert scheduler.start_scheduler(interval=ROUND, refresh=lambda: calls.append(1)) is not None
    assert wait_until(lambda: len(calls) >= 2)
    monkeypatch.setitem(sys.modules, "etl.text", types.ModuleType("etl.text"))   # what a reload does
    assert wait_until(lambda: not threads())
    seen = len(calls)
    time.sleep(ROUND * 4)
    assert len(calls) == seen


def test_thread_ends_by_itself_when_the_files_changed(monkeypatch):
    calls = []
    scheduler.start_scheduler(interval=ROUND, refresh=lambda: calls.append(1))
    assert wait_until(lambda: len(calls) >= 2)
    monkeypatch.setattr(scheduler, "code_stamp", lambda: scheduler.CODE_STAMP + (("new.py", 1, 1),))
    assert wait_until(lambda: not threads())
    assert scheduler.start_scheduler(interval=ROUND) is None    # this module is outdated itself
    assert not threads()


def test_new_thread_waits_until_the_thread_of_the_old_code_has_ended(monkeypatch):
    """Never two writers: the old thread is in the middle of a round."""
    in_round, release, order = threading.Event(), threading.Event(), []

    def old_refresh():
        in_round.set()
        release.wait(5)
        order.append("old done")

    scheduler.start_scheduler(interval=ROUND, refresh=old_refresh)
    old = threads()[0]
    assert in_round.wait(5)
    monkeypatch.setitem(sys.modules, "etl.text", types.ModuleType("etl.text"))   # the code changes
    assert scheduler.start_scheduler(interval=ROUND, refresh=lambda: order.append("new")) is not None
    assert scheduler.start_scheduler(interval=ROUND, refresh=lambda: order.append("third")) is None
    assert len(threads()) == 2 and not scheduler.restart_needed()
    time.sleep(ROUND * 4)
    assert order == []                      # the new thread has not worked yet
    release.set()
    assert wait_until(lambda: "new" in order)
    assert order[0] == "old done" and "third" not in order
    assert not old.is_alive() and len(threads()) == 1


# ── a thread left over from the version before ───────────────────────────────

def test_leftover_thread_of_an_older_version_is_ended_and_replaced(no_thread_left_behind, capsys):
    old_calls, new_calls = [], []
    old = old_version_thread(no_thread_left_behind, lambda: old_calls.append(1))
    assert wait_until(lambda: len(old_calls) >= 2)
    assert scheduler.start_scheduler(interval=ROUND, refresh=lambda: new_calls.append(1)) is not None
    assert wait_until(lambda: len(new_calls) >= 2)
    assert not old.is_alive() and len(threads()) == 1 and not scheduler.restart_needed()
    seen = len(old_calls)
    time.sleep(ROUND * 4)
    assert len(old_calls) == seen
    assert "older version" in capsys.readouterr().out


def test_leftover_thread_that_cannot_be_ended_is_reported_not_joined(no_thread_left_behind, capsys):
    old = old_version_thread(no_thread_left_behind, lambda: None, stoppable=False)
    assert scheduler.start_scheduler(interval=ROUND, refresh=lambda: None) is None
    assert scheduler.start_scheduler(interval=ROUND, refresh=lambda: None) is None
    assert threads() == [old] and scheduler.restart_needed()
    assert capsys.readouterr().out.count("RESTART THE APP") == 1          # logged once, not on every page run


# ── the reviewer's steps for D1, offline ─────────────────────────────────────

def old_code_round(counter):
    """What the version before this one does in a round: it stores YouBike
    rows without the mark for real data and never asks for ridership."""
    def refresh():
        counter.append(1)
        with pipeline.db() as conn:
            conn.execute(
                "INSERT INTO youbike_snapshot (station_id,station_name,district,lat,lng,total_bikes,"
                "available_bikes,available_slots,fetched_at) VALUES ('X1','假站','大安區',25.03,121.54,10,5,5,?)",
                (pipeline._stamp(pipeline.now_taipei() + timedelta(minutes=5)),))
    return refresh


def swapped_app(monkeypatch):
    """The page of this version, with fast background rounds."""
    new_rounds = []
    real_refresh = pipeline.refresh_live
    monkeypatch.setattr(scheduler, "INTERVAL_SECONDS", ROUND)
    monkeypatch.setattr(scheduler, "refresh_live", lambda: (new_rounds.append(1), real_refresh()))
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    return new_rounds


def test_swap_with_the_old_thread_running_new_code_becomes_the_only_writer(
        fake_api, metro_files, monkeypatch, no_thread_left_behind):
    pipeline.init_db()
    old_rounds = []
    old = old_version_thread(no_thread_left_behind, old_code_round(old_rounds))
    assert wait_until(lambda: len(old_rounds) >= 2)
    new_rounds = swapped_app(monkeypatch)

    ok(AppTest.from_file(APP, default_timeout=120).run())      # first page run after the swap
    assert wait_until(lambda: len(new_rounds) >= 2)            # two rounds later
    assert not old.is_alive() and len(threads()) == 1
    seen = len(old_rounds)
    time.sleep(ROUND * 4)
    assert len(old_rounds) == seen                             # the old code no longer writes

    st.cache_data.clear()
    at = ok(AppTest.from_file(APP, default_timeout=120).run())
    value, html = card(at, "2026年11月捷運總進站人次")
    assert value == "67.9M" and DEMO not in html
    sidebar = " ".join(c.value for c in at.sidebar.caption)
    assert "YouBike：示範資料" not in sidebar and "天氣：示範資料" not in sidebar and "捷運進站人次：示範資料" not in sidebar
    assert pipeline.source_state(pipeline.get_status()["youbike"])["kind"] == "live"
    assert not [e for e in at.error if "重新啟動" in e.value]
    assert len(metro_files) > 0


def test_swap_with_an_old_thread_that_cannot_be_ended_shows_the_restart_notice(
        fake_api, monkeypatch, no_thread_left_behind, capsys):
    """Ridership stays demo data here (the source is unreachable): the notice
    is above the numbers and next to the demo notice of the ridership tab."""
    pipeline.init_db()
    old_rounds = []
    old = old_version_thread(no_thread_left_behind, old_code_round(old_rounds), stoppable=False)
    new_rounds = swapped_app(monkeypatch)
    at = ok(AppTest.from_file(APP, default_timeout=120).run())
    time.sleep(ROUND * 4)
    assert threads() == [old] and new_rounds == []             # no second writer next to it
    notices = [e.value for e in at.error if "重新啟動" in e.value]
    assert len(notices) == 2 and "示範資料" in notices[0]
    assert DEMO in card(at, "捷運")[1]
    assert "RESTART THE APP" in capsys.readouterr().out


def test_no_restart_notice_in_normal_operation(fake_api, metro_files, monkeypatch):
    swapped_app(monkeypatch)
    at = ok(AppTest.from_file(APP, default_timeout=120).run())
    assert not at.error and len(threads()) == 1


# ── D2, D3 ───────────────────────────────────────────────────────────────────

def test_new_storage_is_recognised_for_the_first_screen(fake_api, metro_files, monkeypatch):
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    assert pipeline.first_load_pending() is True
    pipeline.run_all()
    assert pipeline.first_load_pending() is False


def test_storage_of_a_version_without_real_ridership_is_loaded_at_the_first_page_run(
        fake_api, metro_files, monkeypatch):
    """After an update the official files are not left to the next
    background round: fresh live data, demo ridership, no download ever tried."""
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    pipeline.run_all()
    with pipeline.db() as conn:
        conn.execute("DELETE FROM mrt_fetch_log")
    metro_files.clear()
    assert pipeline.ensure_data() is True and len(metro_files) > 0
    assert pipeline.ensure_data() is False


def test_first_screen_says_that_official_files_are_being_downloaded(fake_api, metro_files, monkeypatch):
    monkeypatch.setattr(scheduler, "start_scheduler", lambda *a, **k: None)
    monkeypatch.setattr(pipeline, "now_taipei", lambda: MRT_NOW)
    shown = []   # the sentence is removed when the data is there, so record it when it is written
    monkeypatch.setattr(type(st.empty()), "info", lambda self, text, *a, **k: shown.append(text))
    ok(AppTest.from_file(APP, default_timeout=120).run())
    assert any("官方統計檔" in t and "半分鐘" in t for t in shown)
    shown.clear()
    st.cache_data.clear()
    ok(AppTest.from_file(APP, default_timeout=120).run())      # data is there: no such sentence
    assert not any("半分鐘" in t for t in shown)


def test_update_button_says_until_when_ridership_downloads_are_paused(fake_api, monkeypatch):
    monkeypatch.setattr(scheduler, "start_scheduler", lambda *a, **k: None)
    now = datetime(2026, 12, 25, 9, 0)
    monkeypatch.setattr(pipeline, "now_taipei", lambda: now)

    def down(url):
        raise requests.ConnectionError("metro site is down")

    monkeypatch.setattr(pipeline, "_get_file", down)
    assert pipeline.mrt_pause_until() is None
    at = ok(AppTest.from_file(APP, default_timeout=120).run())  # the first run fails to download
    assert pipeline.mrt_pause_until() == datetime(2026, 12, 25, 9, 30)

    calls = serve_ridership(monkeypatch, {RIDERSHIP_FIXTURE: ridership_fixture()})   # the source is back
    now = datetime(2026, 12, 25, 9, 10)
    monkeypatch.setitem(pipeline._last_run, "finished", None)
    button = [b for b in at.sidebar.button if "更新所有資料" in b.label][0]
    at = ok(button.click().run())
    assert calls == []                                          # still paused
    assert any("暫停下載" in i.value and "09:30" in i.value for i in at.sidebar.info)

    now = datetime(2026, 12, 25, 9, 31)
    monkeypatch.setitem(pipeline._last_run, "finished", None)
    assert pipeline.mrt_pause_until() is None
    button = [b for b in at.sidebar.button if "更新所有資料" in b.label][0]
    at = ok(button.click().run())
    assert calls and not any("暫停下載" in i.value for i in at.sidebar.info)
