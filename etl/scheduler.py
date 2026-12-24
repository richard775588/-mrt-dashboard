"""
Background scheduler - refreshes the live data sources every 5 minutes.

``start_scheduler()`` is called at the top of app.py, which Streamlit re-runs
on every interaction and for every browser session.  It must therefore be
idempotent: at most one refresh thread per process, even when two sessions
start at the same moment or Streamlit reloads this module after an edit
(which resets module globals, so the check looks at live threads instead).
"""
import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from etl.pipeline import refresh_live  # noqa: E402

THREAD_NAME = "taipei-pulse-etl-scheduler"
INTERVAL_SECONDS = 300  # 5 minutes

_start_lock = threading.Lock()


def _scheduler_loop(interval, stop_event, refresh):
    """Run ETL for live data sources every ``interval`` seconds."""
    while not stop_event.wait(interval):
        try:
            print("[Scheduler] Auto-refresh triggered")
            refresh()
        except Exception as e:  # never let the thread die
            print(f"[Scheduler] Error: {type(e).__name__}: {e}")


def _running_thread():
    for t in threading.enumerate():
        if t.name == THREAD_NAME and t.is_alive():
            return t
    return None


def start_scheduler(interval=INTERVAL_SECONDS, refresh=refresh_live):
    """Start the refresh thread unless one is already running.

    Returns the ``threading.Event`` that stops the new thread, or None when a
    scheduler was already running.
    """
    with _start_lock:
        if _running_thread() is not None:
            return None
        stop_event = threading.Event()
        t = threading.Thread(
            target=_scheduler_loop, args=(interval, stop_event, refresh),
            name=THREAD_NAME, daemon=True,
        )
        t.start()
        print(f"[Scheduler] Background refresh started (every {interval} s)")
        return stop_event
