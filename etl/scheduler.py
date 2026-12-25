"""
Background scheduler - refreshes the data sources every 5 minutes.

``start_scheduler()`` is called at the top of app.py, which Streamlit re-runs
on every interaction and for every browser session.  It is therefore
idempotent: at most one refresh thread per process, even when two sessions
start at the same moment.

A thread keeps running the code it was started from.  When the files of the
app are replaced while the process stays alive (a development save, or a host
that applies an update without a restart), Streamlit loads the new modules but
a running thread would go on with the old ones.  So every thread carries a
"generation": the modules it was started from and the state of the source
files at that time.  It checks both in every round and ends by itself when
they are no longer current; the next page run starts a thread from the new
code, after the old one has ended.  Two refresh threads never work at once.
"""
import glob
import os
import sys
import threading

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)


def code_stamp():
    """State of the app's source files on disk: (name, mtime, size) each."""
    stamp = []
    for path in [os.path.join(_ROOT, "app.py")] + sorted(glob.glob(os.path.join(_ROOT, "etl", "*.py"))):
        try:
            info = os.stat(path)
            stamp.append((os.path.basename(path), info.st_mtime_ns, info.st_size))
        except OSError:
            stamp.append((os.path.basename(path), None, None))
    return tuple(stamp)


# Taken before the other modules of the app are imported: a file replaced
# during the import then shows as a difference, never as "current".
CODE_STAMP = code_stamp()

from etl.pipeline import refresh_live  # noqa: E402

THREAD_NAME = "taipei-pulse-etl-scheduler"
INTERVAL_SECONDS = 300  # 5 minutes

_start_lock = threading.Lock()


def _loaded_modules():
    return {name: module for name, module in list(sys.modules.items())
            if name == "etl" or name.startswith("etl.")}


def loaded_code_is_current():
    """False when the source files changed after this module was imported."""
    return code_stamp() == CODE_STAMP


def _generation_is_current(modules, stamp):
    return stamp == code_stamp() and all(sys.modules.get(name) is module for name, module in modules.items())


def _scheduler_loop(interval, stop_event, refresh, modules=None, stamp=None, predecessors=()):
    """Run ``refresh`` every ``interval`` seconds, for as long as the code this
    thread was started from is the current code."""
    for old in predecessors:  # one writer at a time: wait until the old thread has ended
        old.join()
    while not stop_event.wait(interval):
        if modules is not None and not _generation_is_current(modules, stamp):
            print("[Scheduler] The app's code changed: this refresh thread ends; "
                  "the next page view starts a new one")
            return
        try:
            print("[Scheduler] Auto-refresh triggered")
            refresh()
        except Exception as e:  # never let the thread die
            print(f"[Scheduler] Error: {type(e).__name__}: {e}")


def _scheduler_threads():
    return [t for t in threading.enumerate() if t.name == THREAD_NAME and t.is_alive()]


def _is_current(thread):
    generation = getattr(thread, "taipei_pulse_generation", None)
    return generation is not None and _generation_is_current(*generation)


def _ask_to_stop(thread):
    """Ask a thread of other code to end.  True when it was asked.

    A thread cannot be stopped from outside; it can only be told through the
    event it waits on.  Threads started by this version keep that event as an
    attribute.  A thread left over from a version before that has it only
    among its start arguments, which ``threading`` keeps in a private
    attribute while the thread runs; if it is not found there, the thread
    stays and ``restart_needed()`` reports it.
    """
    stop = getattr(thread, "taipei_pulse_stop", None)
    if stop is None:
        try:
            events = [a for a in vars(thread).get("_args") or () if isinstance(a, threading.Event)]
        except Exception:
            events = []
        if len(events) != 1:
            return False
        stop = events[0]
        print("[Scheduler] Found a refresh thread from an older version of the app: asked it to end")
    stop.set()
    thread.taipei_pulse_stopping = True
    return True


def restart_needed():
    """True while a refresh thread of an older version is running and cannot
    be told to end.  It keeps writing with the old code, and no new thread is
    started next to it, so the app has to be restarted."""
    return any(not _is_current(t) and not getattr(t, "taipei_pulse_stopping", False)
               for t in _scheduler_threads())


_reported = set()


def start_scheduler(interval=None, refresh=None):
    """Start the refresh thread unless one of the current code is running.

    Threads of other code are asked to end, and the new thread waits for them
    before its first round.  Returns the ``threading.Event`` that stops the
    new thread, or None when no thread was started.
    """
    interval = INTERVAL_SECONDS if interval is None else interval
    refresh = refresh or refresh_live
    with _start_lock:
        threads = _scheduler_threads()
        if any(_is_current(t) for t in threads):
            return None
        for old in threads:
            if not getattr(old, "taipei_pulse_stopping", False) and not _ask_to_stop(old):
                if old.ident not in _reported:
                    _reported.add(old.ident)
                    print("[Scheduler] A refresh thread from an older version of the app is still running "
                          "and cannot be stopped. RESTART THE APP: until then no new refresh thread is "
                          "started and official ridership figures may not load.")
                return None
        if not loaded_code_is_current():
            # The files changed again and this module is already outdated:
            # the page run that loads the new code starts the thread.
            return None
        stop_event = threading.Event()
        modules, stamp = _loaded_modules(), CODE_STAMP
        t = threading.Thread(
            target=_scheduler_loop, args=(interval, stop_event, refresh, modules, stamp, tuple(threads)),
            name=THREAD_NAME, daemon=True,
        )
        t.taipei_pulse_generation = (modules, stamp)
        t.taipei_pulse_stop = stop_event
        t.start()
        print(f"[Scheduler] Background refresh started (every {interval} s)")
        return stop_event
