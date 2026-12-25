"""
ETL Pipeline for Taipei MRT Dashboard
Data sources:
  1. Taipei Metro station entries per month (official monthly files, see
     etl/ridership.py and fetch_mrt_data; demo data only until the first
     successful download)
  2. YouBike 2.0 real-time station data
  3. Open-Meteo weather (no API key needed)
  4. Taiwan MOENV (formerly EPA) AQI data (needs MOENV_API_KEY)

Every fetch_* function is split into a pure ``parse_*`` step (tested offline
against saved fixtures) and a store step.  A failing API never raises out of a
fetch_* function and never replaces real data with fake data: the last good
snapshot is kept, and synthetic demo data is only written when a table is
still empty.
"""

import json
import math
import os
import random
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import requests

try:
    from etl.text import clean_text
except ImportError:  # run directly as ``python etl/pipeline.py``
    import sys
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from etl.text import clean_text
from etl.ridership import MAX_ODS_BYTES, parse_ridership_ods, ridership_url

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data', 'dashboard.db')

# Taiwan has no daylight saving time, so a fixed offset is exact and avoids
# depending on the host's time zone (Streamlit Cloud runs in UTC).
TAIPEI_TZ = timezone(timedelta(hours=8), "Asia/Taipei")

HTTP_TIMEOUT = (5, 15)  # (connect, per-read) seconds
HTTP_TOTAL_TIMEOUT = 25  # seconds for a whole request, however slowly it drips
HTTP_MAX_BYTES = 20_000_000
HTTP_HEADERS = {"User-Agent": "TaipeiPulse/1.0"}

# Snapshot tables get a new batch every 5 minutes; only the latest is shown.
SNAPSHOT_RETENTION_HOURS = 24

# Page loads refresh the live sources when the last attempt is older than this
# (the scheduler normally keeps it under 5 minutes; this covers a restart).
REFRESH_MAX_AGE = timedelta(minutes=10)
# Live data whose last successful fetch is older than this is no longer "now".
STALE_AFTER = timedelta(minutes=15)
# A manual refresh is skipped when the pipeline finished this recently (seconds).
MIN_RUN_INTERVAL = 60
# A batch much smaller than the last good one is a broken feed, not news.
MIN_BATCH_RATIO = 0.5
# The weather answer must contain a reading at most this old.
WEATHER_MAX_AGE = timedelta(hours=2)
LIVE_SOURCES = ("youbike", "weather", "aqi")

YOUBIKE_URL = "https://tcgbusfs.blob.core.windows.net/dotapp/youbike/v2/youbike_immediate.json"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
WEATHER_PARAMS = {
    "latitude": 25.04, "longitude": 121.5,
    "hourly": "temperature_2m,precipitation,windspeed_10m,weathercode",
    "past_days": 2, "forecast_days": 1,
    "timezone": "Asia/Taipei",
}
AQI_URL = "https://data.moenv.gov.tw/api/v2/aqx_p_432"
AQI_API_KEY_ENV = "MOENV_API_KEY"
AQI_COUNTY = "臺北市"

# Every data row records where it came from.  Only rows marked REAL may be
# shown as real data; rows written by older code have no mark (NULL) and
# count as generated, whatever etl_status says.
REAL = "real"
GENERATED = "generated"

_TABLES = ("mrt_monthly", "youbike_snapshot", "weather_hourly", "aqi_snapshot")
_LIVE_TABLES = ("youbike_snapshot", "weather_hourly", "aqi_snapshot")
_last_run = {"finished": None, "results": None}
_RUN_LOCK = threading.RLock()  # re-entrant: ensure_data() calls run_all()


def now_taipei():
    """Current wall-clock time in Taipei as a naive datetime."""
    return datetime.now(TAIPEI_TZ).replace(tzinfo=None)


def _stamp(dt=None):
    return (dt or now_taipei()).isoformat(timespec="seconds")


def _parse_stamp(text):
    try:
        return datetime.fromisoformat(str(text))
    except (TypeError, ValueError):
        return None


# ── Database setup ────────────────────────────────────────────────────────────

def get_conn():
    """Open a new connection.

    Each caller (and so each thread) gets its own connection; ``timeout``
    makes writers wait for each other instead of failing with
    "database is locked".
    """
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


@contextmanager
def db():
    """Connection that commits on success, rolls back on error, always closes."""
    conn = get_conn()
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


_STATUS_COLUMNS = ("source", "mode", "updated_at", "detail", "last_success", "row_count")


def init_db():
    with db() as conn:
        c = conn.cursor()
        # WAL lets the dashboard read while the background scheduler writes.
        try:
            c.execute("PRAGMA journal_mode = WAL")
        except sqlite3.OperationalError:
            pass  # e.g. a filesystem without shared-memory support

        # One write transaction for the whole upgrade: a second process
        # starting at the same moment waits here and then finds it done, so
        # the one-time clean-up below can never run after real data arrived.
        c.execute("BEGIN IMMEDIATE")

        # passengers = entries (進站人次) of the station in that month.  An
        # interchange station has one row per line with the same numbers.
        c.execute('''CREATE TABLE IF NOT EXISTS mrt_monthly (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            year INTEGER, month INTEGER,
            station TEXT, line TEXT,
            passengers INTEGER,
            fetched_at TEXT,
            exits INTEGER,
            origin TEXT
        )''')

        # Which monthly ridership files were asked for, and what happened, so
        # that no file is downloaded twice and a missing one is not requested
        # again every five minutes.
        c.execute('''CREATE TABLE IF NOT EXISTS mrt_fetch_log (
            year INTEGER, month INTEGER,
            attempted_at TEXT, result TEXT, note TEXT,
            PRIMARY KEY (year, month)
        )''')

        c.execute('''CREATE TABLE IF NOT EXISTS youbike_snapshot (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            station_id TEXT, station_name TEXT,
            district TEXT, lat REAL, lng REAL,
            total_bikes INTEGER, available_bikes INTEGER,
            available_slots INTEGER,
            fetched_at TEXT
        )''')

        c.execute('''CREATE TABLE IF NOT EXISTS weather_hourly (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fetched_at TEXT,
            temperature REAL,
            precipitation REAL,
            windspeed REAL,
            weathercode INTEGER
        )''')

        c.execute('''CREATE TABLE IF NOT EXISTS aqi_snapshot (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fetched_at TEXT,
            station TEXT, district TEXT,
            aqi INTEGER, status TEXT,
            pm25 REAL, pm10 REAL
        )''')

        # One row per data source: where the data on screen came from.
        #   mode          live / stale / synthetic (see _set_status)
        #   updated_at    last attempt, successful or not
        #   last_success  last time real data was stored (NULL for generated data)
        #   row_count     size of that last real batch
        had_status = c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='etl_status'").fetchone()
        c.execute('''CREATE TABLE IF NOT EXISTS etl_status (
            source TEXT PRIMARY KEY,
            mode TEXT,
            updated_at TEXT,
            detail TEXT,
            last_success TEXT,
            row_count INTEGER
        )''')
        if not had_status:
            # A database written before origins were recorded (the code on
            # `main` mixed generated rows into these tables, and its AQI was
            # always generated).  The origin of such rows is unknown, so they
            # must not be shown as real: drop them.  They are short-lived
            # snapshots and are fetched again right away.
            for table in _LIVE_TABLES:
                c.execute(f"DELETE FROM {table}")
        else:
            cols = {r[1] for r in c.execute("PRAGMA table_info(etl_status)")}
            if "last_success" not in cols:
                c.execute("ALTER TABLE etl_status ADD COLUMN last_success TEXT")
                c.execute("UPDATE etl_status SET last_success = updated_at WHERE mode = 'live'")
            if "row_count" not in cols:
                c.execute("ALTER TABLE etl_status ADD COLUMN row_count INTEGER")

        # Tables created by older code: add the origin mark.  Existing rows
        # keep NULL (= origin unknown = treated as generated).
        for table in _TABLES:
            cols = {r[1] for r in c.execute(f"PRAGMA table_info({table})")}
            if "origin" not in cols:
                c.execute(f"ALTER TABLE {table} ADD COLUMN origin TEXT")
            if table == "mrt_monthly" and "exits" not in cols:
                c.execute("ALTER TABLE mrt_monthly ADD COLUMN exits INTEGER")

        c.execute("CREATE INDEX IF NOT EXISTS idx_youbike_fetched ON youbike_snapshot(fetched_at)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_aqi_fetched ON aqi_snapshot(fetched_at)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_weather_fetched ON weather_hourly(fetched_at)")


def _table_count(conn, table):
    # ``table`` is always one of the literals in _TABLES, never user input.
    if table not in _TABLES:
        raise ValueError(f"unknown table: {table!r}")
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def _status_row(conn, source):
    row = conn.execute(
        "SELECT source, mode, updated_at, detail, last_success, row_count "
        "FROM etl_status WHERE source = ?", (source,)).fetchone()
    return dict(zip(_STATUS_COLUMNS, row)) if row else None


def _set_status(conn, source, mode, detail="", row_count=None, as_of=None):
    """Record the outcome of a fetch attempt.

    live       real data was stored just now (sets last_success / row_count)
    stale      the API failed; rows from the last success are still shown
    synthetic  the rows are generated demo data (no last_success)

    ``as_of`` is the time the data itself is from, when the feed says so and
    it is older than now (a feed that answers but has stopped updating).
    """
    now = _stamp()
    if mode == "live":
        last_success = min(now, _stamp(as_of)) if as_of else now
    elif mode == "stale":
        prev = _status_row(conn, source) or {}
        last_success, row_count = prev.get("last_success"), prev.get("row_count")
    else:
        last_success, row_count = None, None
    conn.execute(
        "INSERT OR REPLACE INTO etl_status "
        "(source, mode, updated_at, detail, last_success, row_count) VALUES (?,?,?,?,?,?)",
        (source, mode, now, str(detail)[:300], last_success, row_count),
    )


def read_status(conn):
    rows = conn.execute(
        "SELECT source, mode, updated_at, detail, last_success, row_count FROM etl_status").fetchall()
    return {r[0]: dict(zip(_STATUS_COLUMNS[1:], r[1:])) for r in rows}


def get_status():
    """Return {source: {mode, updated_at, detail, last_success, row_count}}."""
    try:
        with db() as conn:
            return read_status(conn)
    except sqlite3.Error:
        return {}


def source_state(status_row, now=None):
    """What the page may claim about a source: {"kind", "as_of"}.

    kind is "live" (real and current), "stale" (real, but the last successful
    fetch is older than STALE_AFTER or the last attempt failed) or
    "generated".  Anything that is not positively known to be real data,
    including a missing status row, counts as generated.
    """
    if not status_row or status_row.get("mode") not in ("live", "stale"):
        return {"kind": "generated", "as_of": None}
    as_of = _parse_stamp(status_row.get("last_success"))
    if as_of is None:
        return {"kind": "generated", "as_of": None}
    fresh = status_row["mode"] == "live" and (now or now_taipei()) - as_of <= STALE_AFTER
    return {"kind": "live" if fresh else "stale", "as_of": as_of}


def _prune_snapshots(conn, table, now=None):
    if table not in ("youbike_snapshot", "aqi_snapshot"):
        raise ValueError(f"unknown snapshot table: {table!r}")
    cutoff = _stamp((now or now_taipei()) - timedelta(hours=SNAPSHOT_RETENTION_HOURS))
    conn.execute(f"DELETE FROM {table} WHERE fetched_at < ?", (cutoff,))


def _to_float(value, default=None, lo=None, hi=None):
    """float(value), or ``default`` if it is missing, not a finite number
    (NaN, Infinity) or outside [lo, hi]."""
    try:
        if value is None or value == "" or isinstance(value, bool):
            return default
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    if not math.isfinite(result):
        return default
    if (lo is not None and result < lo) or (hi is not None and result > hi):
        return default
    return result


def _to_int(value, default=None, lo=None, hi=None):
    f = _to_float(value, lo=lo, hi=hi)
    return default if f is None else int(f)


def _read_body(response, deadline, max_bytes=None):
    """Read a streamed response, enforcing a deadline for the whole body.

    ``timeout=`` in requests only limits each single read, so a server that
    sends a byte every few seconds is never timed out by it.
    """
    read1 = getattr(response.raw, "read1", None)

    def chunks():
        if read1 is None:  # old urllib3: small blocking reads
            yield from response.iter_content(1024)
            return
        while True:
            try:
                chunk = read1(65536, decode_content=True)
            except TypeError:  # a plain file object
                chunk = read1(65536)
            if not chunk:
                return
            yield chunk

    body = bytearray()
    for chunk in chunks():
        body += chunk
        if len(body) > (max_bytes or HTTP_MAX_BYTES):
            raise ValueError("response too large")
        if time.monotonic() > deadline:
            raise requests.Timeout("no complete response within the time limit")
    return bytes(body)


def get_bytes(url, params=None, headers=None, timeout=None, total_timeout=None, max_bytes=None):
    """GET a document with connect, per-read, total time and size limits.

    The request runs in a worker thread and the caller stops waiting at the
    deadline.  ``timeout=`` in requests only limits each single socket read,
    so a server that sends its headers (or body) a few bytes at a time would
    otherwise never be timed out.  An abandoned worker ends by itself when
    its socket read times out or the response is complete.
    """
    total = total_timeout or HTTP_TOTAL_TIMEOUT
    deadline = time.monotonic() + total
    box = {}

    def work():
        try:
            r = requests.get(url, params=params, headers=headers or HTTP_HEADERS,
                             timeout=timeout or HTTP_TIMEOUT, stream=True)
            try:
                r.raise_for_status()
                box["body"] = _read_body(r, deadline, max_bytes)
            finally:
                r.close()
        except BaseException as e:  # handed to the caller below
            box["error"] = e

    worker = threading.Thread(target=work, name="taipei-pulse-http", daemon=True)
    worker.start()
    worker.join(max(0.0, deadline - time.monotonic()))
    if worker.is_alive():
        raise requests.Timeout(f"no complete response within {total} s")
    if "error" in box:
        raise box["error"]
    return box["body"]


def get_json(url, params=None, headers=None, timeout=None, total_timeout=None):
    """GET a JSON document with connect, per-read and total time limits."""
    text = get_bytes(url, params, headers, timeout, total_timeout).decode("utf-8-sig", errors="replace")
    try:
        return json.loads(text)
    except ValueError:
        # e.g. a plain-text "daily quota exceeded" notice with status 200
        raise ValueError(f"response is not JSON: {clean_text(text, 80)!r}") from None


def _get_json(url, params=None):
    return get_json(url, params=params)


def _get_file(url):
    """One monthly ridership file (tests replace this)."""
    return get_bytes(url, max_bytes=MAX_ODS_BYTES)


def _safe_error(exc):
    """Error text for logs/status that can never contain the API key."""
    text = f"{type(exc).__name__}: {exc}"
    raw = os.environ.get(AQI_API_KEY_ENV) or ""
    for key in {raw, raw.strip()}:
        if key:
            text = text.replace(key, "***")
    return text


# ── ETL: MRT monthly station entries ─────────────────────────────────────────

# Line → stations, from the official station lists (TDX
# Rail/Metro/StationOfLine for TRTC and NTMC, read 2026-12-25).  Names are
# the ones the ridership files use, with the two exceptions in
# RIDERSHIP_NAME_ALIASES.  The ridership files have one column per station
# and no line column, so an interchange station is listed under every line
# that calls there and its count cannot be split between them.
MRT_STATIONS = {
    "淡水信義線": ["廣慈/奉天宮", "象山", "台北101/世貿", "信義安和", "大安", "大安森林公園",
                   "東門", "中正紀念堂", "台大醫院", "台北車站", "中山", "雙連", "民權西路",
                   "圓山", "劍潭", "士林", "芝山", "明德", "石牌", "唭哩岸", "奇岩", "北投",
                   "新北投", "復興崗", "忠義", "關渡", "竹圍", "紅樹林", "淡水"],
    "板南線": ["頂埔", "永寧", "土城", "海山", "亞東醫院", "府中", "板橋", "新埔",
               "江子翠", "龍山寺", "西門", "台北車站", "善導寺", "忠孝新生", "忠孝復興",
               "忠孝敦化", "國父紀念館", "市政府", "永春", "後山埤", "昆陽", "南港",
               "南港展覽館"],
    "中和新蘆線": ["南勢角", "景安", "永安市場", "頂溪", "古亭", "東門", "忠孝新生",
                   "松江南京", "行天宮", "中山國小", "民權西路", "大橋頭", "台北橋", "菜寮",
                   "三重", "先嗇宮", "頭前庄", "新莊", "輔大", "丹鳳", "迴龍", "三重國小",
                   "三和國中", "徐匯中學", "三民高中", "蘆洲"],
    "文湖線": ["動物園", "木柵", "萬芳社區", "萬芳醫院", "辛亥", "麟光", "六張犁",
               "科技大樓", "大安", "忠孝復興", "南京復興", "中山國中", "松山機場",
               "大直", "劍南路", "西湖", "港墘", "文德", "內湖", "大湖公園", "葫洲",
               "東湖", "南港軟體園區", "南港展覽館"],
    "松山新店線": ["新店", "新店區公所", "七張", "大坪林", "景美", "萬隆", "公館",
                   "台電大樓", "古亭", "中正紀念堂", "小南門", "西門", "北門", "中山",
                   "松江南京", "南京復興", "台北小巨蛋", "南京三民", "松山", "小碧潭"],
    "環狀線": ["大坪林", "十四張", "秀朗橋", "景平", "景安", "中和", "橋和", "中原",
               "板新", "板橋（環狀線）", "新埔民生", "頭前庄", "幸福", "新北產業園區"],
}

STATION_LINES = {}
for _line, _stations in MRT_STATIONS.items():
    for _station in _stations:
        STATION_LINES.setdefault(_station, []).append(_line)

# First month with a column in the ridership files, for stations that opened
# after MRT_START.  Before that month the station is not expected.
STATION_SINCE = {"廣慈/奉天宮": (2026, 8)}


def expected_stations(year, month):
    """Stations a ridership file for that month must contain."""
    return {s for s in STATION_LINES if STATION_SINCE.get(s, (0, 0)) <= (year, month)}

# Ridership file column → station name on the page.  Only these two differ:
# the files mark the two separate 板橋 stations with their line code
# (BL07 on 板南線, Y16 on 環狀線; they have separate gates).
RIDERSHIP_NAME_ALIASES = {
    "BL板橋": "板橋",
    "Y板橋": "板橋（環狀線）",
}

STATION_COORDS = {
    "台北車站": (25.0478, 121.5171), "西門": (25.0421, 121.5081),
    "中山": (25.0525, 121.5203), "忠孝復興": (25.0414, 121.5443),
    "忠孝敦化": (25.0408, 121.5511), "國父紀念館": (25.0401, 121.5574),
    "市政府": (25.0406, 121.5648), "台北101/世貿": (25.0333, 121.5645),
    "信義安和": (25.0320, 121.5537), "大安": (25.0329, 121.5437),
    "大安森林公園": (25.0333, 121.5362), "東門": (25.0343, 121.5271),
    "古亭": (25.0267, 121.5220), "公館": (25.0143, 121.5343),
    "南港": (25.0549, 121.6077), "南港展覽館": (25.0554, 121.6162),
    "松山": (25.0497, 121.5779), "板橋": (25.0146, 121.4644),
    "淡水": (25.1687, 121.4488), "象山": (25.0280, 121.5697),
    "士林": (25.0938, 121.5258), "北投": (25.1313, 121.4989),
    "新店": (24.9683, 121.5401), "南勢角": (24.9975, 121.5117),
}

# Only used for the generated demo rows.
MRT_BASE_VOLUME = {
    "台北車站": 180000, "忠孝復興": 95000, "西門": 88000,
    "中山": 75000, "市政府": 82000, "國父紀念館": 72000,
    "忠孝敦化": 68000, "板橋": 65000, "南港展覽館": 60000,
    "松山": 55000, "大安": 52000, "台北101/世貿": 70000,
    "信義安和": 48000, "士林": 58000, "淡水": 45000,
    "公館": 62000, "南港": 50000, "古亭": 44000,
    "東門": 46000, "大安森林公園": 43000,
}

MRT_START = (2020, 1)       # first month the page shows
MRT_MONTHS_PER_RUN = 24     # files per pipeline run while catching up (~80 KB each)
MRT_RUN_BUDGET = 45         # seconds per run spent on ridership files
MRT_PAUSE = 0.2             # seconds between two downloads
MRT_PUBLISH_DAY = 15        # the file for a month is out by this day of the next
# A file that was not usable is asked for again only after this long.
MRT_RETRY = {
    "not_published": timedelta(hours=6),   # 404: usually the newest month
    "invalid": timedelta(hours=24),        # downloaded but unreadable or failed validation
    "partial": timedelta(days=3),          # stored, but stations are missing: maybe corrected later
}
MRT_OUTAGE_PAUSE = timedelta(minutes=30)   # after a network error
MRT_MIN_MATCHED = 0.9       # share of the expected stations a file must hold complete
MRT_MAX_NOTED = 20          # unknown columns named per month in the fetch log
# Sanity limits for a month's system total.  Real values since 2020: 437,000
# (June 2021) to 2,270,000 entries per day; month-to-month factor 0.39 to 1.65.
MRT_DAILY_TOTAL_RANGE = (100_000, 8_000_000)
MRT_MAX_MONTH_RATIO = 5     # against the nearest stored month within two months
_OUTAGE_KEY = (0, 0)        # row in mrt_fetch_log that records the last outage

_MRT_INSERT = ("INSERT INTO mrt_monthly "
               "(year,month,station,line,passengers,exits,fetched_at,origin) VALUES (?,?,?,?,?,?,?,?)")


def last_completed_month(now=None):
    """(year, month) of the month before ``now`` (Taipei time)."""
    now = now or now_taipei()
    if now.month == 1:
        return now.year - 1, 12
    return now.year, now.month - 1


def _months(start, end):
    """Every (year, month) from ``start`` to ``end`` inclusive."""
    months, (year, month) = [], start
    while (year, month) <= tuple(end):
        months.append((year, month))
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return months


def expected_latest_month(now=None):
    """Newest month whose ridership file should be published by ``now``."""
    now = now or now_taipei()
    latest = last_completed_month(now)
    if now.day < MRT_PUBLISH_DAY:
        latest = last_completed_month(datetime(latest[0], latest[1], 1))
    return latest


def build_mrt_rows(end_year, end_month, fetched_at):
    """Deterministic synthetic rows for 2020-01 .. end_year-end_month."""
    rng = random.Random(42)  # local RNG: never reseeds the global generator
    rows = []
    for line, stations in MRT_STATIONS.items():
        for station in stations:
            base = MRT_BASE_VOLUME.get(station, rng.randint(15000, 45000))
            for year in range(2020, end_year + 1):
                for month in range(1, 13):
                    if year == end_year and month > end_month:
                        continue
                    seasonal = 1.0 + 0.1 * (1 if month in [3, 4, 5, 10, 11] else -0.05)
                    covid = 0.65 if year == 2021 else (0.80 if year == 2022 else 1.0)
                    noise = rng.uniform(0.92, 1.08)
                    passengers = int(base * seasonal * covid * noise)
                    rows.append((year, month, station, line, passengers, fetched_at))
    return rows


def match_station(file_name):
    """Page station name for a ridership file column, or None.

    Exact names only (plus RIDERSHIP_NAME_ALIASES).  A column that does not
    match is left out and reported, never assigned by similarity.
    """
    name = RIDERSHIP_NAME_ALIASES.get(file_name, file_name)
    return name if name in STATION_LINES else None


def ridership_rows(parsed, fetched_at):
    """(mrt_monthly rows, issues) for one parsed file.

    ``passengers`` is the month's entries.  One row per line the station is
    on, each with the station's full count.

    ``issues`` says what the stored month lacks, so that a lower total is
    never silent: {"unmatched": file columns that are no page station,
    "incomplete": stations with a missing or impossible day, "missing":
    expected stations without a column}.  Empty when the month is complete.
    A file with under MRT_MIN_MATCHED of the expected stations is refused.
    """
    year, month = parsed["year"], parsed["month"]
    rows, unmatched, seen = [], [], set()
    for name, entries in parsed["entries"].items():
        station = match_station(name)
        if station is None:
            unmatched.append(clean_text(name, 30))
            continue
        if station in seen:
            raise ValueError(f"two columns of the ridership file map to {station}")
        seen.add(station)
        for line in STATION_LINES[station]:
            rows.append((year, month, station, line,
                         entries, parsed["exits"].get(name), fetched_at, REAL))
    incomplete = set()
    for name in parsed["incomplete"]:
        station = match_station(name)
        if station is None:
            unmatched.append(clean_text(name, 30))
        else:
            incomplete.add(station)
    expected = expected_stations(year, month)
    if len(seen & expected) < len(expected) * MRT_MIN_MATCHED:
        raise ValueError(f"only {len(seen & expected)} of {len(expected)} stations are complete in the ridership file")
    issues = {
        "unmatched": sorted(set(unmatched))[:MRT_MAX_NOTED],
        "incomplete": sorted(incomplete - seen),
        "missing": sorted(expected - seen - incomplete),
    }
    return rows, {kind: names for kind, names in issues.items() if names}


def _check_ridership_total(conn, year, month, days, total):
    """Refuse a file whose system total cannot be right (all zeros, every
    value ten times too high).  The limits are wide on purpose: June 2021
    (level 3 alert) really had 13.1 million entries, 0.39 of May."""
    low, high = MRT_DAILY_TOTAL_RANGE
    if not low <= total / days <= high:
        raise ValueError(f"system total of {total:,} entries in {days} days is not plausible")
    index = year * 12 + month
    near = conn.execute(
        "SELECT year, month, SUM(p) FROM ("
        "  SELECT year, month, station, MAX(passengers) AS p FROM mrt_monthly"
        "  WHERE origin = ? AND year * 12 + month != ? AND ABS(year * 12 + month - ?) <= 2"
        "  GROUP BY year, month, station) "
        "GROUP BY year, month ORDER BY ABS(year * 12 + month - ?), year * 12 + month LIMIT 1",
        (REAL, index, index, index)).fetchone()
    if near and near[2]:
        ratio = total / near[2]
        if not 1 / MRT_MAX_MONTH_RATIO <= ratio <= MRT_MAX_MONTH_RATIO:
            raise ValueError(f"system total of {total:,} entries is {ratio:.2f} times that of "
                             f"{near[0]}-{near[1]:02d}; not plausible")


def _real_months(conn):
    return sorted({(r[0], r[1]) for r in conn.execute(
        "SELECT DISTINCT year, month FROM mrt_monthly WHERE origin = ?", (REAL,))})


def _log_fetch(conn, ym, result, note="", now=None):
    conn.execute(
        "INSERT OR REPLACE INTO mrt_fetch_log (year, month, attempted_at, result, note) VALUES (?,?,?,?,?)",
        (ym[0], ym[1], _stamp(now), result, note if result == "partial" else clean_text(note, 300)))


def _log_failure(ym, result, note, stored, now):
    """Record a file that could not be used.  For a month that is already
    stored (a retry of a partial month) only the time is updated: its rows
    and the note about what they lack stay as they are."""
    with db() as conn:
        if ym in stored:
            conn.execute("UPDATE mrt_fetch_log SET attempted_at = ? WHERE year = ? AND month = ?",
                         (_stamp(now), ym[0], ym[1]))
        else:
            _log_fetch(conn, ym, result, note, now=now)


def read_mrt_notes(conn):
    """{(year, month): issues} for the stored months that lack stations
    (see ridership_rows)."""
    notes = {}
    for year, month, note in conn.execute(
            "SELECT year, month, note FROM mrt_fetch_log WHERE result = 'partial' ORDER BY year, month"):
        try:
            issues = json.loads(note)
        except (TypeError, ValueError):
            issues = None
        if not isinstance(issues, dict):
            issues = {}
        notes[(year, month)] = {
            kind: [clean_text(n, 30) for n in issues.get(kind, []) if isinstance(n, str)]
            for kind in ("unmatched", "incomplete", "missing")}
    return notes


def mrt_pause_until(conn=None, now=None):
    """End of the pause that follows a failed ridership download, or None
    when downloads are not paused."""
    now = now or now_taipei()
    if conn is None:
        init_db()
        with db() as own:
            return mrt_pause_until(own, now)
    row = conn.execute("SELECT attempted_at FROM mrt_fetch_log WHERE year = 0 AND month = 0").fetchone()
    outage_at = _parse_stamp(row[0]) if row else None
    if outage_at is not None and timedelta(0) <= now - outage_at < MRT_OUTAGE_PAUSE:
        return outage_at + MRT_OUTAGE_PAUSE
    return None


def _ridership_never_tried(conn):
    """No download of an official file was ever attempted on this storage:
    it is new, or was last written by a version without real ridership."""
    return conn.execute("SELECT COUNT(*) FROM mrt_fetch_log").fetchone()[0] == 0


def first_load_pending():
    """True when the next run downloads the official ridership files for the
    first time (about half a minute) before the page can be shown."""
    init_db()
    with db() as conn:
        return _ridership_never_tried(conn)


def _ridership_todo(conn, now):
    """Months to download now, newest first: wanted and either not stored or
    stored with stations missing, and not asked for recently (MRT_RETRY).
    Empty during the pause after an outage."""
    have = set(_real_months(conn))
    log = {(r[0], r[1]): (_parse_stamp(r[2]), r[3]) for r in conn.execute(
        "SELECT year, month, attempted_at, result FROM mrt_fetch_log")}
    if mrt_pause_until(conn, now) is not None:
        return []
    todo = []
    for ym in reversed(_months(MRT_START, last_completed_month(now))):
        at, result = log.get(ym, (None, None))
        if ym in have and result != "partial":
            continue
        wait = MRT_RETRY.get(result)
        if at is not None and wait is not None and timedelta(0) <= now - at < wait:
            continue
        todo.append(ym)
    return todo


def _finish_mrt(conn, now, problem=""):
    """Set the status for what is in the table now; seed demo rows if there
    is no real month at all.  Returns the mode."""
    months = _real_months(conn)
    if months:
        _delete_unreal(conn, "mrt_monthly")  # never real and generated side by side
        n_rows = conn.execute("SELECT COUNT(*) FROM mrt_monthly").fetchone()[0]
        detail = f"{len(months)} months, {months[0][0]}-{months[0][1]:02d} to {months[-1][0]}-{months[-1][1]:02d}"
        mode = "stale" if problem else "live"
        _set_status(conn, "mrt", mode, f"{detail}; {problem}" if problem else detail, row_count=n_rows)
        return mode
    end_year, end_month = last_completed_month(now)
    latest = conn.execute("SELECT MAX(year*100+month) FROM mrt_monthly").fetchone()[0] or 0
    if latest < end_year * 100 + end_month:
        # Delete + insert in one transaction, so readers never see an empty table.
        conn.execute("DELETE FROM mrt_monthly")
        conn.executemany(
            "INSERT INTO mrt_monthly (year,month,station,line,passengers,fetched_at,origin) "
            "VALUES (?,?,?,?,?,?,?)",
            _with_origin(build_mrt_rows(end_year, end_month, _stamp(now)), GENERATED))
    _set_status(conn, "mrt", "synthetic", problem or "no ridership file loaded yet; demo data")
    return "synthetic"


def _load_ridership_month(ym, data, stored, now):
    """Validate and store one downloaded file.  Returns True when stored;
    otherwise the reason is recorded and the month is retried later."""
    year, month = ym
    try:
        parsed = parse_ridership_ods(data, year, month)
        rows, issues = ridership_rows(parsed, _stamp(now))
        total = sum({row[2]: row[4] for row in rows}.values())  # each station once
        with db() as conn:
            _check_ridership_total(conn, year, month, parsed["days"], total)
    except sqlite3.Error:
        raise
    except Exception as e:
        # ValueError: failed validation.  Anything else: a file this code
        # cannot read at all.  Either way it is this one file that is bad;
        # the other months must still load.
        reason = str(e) if isinstance(e, ValueError) else f"{type(e).__name__}: {e}"
        _log_failure(ym, "invalid", reason, stored, now)
        print(f"[MRT] {year}-{month:02d} rejected: {clean_text(reason, 120)}")
        return False
    with db() as conn:
        conn.execute("DELETE FROM mrt_monthly WHERE year = ? AND month = ?", (year, month))
        conn.executemany(_MRT_INSERT, rows)
        if issues:
            _log_fetch(conn, ym, "partial", json.dumps(issues, ensure_ascii=False), now=now)
        else:
            _log_fetch(conn, ym, "ok", now=now)
        conn.execute("DELETE FROM mrt_fetch_log WHERE year = 0 AND month = 0")
        _finish_mrt(conn, now)  # same transaction: also removes every demo row
    return True


def fetch_mrt_data(now=None, max_months=None):
    """Load the official monthly station ridership files that are missing.

    Each month is downloaded once and kept; a run fetches at most
    ``max_months`` files, newest first, so a new database is filled over a
    few runs.  A month whose file is missing, unreadable or fails validation
    is left out (and shown as a gap), and retried later; it never stops the
    other months.  A month stored without some of its stations is marked
    "partial", listed on the page and downloaded again later in case the
    file was corrected.  If nothing real has ever been loaded, labelled demo
    rows are generated; they are removed as soon as the first real month is
    stored.  Whatever happens, the status is settled at the end.  Returns the
    resulting mode ("live", "stale" or "synthetic").
    """
    now = now or now_taipei()
    limit = MRT_MONTHS_PER_RUN if max_months is None else max_months
    problem, loaded = "", 0
    try:
        with db() as conn:
            todo = _ridership_todo(conn, now)[:limit]
            stored = set(_real_months(conn))
        started = time.monotonic()
        for index, (year, month) in enumerate(todo):
            if time.monotonic() - started > MRT_RUN_BUDGET:
                break
            if index:
                time.sleep(MRT_PAUSE)
            try:
                data = _get_file(ridership_url(year, month))
            except Exception as e:
                response = getattr(e, "response", None)
                if isinstance(e, requests.HTTPError) and getattr(response, "status_code", None) == 404:
                    _log_failure((year, month), "not_published", "", stored, now)
                    continue
                problem = f"download failed: {_safe_error(e)}"
                with db() as conn:
                    _log_fetch(conn, _OUTAGE_KEY, "error", problem, now=now)
                break  # the site is unreachable: do not try the other months now
            if _load_ridership_month((year, month), data, stored, now):
                loaded += 1
    except Exception as e:  # e.g. the database is busy: still settle the status below
        problem = problem or f"ridership loading stopped: {_safe_error(e)}"

    with db() as conn:
        if not problem:
            outage = conn.execute(
                "SELECT attempted_at, note FROM mrt_fetch_log WHERE year = 0 AND month = 0").fetchone()
            if outage:  # still inside the pause after an earlier failure
                problem = outage[1] or "download failed"
        mode = _finish_mrt(conn, now, problem)
    print(f"[MRT] {loaded} month file(s) loaded; mode {mode}" + (f" ({problem})" if problem else ""))
    return mode


def mrt_state(status_row, months, now=None):
    """What the page may claim about the ridership rows on screen.

    ``months`` are the (year, month) pairs of the rows that carry the REAL
    mark.  kind is "generated" unless the status also says the data is real;
    "live" when the newest month that should be published is there, else
    "stale".  as_of is the newest month, missing the gaps since MRT_START.
    """
    months = sorted(set(months))
    if not months or not status_row or status_row.get("mode") not in ("live", "stale"):
        return {"kind": "generated", "as_of": None, "months": [], "missing": []}
    have = set(months)
    current = months[-1] >= expected_latest_month(now)
    return {
        "kind": "live" if current else "stale",
        "as_of": months[-1],
        "months": months,
        "missing": [m for m in _months(MRT_START, months[-1]) if m not in have],
    }


# ── ETL: YouBike real-time ────────────────────────────────────────────────────

_YOUBIKE_INSERT = """INSERT INTO youbike_snapshot
    (station_id,station_name,district,lat,lng,total_bikes,available_bikes,available_slots,fetched_at,origin)
    VALUES (?,?,?,?,?,?,?,?,?,?)"""


def _first(record, *keys):
    for key in keys:
        if key in record:
            return record[key]
    return None


def parse_youbike(payload, fetched_at):
    """Turn the YouBike 2.0 feed into youbike_snapshot rows.

    A record is skipped (never guessed) when it is out of service
    (``act`` == "0"), has no id, has coordinates outside Taiwan, or when any
    of its three counts is missing or not a sane number.  A renamed count
    field therefore yields no rows and the fetch fails, instead of storing
    every station with 0 bikes.
    """
    if isinstance(payload, dict):
        payload = payload.get("data") or payload.get("retVal") or []
        if isinstance(payload, dict):
            payload = list(payload.values())
    if not isinstance(payload, list):
        raise ValueError("unexpected YouBike payload")

    rows = []
    for s in payload:
        if not isinstance(s, dict):
            continue
        if str(s.get("act", "1")) == "0":
            continue
        sno = clean_text(s.get("sno"), 40)
        lat = _to_float(_first(s, "latitude", "lat"), lo=20.0, hi=27.0)
        lng = _to_float(_first(s, "longitude", "lng"), lo=118.0, hi=123.0)
        total = _to_int(_first(s, "Quantity", "total", "tot"), lo=0, hi=10000)
        avail = _to_int(_first(s, "available_rent_bikes", "sbi"), lo=0, hi=10000)
        slots = _to_int(_first(s, "available_return_bikes", "bemp"), lo=0, hi=10000)
        if not sno or None in (lat, lng, total, avail, slots):
            continue
        rows.append((
            sno, clean_text(str(s.get("sna") or "").replace("YouBike2.0_", "")),
            clean_text(s.get("sarea"), 20), lat, lng,
            total, avail, slots,
            fetched_at,
        ))
    if not rows:
        raise ValueError("YouBike payload contained no usable stations")
    return rows


def _check_batch_size(conn, source, n_rows, now=None):
    """Refuse a batch far smaller than the last real one (truncated feed).

    Gives up after a day so a real, lasting change in the feed is accepted.
    """
    prev = _status_row(conn, source)
    if not prev or prev["mode"] not in ("live", "stale") or not prev["row_count"]:
        return
    last = _parse_stamp(prev["last_success"])
    if last is None or (now or now_taipei()) - last > timedelta(hours=24):
        return
    if n_rows < prev["row_count"] * MIN_BATCH_RATIO:
        raise ValueError(
            f"batch of {n_rows} rows is under {int(MIN_BATCH_RATIO * 100)}% of the "
            f"previous {prev['row_count']}; treated as a broken feed")


def _with_origin(rows, origin):
    return [tuple(row) + (origin,) for row in rows]


def _delete_unreal(conn, table):
    """Remove rows that are generated or of unknown origin (written by the
    code on `main`, which has no origin column)."""
    if table not in _TABLES:
        raise ValueError(f"unknown table: {table!r}")
    conn.execute(f"DELETE FROM {table} WHERE origin IS NOT ?", (REAL,))


def _shows_real_rows(conn, source, table):
    """True when the rows the page would show for ``source`` are known to
    be real: the status says so AND the newest rows carry the REAL mark."""
    if table not in _TABLES:
        raise ValueError(f"unknown table: {table!r}")
    status = _status_row(conn, source)
    if not (status and status["mode"] in ("live", "stale") and status["last_success"]):
        return False
    if table == "weather_hourly":  # replaced as a whole on every fetch
        marks = conn.execute(f"SELECT DISTINCT origin FROM {table}").fetchall()
    else:
        marks = conn.execute(
            f"SELECT DISTINCT origin FROM {table} "
            f"WHERE fetched_at = (SELECT MAX(fetched_at) FROM {table})").fetchall()
    return bool(marks) and all(m[0] == REAL for m in marks)


def _store_snapshot(source, table, insert_sql, rows, fetched_at, unit, as_of=None):
    """Store one real batch for a snapshot table, or raise to keep the old one."""
    with db() as conn:
        _check_batch_size(conn, source, len(rows))
        # Whatever else is in the table is generated or of unknown origin.
        _delete_unreal(conn, table)
        # Another process may have stored a batch in this very second.
        conn.execute(f"DELETE FROM {table} WHERE fetched_at = ?", (fetched_at,))
        conn.executemany(insert_sql, _with_origin(rows, REAL))
        _prune_snapshots(conn, table)
        _set_status(conn, source, "live", f"{len(rows)} {unit}", row_count=len(rows), as_of=as_of)


def youbike_data_time(payload):
    """Median ``updateTime`` of the feed's records (Taipei time), or None.

    The feed can keep answering with the same old numbers; the time of the
    request then says nothing about how old the numbers are.  The median,
    not the newest: one fresh record must not make a frozen feed look live.
    """
    if isinstance(payload, dict):
        payload = payload.get("data") or payload.get("retVal") or []
        if isinstance(payload, dict):
            payload = list(payload.values())
    stamps = []
    for record in payload if isinstance(payload, list) else []:
        if not isinstance(record, dict):
            continue
        stamp = _parse_stamp(str(_first(record, "updateTime", "mday") or "").strip().replace("/", "-"))
        if stamp is not None and stamp.tzinfo is None:
            stamps.append(stamp)
    stamps.sort()
    return stamps[(len(stamps) - 1) // 2] if stamps else None


def fetch_youbike():
    """Fetch YouBike 2.0 real-time data from Taipei open data."""
    fetched_at = _stamp()
    try:
        payload = _get_json(YOUBIKE_URL)
        rows = parse_youbike(payload, fetched_at)
        _store_snapshot("youbike", "youbike_snapshot", _YOUBIKE_INSERT, rows, fetched_at, "stations",
                        as_of=youbike_data_time(payload))
    except Exception as e:
        return _fallback("youbike", "youbike_snapshot", e,
                         lambda: synthetic_youbike_rows(fetched_at), _YOUBIKE_INSERT)
    print(f"[YouBike] Inserted {len(rows)} stations.")
    return "live"


def _fallback(source, table, exc, make_rows, insert_sql):
    """An API failed: keep the last real data, or seed demo data if none.

    Rows are only ever called "stale" (= real, from an earlier fetch) when the
    status table says they came from a successful fetch.  Rows with no
    recorded origin are labelled as generated.
    """
    msg = _safe_error(exc)
    with db() as conn:
        if _shows_real_rows(conn, source, table):
            mode = "stale"
        else:
            if _table_count(conn, table) == 0:
                conn.executemany(insert_sql, _with_origin(make_rows(), GENERATED))
            mode = "synthetic"
        _set_status(conn, source, mode, msg)
    print(f"[{source}] API failed ({msg}); "
          f"{'keeping last data' if mode == 'stale' else 'using synthetic data'}.")
    return mode


def synthetic_youbike_rows(fetched_at):
    rng = random.Random(int(time.time()) // 300)  # changes every 5 min for realism

    youbike_stations = [
        ("U0001", "捷運市政府站(1號出口)", "信義區", 25.0406, 121.5648, 40),
        ("U0002", "捷運國父紀念館站(2號出口)", "大安區", 25.0401, 121.5574, 34),
        ("U0003", "捷運忠孝復興站(1號出口)", "大安區", 25.0414, 121.5443, 28),
        ("U0004", "捷運台北101/世貿站(3號出口)", "信義區", 25.0333, 121.5645, 45),
        ("U0005", "捷運西門站(1號出口)", "萬華區", 25.0421, 121.5081, 30),
        ("U0006", "大安森林公園東側", "大安區", 25.0295, 121.5358, 25),
        ("U0007", "捷運公館站(2號出口)", "中正區", 25.0143, 121.5343, 32),
        ("U0008", "捷運中山站(2號出口)", "中山區", 25.0525, 121.5203, 28),
        ("U0009", "台北101觀光客服中心", "信義區", 25.0340, 121.5654, 20),
        ("U0010", "松山文創園區", "信義區", 25.0476, 121.5596, 24),
        ("U0011", "捷運南港展覽館站", "南港區", 25.0554, 121.6162, 36),
        ("U0012", "捷運士林站(1號出口)", "士林區", 25.0938, 121.5258, 30),
        ("U0013", "捷運板橋站", "板橋區", 25.0146, 121.4644, 40),
        ("U0014", "捷運古亭站(3號出口)", "中正區", 25.0267, 121.5220, 26),
        ("U0015", "台灣大學正門", "大安區", 25.0174, 121.5399, 35),
        ("U0016", "捷運松山站", "信義區", 25.0497, 121.5779, 28),
        ("U0017", "捷運東門站(5號出口)", "大安區", 25.0343, 121.5271, 22),
        ("U0018", "捷運大安站(2號出口)", "大安區", 25.0329, 121.5437, 30),
        ("U0019", "花博公園圓山站", "中山區", 25.0720, 121.5220, 20),
        ("U0020", "信義威秀廣場", "信義區", 25.0363, 121.5659, 18),
    ]

    rows = []
    for sid, name, district, lat, lng, total in youbike_stations:
        avail = rng.randint(0, total)
        rows.append((sid, name, district, lat, lng, total, avail, total - avail, fetched_at))
    return rows


# ── ETL: Weather ──────────────────────────────────────────────────────────────

_WEATHER_INSERT = ("INSERT INTO weather_hourly "
                   "(fetched_at,temperature,precipitation,windspeed,weathercode,origin) VALUES (?,?,?,?,?,?)")


def parse_weather(payload):
    """Turn an Open-Meteo hourly response into weather_hourly rows.

    The ``fetched_at`` column holds the hour the reading is *for* (Taipei
    local time).  The response includes forecast hours for the rest of today.
    Hours without a plausible temperature or rainfall are skipped, not filled
    in; wind and weather code are optional.
    """
    hourly = payload["hourly"]
    times = hourly["time"]
    temps = hourly["temperature_2m"]
    precips = hourly["precipitation"]
    winds = hourly["windspeed_10m"]
    codes = hourly["weathercode"]
    if not (len(times) == len(temps) == len(precips) == len(winds) == len(codes)):
        raise ValueError("Open-Meteo hourly arrays differ in length")

    rows = []
    for t, temp, precip, wind, code in zip(times, temps, precips, winds, codes):
        temp = _to_float(temp, lo=-60.0, hi=60.0)
        precip = _to_float(precip, lo=0.0, hi=2000.0)
        if _parse_stamp(t) is None or temp is None or precip is None:
            continue
        rows.append((str(t), temp, precip, _to_float(wind, lo=0.0, hi=500.0), _to_int(code, lo=0, hi=200)))
    if not rows:
        raise ValueError("Open-Meteo response contained no usable hours")
    return rows


def _check_recent_weather(rows, now=None):
    """Refuse an answer without a reading for the last two hours: the page
    would show an old hour as "current" and call it live."""
    now = now or now_taipei()
    times = [_parse_stamp(row[0]) for row in rows]
    if not any(t is not None and timedelta(0) <= now - t <= WEATHER_MAX_AGE for t in times):
        raise ValueError("weather response has no reading for the last two hours")


def fetch_weather():
    """Fetch Taipei hourly weather from Open-Meteo (past 2 days + forecast)."""
    try:
        rows = parse_weather(_get_json(WEATHER_URL, params=WEATHER_PARAMS))
        _check_recent_weather(rows)
        with db() as conn:
            _check_batch_size(conn, "weather", len(rows))
            # Replace in one transaction so we don't accumulate duplicates and
            # readers never see an empty table.
            conn.execute("DELETE FROM weather_hourly")
            conn.executemany(_WEATHER_INSERT, _with_origin(rows, REAL))
            _set_status(conn, "weather", "live", f"{len(rows)} hours", row_count=len(rows))
    except Exception as e:
        return _fallback("weather", "weather_hourly", e, synthetic_weather_rows, _WEATHER_INSERT)
    print(f"[Weather] Inserted {len(rows)} hourly rows.")
    return "live"


def synthetic_weather_rows(now=None):
    rng = random.Random(int(time.time()) // 3600)
    now = (now or now_taipei()).replace(minute=0, second=0, microsecond=0)
    rows = []
    for h in range(48):
        t = now - timedelta(hours=47 - h)
        rows.append((
            t.isoformat(timespec="minutes"),
            round(rng.uniform(22, 34), 1),
            round(rng.uniform(0, 5), 1),
            round(rng.uniform(2, 20), 1), 1
        ))
    return rows


def current_weather_index(times, now=None):
    """Index of the latest reading that is not in the future.

    ``times`` are ISO strings in Taipei local time.  Because the table also
    holds forecast hours, "the newest row" is tonight's forecast, not the
    current weather.  Returns None for an empty sequence.
    """
    now_s = (now or now_taipei()).isoformat(timespec="minutes")
    times = [str(t) for t in times]
    if not times:
        return None
    past = [i for i, t in enumerate(times) if t[:16] <= now_s]
    if past:
        return max(past, key=lambda i: times[i])
    return min(range(len(times)), key=lambda i: times[i])


# ── ETL: AQI ─────────────────────────────────────────────────────────────────

_AQI_INSERT = ("INSERT INTO aqi_snapshot "
               "(fetched_at,station,district,aqi,status,pm25,pm10,origin) VALUES (?,?,?,?,?,?,?,?)")

_AQI_DEMO_STATIONS = [
    ("中山", "中山區", 65, 18.5, 32.1),
    ("松山", "松山區", 48, 12.2, 25.4),
    ("大同", "大同區", 72, 22.1, 38.7),
    ("萬華", "萬華區", 85, 28.3, 45.2),
    ("信義", "信義區", 42, 10.5, 22.8),
    ("士林", "士林區", 55, 15.8, 29.3),
    ("北投", "北投區", 38, 9.2, 18.5),
    ("內湖", "內湖區", 51, 14.1, 27.6),
    ("南港", "南港區", 60, 17.3, 31.4),
    ("木柵", "文山區", 44, 11.8, 23.5),
]


def parse_aqi(payload, fetched_at, county=AQI_COUNTY):
    """Turn a MOENV aqx_p_432 response into aqi_snapshot rows for one county.

    The API returns either a bare list or ``{"records": [...]}``.  Stations
    whose AQI is missing (maintenance) or implausible are skipped rather than
    counted as 0; a missing PM reading is stored as NULL, not as 0.
    """
    records = payload.get("records", []) if isinstance(payload, dict) else payload
    if not isinstance(records, list):
        raise ValueError("unexpected AQI payload")

    rows = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        if county and rec.get("county") != county:
            continue
        aqi = _to_int(rec.get("aqi"), lo=0, hi=1000)
        name = clean_text(rec.get("sitename"), 20)
        if aqi is None or not name:
            continue
        rows.append((
            fetched_at,
            name, clean_text(rec.get("county"), 20),
            aqi, clean_text(rec.get("status"), 20),
            _to_float(rec.get("pm2.5"), lo=0.0, hi=5000.0), _to_float(rec.get("pm10"), lo=0.0, hi=5000.0),
        ))
    if not rows:
        raise ValueError(f"AQI payload contained no usable stations for {county}")
    return rows


def synthetic_aqi_rows(fetched_at, now=None):
    rng = random.Random(int(time.time()) // 3600)
    hour = (now or now_taipei()).hour
    # AQI peaks during rush hours
    rush_factor = 1.3 if (7 <= hour <= 9 or 17 <= hour <= 20) else 1.0
    rows = []
    for station, district, base_aqi, base_pm25, base_pm10 in _AQI_DEMO_STATIONS:
        noise = rng.uniform(0.85, 1.15)
        aqi = int(base_aqi * rush_factor * noise)
        pm25 = round(base_pm25 * rush_factor * noise, 1)
        pm10 = round(base_pm10 * rush_factor * noise, 1)
        status = "良好" if aqi < 50 else ("普通" if aqi < 100 else "對敏感族群不健康")
        rows.append((fetched_at, station, district, aqi, status, pm25, pm10))
    return rows


def fetch_aqi():
    """Fetch Taipei AQI from Taiwan MOENV open data.

    The API key is read from the MOENV_API_KEY environment variable (free
    registration at https://data.moenv.gov.tw).  Without it, demo data is used.
    """
    fetched_at = _stamp()
    try:
        api_key = os.environ.get(AQI_API_KEY_ENV, "").strip()
        if not api_key:
            raise RuntimeError(f"{AQI_API_KEY_ENV} is not set")
        payload = _get_json(AQI_URL, params={"api_key": api_key, "limit": 1000, "format": "JSON"})
        rows = parse_aqi(payload, fetched_at)
        _store_snapshot("aqi", "aqi_snapshot", _AQI_INSERT, rows, fetched_at, "stations")
    except Exception as e:
        return _fallback("aqi", "aqi_snapshot", e,
                         lambda: synthetic_aqi_rows(fetched_at), _AQI_INSERT)
    print(f"[AQI] Inserted {len(rows)} stations.")
    return "live"


# ── Run all ETL ───────────────────────────────────────────────────────────────

LIVE_STEPS = (("youbike", fetch_youbike), ("weather", fetch_weather), ("aqi", fetch_aqi))


def run_steps(steps):
    """Run each step; one failing step never stops the others."""
    results = {}
    for name, step in steps:
        try:
            results[name] = step()
        except Exception as e:
            results[name] = "error"
            print(f"[ETL] {name} failed: {_safe_error(e)}")
    return results


def _run(steps):
    init_db()
    results = run_steps(steps)
    _last_run["finished"] = time.monotonic()
    _last_run["results"] = results
    return results


def run_all(force=True):
    """Run the whole pipeline.  Serialised: concurrent callers (several
    browser sessions, the scheduler) wait instead of running it twice at once.

    With ``force=False`` (the refresh button, which any visitor can press) the
    run is skipped and None returned when one finished under a minute ago.
    """
    with _RUN_LOCK:
        finished = _last_run["finished"]
        if not force and finished is not None and time.monotonic() - finished < MIN_RUN_INTERVAL:
            return None
        print(f"[ETL] Running at {now_taipei().strftime('%Y-%m-%d %H:%M:%S')} (Taipei)")
        results = _run((("mrt", fetch_mrt_data),) + LIVE_STEPS)
        print(f"[ETL] Done: {results}")
        return results


def refresh_live():
    """Refresh the frequently changing sources (used by the scheduler)."""
    with _RUN_LOCK:
        return _run((("mrt", fetch_mrt_data),) + LIVE_STEPS)


def _needs_run(now=None):
    """True when a table is empty or the last attempt for a live source is
    older than REFRESH_MAX_AGE (e.g. the app was off overnight)."""
    now = now or now_taipei()
    with db() as conn:
        if any(_table_count(conn, t) == 0 for t in _TABLES) or _ridership_never_tried(conn):
            return True
        status = read_status(conn)
    for source in LIVE_SOURCES:
        attempted = _parse_stamp(status.get(source, {}).get("updated_at"))
        if attempted is None or now - attempted > REFRESH_MAX_AGE:
            return True
    return False


def ensure_data():
    """Create the schema and run the pipeline when data is missing or old.

    Cheap when data is current, so it is safe to call on every Streamlit
    rerun.  Returns True when the pipeline was run.
    """
    init_db()
    if not _needs_run():
        return False
    with _RUN_LOCK:
        # Another session may have refreshed while we waited for the lock.
        if not _needs_run():
            return False
        run_all()
    return True


if __name__ == "__main__":
    run_all()
