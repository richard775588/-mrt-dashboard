"""
ETL Pipeline for Taipei MRT Dashboard
Data sources:
  1. Taipei MRT passenger data (synthetic demo data, see fetch_mrt_data)
  2. YouBike 2.0 real-time station data
  3. Open-Meteo weather (no API key needed)
  4. Taiwan MOENV (formerly EPA) AQI data (needs MOENV_API_KEY)

Every fetch_* function is split into a pure ``parse_*`` step (tested offline
against saved fixtures) and a store step.  A failing API never raises out of a
fetch_* function and never replaces real data with fake data: the last good
snapshot is kept, and synthetic demo data is only written when a table is
still empty.
"""

import os
import random
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import requests

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data', 'dashboard.db')

# Taiwan has no daylight saving time, so a fixed offset is exact and avoids
# depending on the host's time zone (Streamlit Cloud runs in UTC).
TAIPEI_TZ = timezone(timedelta(hours=8), "Asia/Taipei")

HTTP_TIMEOUT = (5, 15)  # (connect, read) seconds
HTTP_HEADERS = {"User-Agent": "TaipeiPulse/1.0"}

# Snapshot tables get a new batch every 5 minutes; only the latest is shown.
SNAPSHOT_RETENTION_HOURS = 24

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

_TABLES = ("mrt_monthly", "youbike_snapshot", "weather_hourly", "aqi_snapshot")
_RUN_LOCK = threading.RLock()  # re-entrant: ensure_data() calls run_all()


def now_taipei():
    """Current wall-clock time in Taipei as a naive datetime."""
    return datetime.now(TAIPEI_TZ).replace(tzinfo=None)


def _stamp(dt=None):
    return (dt or now_taipei()).isoformat(timespec="seconds")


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


def init_db():
    with db() as conn:
        c = conn.cursor()
        # WAL lets the dashboard read while the background scheduler writes.
        try:
            c.execute("PRAGMA journal_mode = WAL")
        except sqlite3.OperationalError:
            pass  # e.g. a filesystem without shared-memory support

        c.execute('''CREATE TABLE IF NOT EXISTS mrt_monthly (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            year INTEGER, month INTEGER,
            station TEXT, line TEXT,
            passengers INTEGER,
            fetched_at TEXT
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
        c.execute('''CREATE TABLE IF NOT EXISTS etl_status (
            source TEXT PRIMARY KEY,
            mode TEXT,
            updated_at TEXT,
            detail TEXT
        )''')

        c.execute("CREATE INDEX IF NOT EXISTS idx_youbike_fetched ON youbike_snapshot(fetched_at)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_aqi_fetched ON aqi_snapshot(fetched_at)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_weather_fetched ON weather_hourly(fetched_at)")


def _table_count(conn, table):
    # ``table`` is always one of the literals in _TABLES, never user input.
    if table not in _TABLES:
        raise ValueError(f"unknown table: {table!r}")
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def _set_status(conn, source, mode, detail=""):
    """mode is 'live' (fresh API data), 'stale' (API failed, last good data
    kept) or 'synthetic' (demo data)."""
    conn.execute(
        "INSERT OR REPLACE INTO etl_status (source, mode, updated_at, detail) VALUES (?,?,?,?)",
        (source, mode, _stamp(), str(detail)[:300]),
    )


def get_status():
    """Return {source: {"mode", "updated_at", "detail"}}; empty if unavailable."""
    try:
        with db() as conn:
            rows = conn.execute("SELECT source, mode, updated_at, detail FROM etl_status").fetchall()
    except sqlite3.Error:
        return {}
    return {s: {"mode": m, "updated_at": u, "detail": d} for s, m, u, d in rows}


def _prune_snapshots(conn, table, now=None):
    if table not in ("youbike_snapshot", "aqi_snapshot"):
        raise ValueError(f"unknown snapshot table: {table!r}")
    cutoff = _stamp((now or now_taipei()) - timedelta(hours=SNAPSHOT_RETENTION_HOURS))
    conn.execute(f"DELETE FROM {table} WHERE fetched_at < ?", (cutoff,))


def _to_float(value, default=None):
    try:
        if value is None or value == "":
            return default
        result = float(value)
    except (TypeError, ValueError):
        return default
    return default if result != result else result  # NaN


def _to_int(value, default=None):
    f = _to_float(value)
    return default if f is None else int(f)


def _get_json(url, params=None):
    r = requests.get(url, params=params, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    return r.json()


def _safe_error(exc):
    """Error text for logs/status that can never contain the API key."""
    text = f"{type(exc).__name__}: {exc}"
    key = os.environ.get(AQI_API_KEY_ENV)
    if key:
        text = text.replace(key, "***")
    return text


# ── ETL: MRT monthly passenger data ──────────────────────────────────────────

MRT_STATIONS = {
    # Line → list of stations (simplified subset for demo)
    "淡水信義線": ["象山", "大安森林公園", "大安", "信義安和", "台北101/世貿", "市政府",
                   "國父紀念館", "忠孝敦化", "忠孝復興", "忠孝新生", "善導寺", "台北車站",
                   "中山", "雙連", "民權西路", "圓山", "劍潭", "士林", "芝山", "明德",
                   "石牌", "唭哩岸", "奇岩", "北投", "新北投", "復興崗", "忠義", "關渡",
                   "竹圍", "紅樹林", "淡水"],
    "板南線": ["頂埔", "土城", "永寧", "海山", "亞東醫院", "府中", "板橋", "新埔",
               "江子翠", "龍山寺", "西門", "台北車站", "善導寺", "忠孝新生", "忠孝復興",
               "忠孝敦化", "國父紀念館", "市政府", "永春", "後山埤", "昆陽", "南港",
               "南港展覽館"],
    "中和新蘆線": ["迴龍", "丹鳳", "輔大", "新莊", "頭前庄", "先嗇宮", "三重國小",
                   "三和國中", "徐匯中學", "台北橋", "菜寮", "三重", "大橋頭", "民權西路",
                   "中山國小", "行天宮", "松江南京", "忠孝新生", "東門", "古亭", "景安",
                   "中和", "南勢角"],
    "文湖線": ["動物園", "木柵", "萬芳社區", "萬芳醫院", "辛亥", "麟光", "六張犁",
               "科技大樓", "大安", "忠孝復興", "南京復興", "中山國中", "松山機場",
               "大直", "劍南路", "西湖", "港墘", "文德", "內湖", "大湖公園", "葫洲",
               "東湖", "元山", "新湖", "南港軟體園區", "南港展覽館"],
    "松山新店線": ["松山", "南京三民", "台北小巨蛋", "南京復興", "松江南京", "中山",
                   "北門", "西門", "小南門", "中正紀念堂", "古亭", "台電大樓", "公館",
                   "萬隆", "景美", "大坪林", "七張", "新店區公所", "新店", "小碧潭"],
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

MRT_BASE_VOLUME = {
    "台北車站": 180000, "忠孝復興": 95000, "西門": 88000,
    "中山": 75000, "市政府": 82000, "國父紀念館": 72000,
    "忠孝敦化": 68000, "板橋": 65000, "南港展覽館": 60000,
    "松山": 55000, "大安": 52000, "台北101/世貿": 70000,
    "信義安和": 48000, "士林": 58000, "淡水": 45000,
    "公館": 62000, "南港": 50000, "古亭": 44000,
    "東門": 46000, "大安森林公園": 43000,
}


def last_completed_month(now=None):
    """(year, month) of the month before ``now`` (Taipei time)."""
    now = now or now_taipei()
    if now.month == 1:
        return now.year - 1, 12
    return now.year, now.month - 1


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


def fetch_mrt_data(now=None):
    """
    Generate realistic synthetic MRT passenger data based on known patterns.
    In production, replace with:
      requests.get('https://data.metro.taipei/...')
    """
    now = now or now_taipei()
    end_year, end_month = last_completed_month(now)

    with db() as conn:
        latest = conn.execute("SELECT MAX(year*100+month) FROM mrt_monthly").fetchone()[0] or 0
        if latest >= end_year * 100 + end_month:
            print("[MRT] Data already up-to-date, skipping.")
            return "skipped"

        rows = build_mrt_rows(end_year, end_month, _stamp(now))
        # Delete + insert in one transaction, so readers never see an empty table.
        conn.execute("DELETE FROM mrt_monthly")
        conn.executemany(
            "INSERT INTO mrt_monthly (year,month,station,line,passengers,fetched_at) VALUES (?,?,?,?,?,?)",
            rows
        )
        _set_status(conn, "mrt", "synthetic", "demo data")
    print(f"[MRT] Inserted {len(rows)} rows (up to {end_year}-{end_month:02d}).")
    return "synthetic"


# ── ETL: YouBike real-time ────────────────────────────────────────────────────

_YOUBIKE_INSERT = """INSERT INTO youbike_snapshot
    (station_id,station_name,district,lat,lng,total_bikes,available_bikes,available_slots,fetched_at)
    VALUES (?,?,?,?,?,?,?,?,?)"""


def parse_youbike(payload, fetched_at):
    """Turn the YouBike 2.0 feed into youbike_snapshot rows.

    Malformed records and stations that are out of service (``act`` == "0")
    are skipped instead of failing the whole batch.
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
        lat = _to_float(s.get("latitude", s.get("lat")))
        lng = _to_float(s.get("longitude", s.get("lng")))
        if not s.get("sno") or lat is None or lng is None or (lat == 0 and lng == 0):
            continue
        total = _to_int(s.get("Quantity", s.get("total", s.get("tot"))), 0)
        avail = _to_int(s.get("available_rent_bikes", s.get("sbi")), 0)
        slots = _to_int(s.get("available_return_bikes", s.get("bemp")), 0)
        rows.append((
            str(s["sno"]), str(s.get("sna") or "").replace("YouBike2.0_", ""),
            str(s.get("sarea") or ""), lat, lng,
            max(total, 0), max(avail, 0), max(slots, 0),
            fetched_at,
        ))
    if not rows:
        raise ValueError("YouBike payload contained no usable stations")
    return rows


def fetch_youbike():
    """Fetch YouBike 2.0 real-time data from Taipei open data."""
    fetched_at = _stamp()
    try:
        rows = parse_youbike(_get_json(YOUBIKE_URL), fetched_at)
    except Exception as e:
        return _fallback("youbike", "youbike_snapshot", e,
                         lambda: synthetic_youbike_rows(fetched_at), _YOUBIKE_INSERT)

    with db() as conn:
        conn.executemany(_YOUBIKE_INSERT, rows)
        _prune_snapshots(conn, "youbike_snapshot")
        _set_status(conn, "youbike", "live", f"{len(rows)} stations")
    print(f"[YouBike] Inserted {len(rows)} stations.")
    return "live"


def _fallback(source, table, exc, make_rows, insert_sql):
    """An API failed: keep the last good data, or seed demo data if none."""
    msg = _safe_error(exc)
    with db() as conn:
        if _table_count(conn, table) > 0:
            current = conn.execute(
                "SELECT mode FROM etl_status WHERE source = ?", (source,)).fetchone()
            # Do not relabel demo data as stale real data.
            mode = "synthetic" if current and current[0] == "synthetic" else "stale"
            _set_status(conn, source, mode, msg)
        else:
            conn.executemany(insert_sql, make_rows())
            _set_status(conn, source, "synthetic", msg)
            mode = "synthetic"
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
                   "(fetched_at,temperature,precipitation,windspeed,weathercode) VALUES (?,?,?,?,?)")


def parse_weather(payload):
    """Turn an Open-Meteo hourly response into weather_hourly rows.

    The ``fetched_at`` column holds the hour the reading is *for* (Taipei
    local time).  The response includes forecast hours for the rest of today.
    Hours without a temperature are skipped.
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
        temp = _to_float(temp)
        if not t or temp is None:
            continue
        rows.append((str(t), temp, _to_float(precip, 0.0), _to_float(wind, 0.0), _to_int(code, 0)))
    if not rows:
        raise ValueError("Open-Meteo response contained no usable hours")
    return rows


def fetch_weather():
    """Fetch Taipei hourly weather from Open-Meteo (past 2 days + forecast)."""
    try:
        rows = parse_weather(_get_json(WEATHER_URL, params=WEATHER_PARAMS))
    except Exception as e:
        return _fallback("weather", "weather_hourly", e, synthetic_weather_rows, _WEATHER_INSERT)

    with db() as conn:
        # Replace in one transaction so we don't accumulate duplicates and
        # readers never see an empty table.
        conn.execute("DELETE FROM weather_hourly")
        conn.executemany(_WEATHER_INSERT, rows)
        _set_status(conn, "weather", "live", f"{len(rows)} hours")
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
               "(fetched_at,station,district,aqi,status,pm25,pm10) VALUES (?,?,?,?,?,?,?)")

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
    whose AQI is missing (maintenance) are skipped rather than counted as 0.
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
        aqi = _to_int(rec.get("aqi"))
        if aqi is None or not rec.get("sitename"):
            continue
        rows.append((
            fetched_at,
            str(rec["sitename"]), str(rec.get("county") or ""),
            aqi, str(rec.get("status") or ""),
            _to_float(rec.get("pm2.5"), 0.0), _to_float(rec.get("pm10"), 0.0),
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
    except Exception as e:
        return _fallback("aqi", "aqi_snapshot", e,
                         lambda: synthetic_aqi_rows(fetched_at), _AQI_INSERT)

    with db() as conn:
        conn.executemany(_AQI_INSERT, rows)
        _prune_snapshots(conn, "aqi_snapshot")
        _set_status(conn, "aqi", "live", f"{len(rows)} stations")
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


def run_all():
    """Run the whole pipeline.  Serialised: concurrent callers (several
    browser sessions, the scheduler) wait instead of running it twice at once."""
    with _RUN_LOCK:
        print(f"[ETL] Running at {now_taipei().strftime('%Y-%m-%d %H:%M:%S')} (Taipei)")
        init_db()
        results = run_steps((("mrt", fetch_mrt_data),) + LIVE_STEPS)
        print(f"[ETL] Done: {results}")
        return results


def refresh_live():
    """Refresh the frequently changing sources (used by the scheduler)."""
    with _RUN_LOCK:
        init_db()
        return run_steps((("mrt", fetch_mrt_data),) + LIVE_STEPS)


def ensure_data():
    """Create the schema and, if any table is still empty, run the pipeline.

    Cheap when data exists, so it is safe to call on every Streamlit rerun.
    Returns True when the pipeline was run.
    """
    init_db()

    def missing():
        with db() as conn:
            return [t for t in _TABLES if _table_count(conn, t) == 0]

    if not missing():
        return False
    with _RUN_LOCK:
        # Another session may have filled the tables while we waited.
        if not missing():
            return False
        run_all()
    return True


if __name__ == "__main__":
    run_all()
