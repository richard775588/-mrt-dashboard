"""
Taipei Pulse 台北脈動
Taipei Urban Mobility Dashboard
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import numpy as np
import os
import sys
from contextlib import closing

# Add parent path for imports
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
# The files of the app can be replaced while the process keeps running (a
# host applying an update).  Streamlit reloads the modules it watches, but it
# only starts watching them after the first page run has finished, so this
# script can meet modules that were loaded from the previous files: names are
# missing, or old code runs next to the new page.  In that case they are
# dropped and imported again, once.
for _attempt in (1, 2):
    try:
        from etl.pipeline import (
            run_all, ensure_data, get_conn, get_json, read_status, source_state, now_taipei,
            current_weather_index, mrt_state, read_mrt_notes, mrt_pause_until, first_load_pending,
            STATION_COORDS, HTTP_HEADERS, REAL,
        )
        from etl.ridership import RIDERSHIP_ATTRIBUTION, RIDERSHIP_PAGE
        from etl.scheduler import start_scheduler, restart_needed, loaded_code_is_current
        from etl.text import clean_text, esc
        from etl.transit import (
            haversine, nearest_bus_stop, next_buses, month_over_month,
            nearest_aqi_station, parse_geocode,
            station_months, yearly_totals, yearly_growth, youbike_station_for,
        )
        if loaded_code_is_current() or _attempt == 2:
            break
    except ImportError:
        if _attempt == 2:
            raise
    for _name in [n for n in sys.modules if n == "etl" or n.startswith("etl.")]:
        del sys.modules[_name]

# Start background refresh scheduler. Streamlit re-runs this script on every
# interaction; start_scheduler() is idempotent (one thread per process) and
# replaces a thread that was started from earlier code.
start_scheduler()
# A refresh thread of an older version that cannot be told to end: it keeps
# writing with the old code until the process is restarted.
RESTART_NEEDED = restart_needed()


def restart_note():
    """Shown above the numbers and next to the ridership demo notice."""
    if RESTART_NEEDED:
        st.error("⚠️ 本站的程式剛更新，但舊版的背景更新程式還在執行，所以新版無法載入官方資料。"
                 "**需要重新啟動本應用程式**，才能顯示台北捷運的官方統計；在那之前，頁面上部分數字會標示為「示範資料」。"
                 "（管理者：請在主機的管理選單重新啟動 app。）")

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Taipei Pulse 台北脈動",
    page_icon="🚇",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Custom CSS ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
  /* Main background */
  .stApp { background-color: #0f1117; color: #e8eaf0; }

  /* Cards */
  .metric-card {
    background: linear-gradient(135deg, #1a1d2e 0%, #16192a 100%);
    border: 1px solid #2a2d3e;
    border-radius: 12px;
    padding: 20px 24px;
    margin-bottom: 12px;
    text-align: center;
  }
  .metric-value { font-size: 2rem; font-weight: 700; color: #7c9ef5; }
  .metric-label { font-size: 0.85rem; color: #8b8fa8; margin-top: 4px; }
  .metric-delta { font-size: 0.8rem; margin-top: 4px; }
  .delta-up { color: #4ade80; }
  .delta-down { color: #f87171; }

  /* Section headers */
  .section-header {
    font-size: 1.1rem; font-weight: 600;
    color: #c5cae9; margin: 24px 0 12px 0;
    border-left: 3px solid #5c7cfa;
    padding-left: 12px;
  }

  /* Status badges */
  .badge { display: inline-block; padding: 2px 10px; border-radius: 20px; font-size: 0.75rem; font-weight: 600; }
  .badge-green  { background: #1a3a2a; color: #4ade80; }
  .badge-yellow { background: #3a3010; color: #fbbf24; }
  .badge-red    { background: #3a1a1a; color: #f87171; }

  /* Sidebar */
  section[data-testid="stSidebar"] { background: #12141f; }

  /* Tabs */
  .stTabs [data-baseweb="tab-list"] { background: #1a1d2e; border-radius: 10px; padding: 4px; display: flex; justify-content: center; }
  .stTabs [data-baseweb="tab"] { color: #8b8fa8; flex: 1; text-align: center; justify-content: center; }
  .stTabs [aria-selected="true"] { color: #7c9ef5 !important; background: #252840 !important; border-radius: 8px; }

  /* Last updated */
  .last-updated { font-size: 0.75rem; color: #555870; text-align: right; margin-top: -10px; }
</style>
""", unsafe_allow_html=True)


# ── Data loading ──────────────────────────────────────────────────────────────

def _load(sql, source, text_cols=(), extra=None):
    """Rows of one source plus that source's status row.

    Both are read in one transaction and cached as one value, so the label
    shown next to the numbers ("demo data", "data from 01:40") always describes
    the rows that are actually on screen, also while the cache is older than
    the database.
    """
    with closing(get_conn()) as conn:
        conn.execute("BEGIN")
        df = pd.read_sql(sql, conn)
        status = read_status(conn).get(source)
        more = extra(conn) if extra else None
    # Every row says where it came from.  Rows without the "real" mark (demo
    # rows, or rows written by older code that had no such mark) are never
    # credited to the real source, whatever the status table says.
    if "origin" not in df.columns or not (df["origin"] == REAL).all():
        status = None
    for col in text_cols:  # names come from third parties: see etl/text.py
        df[col] = df[col].map(clean_text)
    return (df, status, more) if extra else (df, status)


@st.cache_data(ttl=300)  # refresh every 5 minutes
def load_mrt_monthly():
    """Rows, status and the months stored without some of their stations."""
    return _load("SELECT * FROM mrt_monthly", "mrt", extra=read_mrt_notes)


@st.cache_data(ttl=300)
def load_youbike_latest():
    return _load("""
        SELECT * FROM youbike_snapshot
        WHERE fetched_at = (SELECT MAX(fetched_at) FROM youbike_snapshot)
    """, "youbike", ("station_name", "district"))


@st.cache_data(ttl=300)
def load_weather_latest():
    return _load("SELECT * FROM weather_hourly ORDER BY fetched_at DESC LIMIT 48", "weather")


@st.cache_data(ttl=300)
def load_aqi_latest():
    return _load("""
        SELECT * FROM aqi_snapshot
        WHERE fetched_at = (SELECT MAX(fetched_at) FROM aqi_snapshot)
    """, "aqi", ("station", "district", "status"))


def _clear_data_caches():
    load_mrt_monthly.clear()
    load_youbike_latest.clear()
    load_weather_latest.clear()
    load_aqi_latest.clear()


# ── On-demand lookups for the trip-advice tab ────────────────────────────────
# Cached so that Streamlit reruns (every button click) do not hit the public
# APIs again. Failures raise and are NOT cached; callers handle them.

_HTTP_TIMEOUT = (4, 8)


def _http_json(url, params, headers=HTTP_HEADERS):
    return get_json(url, params=params, headers=headers, timeout=_HTTP_TIMEOUT, total_timeout=12)


@st.cache_data(ttl=300, show_spinner=False, max_entries=500)
def fetch_local_weather(lat, lng):
    """(temperature °C, precipitation mm) right now at a location."""
    cur = _http_json("https://api.open-meteo.com/v1/forecast", {
        "latitude": lat, "longitude": lng,
        "current": "temperature_2m,precipitation,weathercode",
        "timezone": "Asia/Taipei",
    })["current"]
    return float(cur["temperature_2m"]), float(cur["precipitation"])


@st.cache_data(ttl=86400, show_spinner=False, max_entries=500)
def geocode(query):
    """Nominatim search: (lat, lng, name), or None when nothing was found.

    Cached because its usage policy requires it.  A malformed answer raises
    (parse_geocode), so it is reported as an outage and never cached.
    """
    return parse_geocode(_http_json("https://nominatim.openstreetmap.org/search", {
        "q": query + " 台北", "format": "json", "limit": 1, "countrycodes": "tw",
    }))


@st.cache_data(ttl=60, show_spinner=False, max_entries=500)
def lookup_nearby_bus(lat, lng):
    """Nearest bus stop within 400 m and its next arrivals, or None."""
    base = "https://tdx.transportdata.tw/api/basic/v2/Bus"
    # TDX answers key-less requests only for browser user agents (small daily
    # quota), as the app has always relied on. For real traffic, register a
    # TDX client id/secret and send a bearer token instead.
    ua = {"User-Agent": "Mozilla/5.0"}
    stops = _http_json(f"{base}/Stop/City/Taipei", {
        "$spatialFilter": f"nearby({lat:.5f}, {lng:.5f}, 400)",
        "$select": "StopUID,StopName,StopPosition", "$top": 30, "$format": "JSON",
    }, headers=ua)
    stop = nearest_bus_stop(stops, lat, lng)
    if stop is None:
        return None
    # stop["uid"] is validated by nearest_bus_stop before use in the filter.
    etas = _http_json(f"{base}/EstimatedTimeOfArrival/City/Taipei", {
        "$filter": f"StopUID eq '{stop['uid']}'", "$format": "JSON",
    }, headers=ua)
    stop["buses"] = next_buses(etas)
    return stop


# ── Plotly theme ──────────────────────────────────────────────────────────────
PLOTLY_LAYOUT = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(26,29,46,0.6)",
    font=dict(color="#c5cae9", size=12),
    margin=dict(l=16, r=16, t=32, b=16),
    xaxis=dict(gridcolor="#2a2d3e", linecolor="#2a2d3e"),
    yaxis=dict(gridcolor="#2a2d3e", linecolor="#2a2d3e"),
)
COLOR_LINE = {
    "淡水信義線": "#E3224E",
    "板南線":     "#0070BD",
    "中和新蘆線": "#F5A700",
    "文湖線":     "#C48B20",
    "松山新店線": "#008659",
    "環狀線":     "#FFDB00",
}


# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("## 🚇 Taipei Pulse 台北脈動")
    st.markdown("---")

    st.markdown("### ⚙️ Settings")
    selected_lines = st.multiselect(
        "捷運路線篩選",
        options=list(COLOR_LINE.keys()),
        default=list(COLOR_LINE.keys()),
    )

    _max_year = now_taipei().year
    year_range = st.slider("年份範圍", 2020, _max_year, (2020, _max_year))

    st.markdown("---")

    if st.button("🔄 更新所有資料", width="stretch"):
        try:
            with st.spinner("ETL Pipeline 執行中..."):
                _results = run_all(force=False)
            _clear_data_caches()
            if _results is None:
                st.info("資料在 1 分鐘內剛更新過，請稍後再試。")
            elif "error" in _results.values():
                st.warning("部分資料更新失敗，已保留先前資料。")
            else:
                st.success("資料更新完成！")
            _pause = mrt_pause_until()
            if _pause is not None:
                st.info(f"捷運官方統計檔上次下載失敗，目前暫停下載，{_pause:%H:%M}（台北時間）之後才會再試；"
                        "在那之前按這個按鈕不會重新下載捷運資料。")
        except Exception as _e:
            st.error(f"資料更新失敗：{type(_e).__name__}")

    st.markdown("---")
    _sources_box = st.container()  # filled once the origin of the data is known


# ── Ensure data exists ────────────────────────────────────────────────────────
try:
    _first_load = st.empty()
    if first_load_pending():
        _first_load.info("⏳ 首次啟動：正在下載台北捷運的官方統計檔，大約需要半分鐘，完成後頁面會自動顯示。")
    with st.spinner("🔄 檢查資料庫..."):
        if ensure_data():
            _clear_data_caches()
    _first_load.empty()

    # Load data (each loader returns the rows together with their origin)
    df_mrt, _st_mrt, _mrt_notes = load_mrt_monthly()
    df_youbike, _st_youbike = load_youbike_latest()
    df_weather, _st_weather = load_weather_latest()
    df_aqi, _st_aqi = load_aqi_latest()
except Exception as _e:
    st.error(f"無法讀取資料庫（{type(_e).__name__}）。請稍後重新整理頁面。")
    st.stop()

# ── Where do the numbers come from? ──────────────────────────────────────────
# Rule for the whole page: generated numbers are never shown or credited as
# real data.  Every panel names its sources via tag()/T()/section(), which add
# a visible note whenever a source is generated ("示範資料") or real but no
# longer current ("非即時").  A source without a status row counts as generated.
SOURCE_LABELS = {"mrt": "捷運進站人次", "youbike": "YouBike", "weather": "天氣", "aqi": "AQI"}
_NOW = now_taipei()
SRC = {
    # Real only when the rows carry the "real" mark and the status agrees;
    # as_of is the newest month loaded, not a clock time.
    "mrt": mrt_state(_st_mrt, zip(df_mrt["year"], df_mrt["month"]) if _st_mrt else (), _NOW),
    "youbike": source_state(_st_youbike, _NOW),
    "weather": source_state(_st_weather, _NOW),
    "aqi": source_state(_st_aqi, _NOW),
}


# Months in the selected years whose official file lacked stations: their
# totals are too low, and every ridership number that includes them says so.
MRT_PARTIAL = {ym: issues for ym, issues in (_mrt_notes or {}).items()
               if SRC["mrt"]["kind"] != "generated" and year_range[0] <= ym[0] <= year_range[1]}


def origin_text(source):
    """'' for current real data, otherwise what the user must be told."""
    state = SRC[source]
    if state["kind"] == "generated":
        return "示範資料"
    if source == "mrt":
        notes = []
        if state["kind"] == "stale":
            notes.append(f"非最新，資料至 {state['as_of'][0]}年{state['as_of'][1]}月")
        if MRT_PARTIAL:
            notes.append(f"{len(MRT_PARTIAL)} 個月份缺部分車站")
        return "；".join(notes)
    if state["kind"] == "stale":
        return f"非即時，{state['as_of']:%m/%d %H:%M} 的資料"
    return ""


def _origin_notes(sources):
    notes = [(SOURCE_LABELS[src], origin_text(src)) for src in sources]
    notes = [(label, text) for label, text in notes if text]
    if len(sources) == 1:
        return [text for _, text in notes]
    return [f"{label}：{text}" for label, text in notes]


def tag(*sources):
    """Inline HTML badge naming every source that is not current real data."""
    notes = _origin_notes(sources)
    return f"<span class='badge badge-yellow'>⚠️ {'；'.join(notes)}</span>" if notes else ""


def T(title, *sources):
    """Chart title with the same note in plain text."""
    notes = _origin_notes(sources)
    return f"{title}（{'；'.join(notes)}）" if notes else title


def circular_line_note():
    """Shown wherever 環狀線 numbers are compared over time."""
    if SRC["mrt"]["kind"] != "generated" and "環狀線" in selected_lines:
        st.caption("⚠️ 環狀線：官方檔案自 2023 年 5 月起沒有環狀線各站的出站人次，進站人次也比先前月份大幅減少；"
                   "中原、板新、橋和三站在 2024 年 5 月至 11 月為 0（據報導，2024 年 4 月 3 日地震後該區段停駛，同年 12 月恢復）。"
                   "本頁照官方檔案顯示，該線 2023 年 5 月以後的數字可能不完整，請勿與之前的月份或年度直接比較"
                   "（包含年增率與各路線月均圖）。")


def partial_months_note():
    """Names the months stored without some stations, and the stations."""
    if not MRT_PARTIAL:
        return
    kinds = (("incomplete", "部分日期缺值"), ("missing", "檔案中沒有這一站"), ("unmatched", "本頁未列的車站"))
    lines = []
    for (year, month), issues in sorted(MRT_PARTIAL.items()):
        parts = [f"{label}：{'、'.join(esc(n) for n in issues[kind])}" for kind, label in kinds if issues.get(kind)]
        lines.append(f"- {year}年{month}月　" + "；".join(parts))
    st.warning("以下月份的官方檔案缺少部分車站的資料。這些車站**沒有計入**該月的數字，所以該月的合計與相關圖表**偏低**；"
               "本頁不以估計值填補，之後會重新下載檢查官方是否已更正。\n\n" + "\n".join(lines))


def section(text, *sources):
    st.markdown(f"<div class='section-header'>{text} {tag(*sources)}</div>", unsafe_allow_html=True)


# The ridership source is only credited when its numbers are on screen.
if SRC["mrt"]["kind"] == "generated":
    _mrt_source = "捷運進站人次：**示範用模擬資料**（程式產生，非台北捷運的真實統計；尚未成功下載官方統計檔）"
else:
    _mrt_source = (f"捷運進站人次：{RIDERSHIP_ATTRIBUTION}"
                   f"（每月公布，資料至 {SRC['mrt']['as_of'][0]}年{SRC['mrt']['as_of'][1]}月）")
_sources_box.markdown(f"""
**資料來源**
- 🚇 {_mrt_source}
- 🚲 YouBike 2.0 即時 API
- 🌤️ Open-Meteo 氣象 API
- 🌬️ 環境部 AQI API（未設定金鑰時為示範資料）

API 無法連線且尚無資料時，會以示範資料代替，並在數字旁標示。

**自動刷新**：每 5 分鐘（捷運統計每月更新）
""")

_notes = []
for _src, _label in SOURCE_LABELS.items():
    if SRC[_src]["kind"] == "generated":
        _notes.append(f"{_label}：示範資料")
    elif _src == "mrt" and origin_text(_src):
        _notes.append(f"{_label}：{origin_text(_src)}")
    elif SRC[_src]["kind"] == "stale":
        _notes.append(f"{_label}：非即時，顯示上次資料（{SRC[_src]['as_of']:%m/%d %H:%M}）")
if _notes:
    st.sidebar.caption("⚠️ " + "；".join(_notes))

# Filter by selected lines and years
df_mrt_f = df_mrt[
    (df_mrt["line"].isin(selected_lines)) &
    (df_mrt["year"] >= year_range[0]) &
    (df_mrt["year"] <= year_range[1])
]
# The same selection with every station counted once (an interchange station
# has one row per line): the basis of every total.
df_mrt_s = station_months(df_mrt_f)

# ── Header ────────────────────────────────────────────────────────────────────
def _source_time(source):
    state = SRC[source]
    if state["kind"] == "generated":
        return f"{SOURCE_LABELS[source]} 示範資料"
    if source == "mrt":  # monthly data: say which month, not a clock time
        return f"{SOURCE_LABELS[source]} {state['as_of'][0]}年{state['as_of'][1]}月"
    return f"{SOURCE_LABELS[source]} {state['as_of']:%m/%d %H:%M}"


st.markdown("""
<div style='text-align:center; padding: 8px 0 4px 0;'>
  <div style='font-size:2.4rem; font-weight:800; color:#e8eaf6;'>🚇 Taipei Pulse 台北脈動</div>
  <div style='font-size:1rem; color:#8b8fa8; margin-top:4px;'>整合捷運客流 · YouBike · 天氣 · 空品的城市脈動儀表板</div>
  <div style='font-size:0.75rem; color:#8b8fa8; margin-top:6px;'>資料時間（台北）：{}</div>
</div>
""".format(" · ".join(_source_time(_s) for _s in ("youbike", "weather", "aqi", "mrt"))), unsafe_allow_html=True)

st.markdown("---")
restart_note()

# ── KPI Row ───────────────────────────────────────────────────────────────────
k1, k2, k3, k4, k5 = st.columns(5)

# Total passengers in the last month of the selection
# (previous month is looked up across the year boundary; None = not available)
total_pass, delta_pass, _latest_month = month_over_month(df_mrt_s)
# "Total" only when every line is selected; otherwise it is a selection.
_all_lines = set(selected_lines) == set(COLOR_LINE)
_scope = "捷運總進站人次" if _all_lines else "所選路線進站人次"
if total_pass is None:
    _pass_value, _pass_label = "—", "捷運總進站人次（所選範圍無資料）"
else:
    _pass_value = f"{total_pass/1e6:.1f}M"
    _pass_label = f"{_latest_month[0]}年{_latest_month[1]}月{_scope}"
if delta_pass is None:
    _delta_html = "<div class='metric-delta'>— vs 上月</div>"
else:
    _delta_html = (
        f"<div class='metric-delta {'delta-up' if delta_pass >= 0 else 'delta-down'}'>"
        f"{'▲' if delta_pass >= 0 else '▼'} {abs(delta_pass):.1f}% vs 上月</div>"
    )

with k1:
    st.markdown(f"""
    <div class='metric-card'>
      <div class='metric-value'>{_pass_value}</div>
      <div class='metric-label'>{_pass_label} {tag("mrt")}</div>
      {_delta_html}
    </div>
    """, unsafe_allow_html=True)

# YouBike availability
if not df_youbike.empty:
    total_bikes = int(df_youbike["available_bikes"].sum())
    total_slots = int(df_youbike["available_slots"].sum())
    _bikes_value = f"{total_bikes}"
    _bikes_rate = f"可用率 {total_bikes / (total_bikes + total_slots) * 100:.0f}%" if (total_bikes + total_slots) > 0 else "可用率 —"
else:
    _bikes_value, _bikes_rate = "—", "無資料"

with k2:
    st.markdown(f"""
    <div class='metric-card'>
      <div class='metric-value'>{_bikes_value}</div>
      <div class='metric-label'>YouBike 可借車輛 {tag("youbike")}</div>
      <div class='metric-delta delta-up'>{_bikes_rate}</div>
    </div>
    """, unsafe_allow_html=True)

# Weather
# The table also holds forecast hours for the rest of today, so pick the
# latest hour that is not in the future (Taipei time), not simply the last row.
# No reading means "—": the page never invents a temperature.
if not df_weather.empty:
    latest_w = df_weather.iloc[current_weather_index(df_weather["fetched_at"])]
    temp, precip = float(latest_w["temperature"]), float(latest_w["precipitation"])
    _temp_value = f"{temp:.0f}°C"
    _rain_html = (f"<div class='metric-delta {'delta-down' if precip > 0 else 'delta-up'}'>"
                  f"{'🌧️' if precip > 0 else '☀️'} 降雨 {precip:.1f} mm</div>")
else:
    _temp_value, _rain_html = "—", "<div class='metric-delta'>無資料</div>"

with k3:
    st.markdown(f"""
    <div class='metric-card'>
      <div class='metric-value'>{_temp_value}</div>
      <div class='metric-label'>台北當前氣溫 {tag("weather")}</div>
      {_rain_html}
    </div>
    """, unsafe_allow_html=True)

# AQI
if not df_aqi.empty:
    avg_aqi = df_aqi["aqi"].mean()
    _aqi_value = f"{avg_aqi:.0f}"
    aqi_status = "良好" if avg_aqi < 50 else ("普通" if avg_aqi < 100 else "不健康")
    badge_cls = "badge-green" if avg_aqi < 50 else ("badge-yellow" if avg_aqi < 100 else "badge-red")
    _aqi_html = f"<div class='metric-delta'><span class='badge {badge_cls}'>{aqi_status}</span></div>"
else:
    _aqi_value, _aqi_html = "—", "<div class='metric-delta'>無資料</div>"

with k4:
    st.markdown(f"""
    <div class='metric-card'>
      <div class='metric-value'>{_aqi_value}</div>
      <div class='metric-label'>平均 AQI 空氣品質 {tag("aqi")}</div>
      {_aqi_html}
    </div>
    """, unsafe_allow_html=True)

# Active stations
with k5:
    st.markdown(f"""
    <div class='metric-card'>
      <div class='metric-value'>{len(df_youbike)}</div>
      <div class='metric-label'>YouBike 活躍站點 {tag("youbike")}</div>
      <div class='metric-delta delta-up'>台北市 {len(df_aqi)} 個 AQI 測站 {tag("aqi")}</div>
    </div>
    """, unsafe_allow_html=True)

st.markdown("<br>", unsafe_allow_html=True)

# ── Tabs ──────────────────────────────────────────────────────────────────────
tab0, tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "🗺️ 出行建議",
    "📊 捷運客流分析",
    "🚲 YouBike 即時地圖",
    "🌤️ 天氣 × 客流",
    "🌬️ 空氣品質",
    "📈 綜合趨勢",
])


# ─────────────────────────────────────────────────────────────────────────────
# TAB 0: 出行建議
# ─────────────────────────────────────────────────────────────────────────────
with tab0:
    section("📍 我的出行建議")
    try:
        from streamlit_js_eval import get_geolocation

        col_btn, _ = st.columns([1, 2])
        with col_btn:
            if st.button("🔍 取得我的位置", width="stretch"):
                st.session_state["get_loc"] = True
        st.caption("使用定位時，您的約略位置（四捨五入到小數 3 位，約 100 公尺）會傳給 Open-Meteo（天氣）與 TDX（附近公車站），"
                   "輸入的目的地文字會傳給 OpenStreetMap Nominatim（地址查詢）。"
                   "地圖底圖由 CARTO 提供：您的瀏覽器會直接向 CARTO 下載所看區域的地圖圖磚，對方因此可得知您的 IP 與大致查看的區域。"
                   "本站不會把您的位置寫入資料庫。")

        if st.session_state.get("get_loc"):
            loc = get_geolocation()
            user_lat, user_lng = None, None
            if loc and isinstance(loc, dict):
                if "coords" in loc:
                    user_lat = loc["coords"].get("latitude")
                    user_lng = loc["coords"].get("longitude")
                elif "latitude" in loc:
                    user_lat = loc.get("latitude")
                    user_lng = loc.get("longitude")

            if user_lat and user_lng:
                # ── 依定位抓即時天氣 ──────────────────────────────────────
                user_lat, user_lng = float(user_lat), float(user_lng)
                temp, precip, aqi_val, aqi_status, district = None, None, None, None, "未知"
                weather_tag, aqi_station = "", None
                basis = []  # sources behind the advice that are not current real data
                try:
                    # Rounded (~100 m) so the 5-minute cache is actually hit.
                    temp, precip = fetch_local_weather(round(user_lat, 3), round(user_lng, 3))
                except Exception:
                    # API down or bad response: fall back to the citywide reading
                    # and say where it comes from.
                    if not df_weather.empty:
                        latest_w = df_weather.iloc[current_weather_index(df_weather["fetched_at"])]
                        temp = float(latest_w["temperature"])
                        precip = float(latest_w["precipitation"])
                        weather_tag = tag("weather")
                        basis.append("weather")

                # ── 依定位找最近、且目前有讀數的 AQI 測站 ───────────────────────
                if not df_aqi.empty:
                    aqi_station = nearest_aqi_station(df_aqi["station"].tolist(), user_lat, user_lng)
                if aqi_station is not None:
                    aqi_row = df_aqi[df_aqi["station"] == aqi_station].iloc[0]
                    aqi_val = int(aqi_row["aqi"])
                    aqi_status = aqi_row["status"]
                    basis.append("aqi")

                nearest_yb, yb_dist, df_near = None, None, None
                if not df_youbike.empty:
                    df_near = df_youbike[df_youbike["lat"] != 0].copy()
                    if df_near.empty:
                        df_near = None
                if df_near is not None:
                    df_near["dist"] = df_near.apply(
                        lambda r: haversine(user_lat, user_lng, r["lat"], r["lng"]), axis=1)
                    df_near = df_near.sort_values("dist")
                    nearest_yb = df_near.iloc[0]
                    yb_dist = int(nearest_yb["dist"])
                    district = nearest_yb["district"]
                    basis.append("youbike")

                nearest_mrt, mrt_dist = None, None
                mrt_coords = [(name, lat, lng) for name, (lat, lng) in STATION_COORDS.items()]
                if mrt_coords:
                    mrt_dists = [(name, haversine(user_lat, user_lng, lat, lng))
                                 for name, lat, lng in mrt_coords]
                    nearest_mrt, mrt_dist = min(mrt_dists, key=lambda x: x[1])
                    mrt_dist = int(mrt_dist)

                rain = precip is not None and precip > 1
                hot = temp is not None and temp > 33
                bad_aqi = aqi_val is not None and aqi_val > 100
                yb_ok = nearest_yb is not None and int(nearest_yb["available_bikes"]) >= 3

                if rain:
                    suggestion, suggestion_color = "🌧️ 現在有降雨，建議搭捷運為主", "#60a5fa"
                elif bad_aqi:
                    suggestion, suggestion_color = "😷 空氣品質不佳，建議減少戶外騎乘", "#f87171"
                elif hot:
                    suggestion, suggestion_color = "🥵 氣溫偏高，短程可騎 YouBike，長程建議搭捷運", "#fbbf24"
                elif yb_ok:
                    suggestion, suggestion_color = "✅ 天氣良好，適合騎 YouBike！", "#4ade80"
                else:
                    suggestion, suggestion_color = "🚇 附近 YouBike 車輛不足，建議搭捷運", "#a78bfa"

                temp_str = f"{temp:.0f}°C" if temp is not None else "N/A"
                precip_str = f"{precip:.1f} mm" if precip is not None else "N/A"
                aqi_str = f"{aqi_val} {aqi_status}（{aqi_station} 測站）" if aqi_val is not None else "N/A"
                basis_tag = tag(*basis)
                basis_html = f"<br><span style='font-size:0.8rem;font-weight:400;'>此建議依據 {basis_tag}</span>" if basis_tag else ""
                yb_dist_str = f"{yb_dist} 公尺" if yb_dist is not None else "N/A"
                yb_avail = int(nearest_yb["available_bikes"]) if nearest_yb is not None else 0
                yb_name = nearest_yb["station_name"] if nearest_yb is not None else "N/A"
                mrt_name = nearest_mrt or "N/A"

                col_card, col_list = st.columns([1, 1])
                with col_card:
                    st.markdown(f"""
                    <div style='background:linear-gradient(135deg,#1a1d2e,#16192a);
                                border:1px solid #2a2d3e;border-radius:14px;padding:24px;'>
                        <div style='font-size:1.2rem;font-weight:700;color:{suggestion_color};margin-bottom:18px;'>
                            {suggestion}{basis_html}
                        </div>
                        <div style='display:grid;grid-template-columns:auto 1fr;gap:12px 16px;font-size:0.9rem;align-items:center;'>
                            <div style='color:#8b8fa8;'>📍 所在區域</div>
                            <div style='color:#e8eaf6;font-weight:600;'>{esc(str(district))}</div>
                            <div style='color:#8b8fa8;'>🌡️ 氣溫 / 降雨</div>
                            <div style='color:#e8eaf6;'>{temp_str} &nbsp;／&nbsp; {precip_str} {weather_tag}</div>
                            <div style='color:#8b8fa8;'>🌬️ 空氣品質</div>
                            <div style='color:#e8eaf6;'>{esc(aqi_str)} {tag("aqi") if aqi_val is not None else ""}</div>
                            <div style='color:#8b8fa8;'>🚲 最近 YouBike</div>
                            <div style='color:#e8eaf6;'>{esc(yb_name[:16])}<br>
                                <span style='color:#4ade80;font-weight:700;'>可借 {yb_avail} 輛</span>
                                &nbsp;·&nbsp; {yb_dist_str} {tag("youbike") if nearest_yb is not None else ""}
                            </div>
                            <div style='color:#8b8fa8;'>🚇 最近捷運站</div>
                            <div style='color:#e8eaf6;'>{esc(mrt_name)} &nbsp;·&nbsp; {mrt_dist} 公尺</div>
                        </div>
                    </div>
                    """, unsafe_allow_html=True)

                with col_list:
                    section("附近 YouBike 站點", "youbike")
                    if df_near is not None:
                        for _, row in df_near.head(5).iterrows():
                            d = int(row["dist"])
                            avail = int(row["available_bikes"])
                            total = int(row["total_bikes"])
                            slots = int(row["available_slots"])
                            rate = avail / total * 100 if total > 0 else 0
                            c = "#4ade80" if rate > 60 else ("#fbbf24" if rate > 20 else "#f87171")
                            st.markdown(f"""
                            <div style='background:#1a1d2e;border:1px solid #2a2d3e;border-radius:10px;
                                        padding:10px 14px;margin-bottom:6px;'>
                                <div style='font-weight:600;color:#e8eaf6;font-size:0.88rem;'>{esc(str(row["station_name"]))}</div>
                                <div style='font-size:0.78rem;color:#8b8fa8;margin-top:2px;'>📏 {d} 公尺 · {esc(str(row["district"]))}</div>
                                <div style='margin-top:6px;display:flex;gap:14px;'>
                                    <span style='color:{c};font-weight:700;'>🚲 可借 {avail}</span>
                                    <span style='color:#7c9ef5;'>🅿️ 可還 {slots}</span>
                                    <span style='color:#555870;font-size:0.8rem;'>共 {total}</span>
                                </div>
                            </div>
                            """, unsafe_allow_html=True)

                st.markdown("---")

                # ── 通勤時間預測 ──────────────────────────────────────────────
                section("🧭 通勤時間預測", "youbike")
                dest_input = st.text_input("輸入目的地（例如：台北101、台大、信義區）", key="dest_input")

                if dest_input:
                    geo, geo_failed = None, False
                    with st.spinner("查詢目的地座標中…"):
                        try:
                            geo = geocode(dest_input.strip()[:100])
                        except Exception:  # outage or malformed answer
                            geo_failed = True

                    if geo_failed:
                        st.warning("目的地查詢服務暫時無法連線，請稍後再試")
                    elif geo is not None:
                        dest_lat, dest_lng, dest_name = geo
                        dest_name = dest_name or clean_text(dest_input, 40)
                        total_dist = haversine(user_lat, user_lng, dest_lat, dest_lng)

                        # 步行速度 83m/min，YouBike 230m/min，MRT 580m/min，公車 280m/min
                        walk_min = total_dist / 83

                        # YouBike：走到最近站 + 騎車 + 抵達
                        yb_walk = yb_dist if yb_dist else total_dist * 0.2
                        yb_has_bike = nearest_yb is not None and int(nearest_yb["available_bikes"]) > 0
                        yb_ride = max(0, total_dist - yb_walk) / 230
                        yb_total = (yb_walk / 83 + yb_ride) if yb_has_bike else None

                        # MRT：走到最近捷運站 + 搭車 + 走到目的地
                        mrt_walk_origin = mrt_dist if mrt_dist else total_dist * 0.2
                        dest_mrt = min(STATION_COORDS.items(),
                                       key=lambda x: haversine(dest_lat, dest_lng, x[1][0], x[1][1]))
                        dest_mrt_dist = haversine(dest_lat, dest_lng, dest_mrt[1][0], dest_mrt[1][1])
                        mrt_ride_dist = haversine(
                            STATION_COORDS.get(nearest_mrt, (user_lat, user_lng))[0],
                            STATION_COORDS.get(nearest_mrt, (user_lat, user_lng))[1],
                            dest_mrt[1][0], dest_mrt[1][1]
                        ) if nearest_mrt else total_dist
                        mrt_total = mrt_walk_origin / 83 + 3 + mrt_ride_dist / 580 + dest_mrt_dist / 83

                        # 公車：粗估（距離 / 公車速度 + 等車時間）
                        bus_total = total_dist / 280 + 6

                        def fmt(mins):
                            if mins is None: return "—"
                            m = int(round(mins))
                            return f"{m} 分鐘" if m < 60 else f"{m//60} 小時 {m%60} 分"

                        modes = [
                            ("🚶 步行", walk_min, "#8b8fa8", total_dist < 1500),
                            ("🚲 YouBike", yb_total, "#4ade80", yb_has_bike and total_dist < 8000),
                            ("🚇 捷運", mrt_total, "#7c9ef5", True),
                            ("🚌 公車", bus_total, "#fbbf24", True),
                        ]
                        # 推薦最快且條件成立的
                        valid = [(n, t, c, ok) for n, t, c, ok in modes if ok and t is not None]
                        best = min(valid, key=lambda x: x[1])[0] if valid else None

                        st.markdown(f"<div style='color:#8b8fa8;font-size:0.85rem;margin-bottom:12px;'>📍 {esc(dest_name)} · 直線距離 {total_dist/1000:.1f} km</div>", unsafe_allow_html=True)

                        # 三個交通方式按鈕
                        btn_modes = [m for m in modes if m[0] != "🚶 步行"]
                        bcols = st.columns(3)
                        for i, (name, t, color, ok) in enumerate(btn_modes):
                            badge = " ⭐" if name == best else ""
                            time_str = fmt(t) if ok and t else "不適用"
                            with bcols[i]:
                                if st.button(
                                    f"{name.split()[0]} {name.split()[1]}  {time_str}{badge}",
                                    key=f"mode_{name}", width="stretch",
                                    disabled=not ok
                                ):
                                    st.session_state["commute_mode"] = name
                                    st.rerun()

                        # 搭乘指引（忽略已不適用的舊選擇，例如 YouBike 已無車可借）
                        sel_mode = st.session_state.get("commute_mode")
                        if sel_mode not in [m[0] for m in btn_modes if m[3] and m[1] is not None]:
                            sel_mode = None
                        if sel_mode:
                            st.markdown("<div style='height:12px'></div>", unsafe_allow_html=True)
                            yb_station_name = nearest_yb["station_name"] if nearest_yb is not None else "附近站點"
                            yb_walk_min = int((yb_dist or 0) / 83)
                            yb_ride_min = max(0, int((yb_total or 0) - yb_walk_min))
                            mrt_walk_min = int((mrt_dist or 0) / 83)
                            dest_mrt_name = min(STATION_COORDS.items(), key=lambda x: haversine(dest_lat, dest_lng, x[1][0], x[1][1]))[0]
                            dest_mrt_walk = int(haversine(dest_lat, dest_lng, STATION_COORDS[dest_mrt_name][0], STATION_COORDS[dest_mrt_name][1]) / 83)
                            bus_walk_min = 3

                            if sel_mode == "🚲 YouBike":
                                steps = [
                                    ("🚶 步行前往 YouBike 站", f"走約 {yb_walk_min} 分鐘 → {yb_station_name}", "#8b8fa8"),
                                    ("🚲 騎 YouBike 出發", f"騎乘約 {yb_ride_min} 分鐘抵達目的地附近", "#4ade80"),
                                    ("🚶 步行至目的地", f"將車還至附近站點，步行前往 {dest_name[:15]}", "#8b8fa8"),
                                ]
                                total_c, note = "#4ade80", T(f"⚠️ 目前最近站可借 {int(nearest_yb['available_bikes'])} 輛", "youbike") if nearest_yb is not None else ""
                            elif sel_mode == "🚇 捷運":
                                steps = [
                                    ("🚶 步行前往捷運站", f"走約 {mrt_walk_min} 分鐘 → {nearest_mrt} 站", "#8b8fa8"),
                                    ("🚇 搭乘捷運", f"搭至 {dest_mrt_name} 站（約 {max(1, int(mrt_total - mrt_walk_min - dest_mrt_walk))} 分鐘）", "#7c9ef5"),
                                    ("🚶 步行至目的地", f"出站後步行約 {dest_mrt_walk} 分鐘 → {dest_name[:15]}", "#8b8fa8"),
                                ]
                                total_c, note = "#7c9ef5", ""
                            else:  # 公車
                                try:
                                    # Nearest stop within 400 m, then its arrivals.
                                    bus_stop = lookup_nearby_bus(round(user_lat, 3), round(user_lng, 3))
                                    if bus_stop is None:
                                        raise LookupError("no bus stop nearby")
                                    top_stop_name = bus_stop["name"]
                                    bus_walk_min = max(1, int(bus_stop["distance_m"] / 83))
                                    valid_bus = bus_stop["buses"]
                                    bus_lines = "、".join(name for name, _ in valid_bus) or "多條路線"
                                    next_bus = f"{valid_bus[0][1]} 分鐘後到站" if valid_bus else "請現場確認"
                                    steps = [
                                        ("🚶 步行前往站牌", f"走約 {bus_walk_min} 分鐘 → {top_stop_name}", "#8b8fa8"),
                                        ("🚌 搭乘公車", f"可搭：{bus_lines}｜最近班次 {next_bus}", "#fbbf24"),
                                        ("🚶 步行至目的地", f"抵達後步行前往 {dest_name[:15]}", "#8b8fa8"),
                                    ]
                                    total_c, note = "#fbbf24", ""
                                except Exception:
                                    steps = [
                                        ("🚶 步行前往站牌", f"走約 {bus_walk_min} 分鐘", "#8b8fa8"),
                                        ("🚌 搭乘公車", "請查詢附近路線", "#fbbf24"),
                                        ("🚶 步行至目的地", dest_name[:15], "#8b8fa8"),
                                    ]
                                    total_c, note = "#fbbf24", ""

                            for step_title, step_desc, sc in steps:
                                st.markdown(f"""
                                <div style='background:#1a1d2e;border-left:3px solid {sc};border-radius:0 10px 10px 0;
                                            padding:12px 16px;margin-bottom:8px;'>
                                    <div style='font-weight:600;color:#e8eaf6;'>{esc(step_title)}</div>
                                    <div style='font-size:0.85rem;color:#8b8fa8;margin-top:4px;'>{esc(str(step_desc))}</div>
                                </div>
                                """, unsafe_allow_html=True)
                            total_label = fmt({sel_mode: {"🚲 YouBike": yb_total, "🚇 捷運": mrt_total, "🚌 公車": bus_total}[sel_mode]}[sel_mode])
                            st.markdown(f"<div style='color:{total_c};font-weight:700;font-size:0.9rem;margin-top:4px;'>⏱ 預估總時間：{total_label}</div>", unsafe_allow_html=True)
                            if note:
                                st.markdown(f"<div style='color:#fbbf24;font-size:0.8rem;margin-top:4px;'>{note}</div>", unsafe_allow_html=True)
                        # ── 路線地圖 ──────────────────────────────────────────
                        map_points = {
                            "type":  ["📍 我的位置",  "🏁 目的地",   "🚇 最近捷運站", "🚲 最近 YouBike"],
                            "name":  ["我的位置",     dest_name[:20], nearest_mrt or "N/A", nearest_yb["station_name"][:16] if nearest_yb is not None else "N/A"],
                            "lat":   [user_lat,       dest_lat,       STATION_COORDS.get(nearest_mrt, (user_lat, user_lng))[0], nearest_yb["lat"] if nearest_yb is not None else user_lat],
                            "lng":   [user_lng,       dest_lng,       STATION_COORDS.get(nearest_mrt, (user_lat, user_lng))[1], nearest_yb["lng"] if nearest_yb is not None else user_lng],
                            "color": ["#60a5fa",      "#f87171",      "#7c9ef5",       "#4ade80"],
                            "size":  [18, 18, 14, 14],
                        }
                        df_map = pd.DataFrame(map_points)

                        fig_route = px.scatter_map(
                            df_map, lat="lat", lon="lng",
                            color="type",
                            color_discrete_map={t: c for t, c in zip(map_points["type"], map_points["color"])},
                            size="size", size_max=18,
                            hover_name="name",
                            zoom=13,
                            center={"lat": (user_lat + dest_lat) / 2, "lon": (user_lng + dest_lng) / 2},
                            map_style="carto-darkmatter",
                            height=380,
                        )
                        # 連線：我的位置 → 捷運站 → 目的地
                        mrt_lat = STATION_COORDS.get(nearest_mrt, (user_lat, user_lng))[0]
                        mrt_lng = STATION_COORDS.get(nearest_mrt, (user_lat, user_lng))[1]
                        fig_route.add_trace(go.Scattermap(
                            lat=[user_lat, mrt_lat, dest_lat],
                            lon=[user_lng, mrt_lng, dest_lng],
                            mode="lines",
                            line=dict(width=2, color="#7c9ef5"),
                            name="捷運路線",
                            showlegend=False,
                            opacity=0.6,
                        ))
                        # 連線：我的位置 → YouBike → 目的地
                        if nearest_yb is not None:
                            fig_route.add_trace(go.Scattermap(
                                lat=[user_lat, nearest_yb["lat"], dest_lat],
                                lon=[user_lng, nearest_yb["lng"], dest_lng],
                                mode="lines",
                                line=dict(width=2, color="#4ade80"),
                                name="YouBike 路線",
                                showlegend=False,
                                opacity=0.6,
                            ))
                        fig_route.update_layout(
                            paper_bgcolor="rgba(0,0,0,0)",
                            margin=dict(l=0, r=0, t=0, b=0),
                            legend=dict(font=dict(color="#c5cae9"), bgcolor="rgba(26,29,46,0.8)"),
                        )
                        st.plotly_chart(fig_route, width="stretch")

                    else:
                        st.warning("找不到目的地，請換個關鍵字試試")


            elif loc is not None and "error" in loc:
                code = loc["error"].get("code", 0) if isinstance(loc["error"], dict) else 0
                if not isinstance(loc["error"], dict):
                    loc = {"error": {"message": loc["error"]}}
                if code == 1:
                    st.warning("❌ 位置權限被拒絕。請點瀏覽器網址列左側的 🔒 圖示 → 位置 → 允許，然後重新整理頁面再試。")
                elif code == 2:
                    st.warning("❌ 無法取得位置訊號，請確認裝置已開啟 GPS 或網路定位。")
                else:
                    st.warning(f"❌ 定位失敗：{esc(clean_text(loc['error'].get('message', '未知錯誤'), 100))}")
            else:
                st.info("⏳ 等待定位中，請允許瀏覽器存取位置權限…")
    except ImportError:
        st.info("請安裝 streamlit-js-eval 套件以啟用定位功能")


# ─────────────────────────────────────────────────────────────────────────────
# TAB 1: MRT Analysis
# ─────────────────────────────────────────────────────────────────────────────
with tab1:
    if SRC["mrt"]["kind"] == "generated":
        restart_note()
        st.warning("本頁所有捷運進站人次數字都是程式產生的**示範用模擬資料**，不是台北捷運公司的真實統計，請勿引用。"
                   "（尚未成功下載官方統計檔；下載成功後會自動換成真實資料。）")
    else:
        _months = SRC["mrt"]["months"]
        _missing = SRC["mrt"]["missing"]
        _coverage = (f"資料來源：[{RIDERSHIP_ATTRIBUTION}]({RIDERSHIP_PAGE})（每月公布一次；本頁把每日各站進站人次加總成月合計）。"
                     f"已載入 {len(_months)} 個月：{_months[0][0]}年{_months[0][1]}月 ～ {_months[-1][0]}年{_months[-1][1]}月。")
        if _missing:
            _coverage += (f"其中 {len(_missing)} 個月尚未載入或官方檔案無法使用（"
                          + "、".join(f"{y}/{m:02d}" for y, m in _missing[-6:])
                          + ("等" if len(_missing) > 6 else "") + "），圖表中為空白，不以估計值填補。")
        st.caption(_coverage)
        st.caption("官方統計檔只有各站每日的進站、出站人次，沒有分路線，也沒有分時資料。"
                   "「各路線」的數字是該路線所有車站的進站人次合計，轉乘站會計入每一條經過的路線，"
                   "所以各路線不能相加；全系統合計則每站只算一次。")
        st.caption("本頁的合計是各站進站人次的加總。官方另外公布的「全系統旅運量」還包含沒有閘門起訖紀錄的票種"
                   "（例如攜帶自行車單程票），所以兩者不會完全相同。")
        circular_line_note()
        partial_months_note()
    section("各路線車站月進站人次趨勢", "mrt")

    if not df_mrt_f.empty:
        # Monthly total by line.  Months that are not loaded stay empty: the
        # index covers every month so that the line breaks instead of bridging.
        df_line_monthly = df_mrt_f.groupby(["year", "month", "line"])["passengers"].sum().reset_index()
        df_line_monthly["date"] = pd.to_datetime(
            df_line_monthly["year"].astype(str) + "-" + df_line_monthly["month"].astype(str).str.zfill(2) + "-01"
        )
        _all_months = pd.date_range(df_line_monthly["date"].min(), df_line_monthly["date"].max(), freq="MS")

        fig_trend = go.Figure()
        for line in selected_lines:
            d = df_line_monthly[df_line_monthly["line"] == line].set_index("date")["passengers"].reindex(_all_months)
            fig_trend.add_trace(go.Scatter(
                x=d.index, y=d.values / 1e6,
                name=line, mode="lines+markers",
                line=dict(color=COLOR_LINE.get(line, "#888"), width=2),
                marker=dict(size=4), connectgaps=False,
                hovertemplate="%{x|%Y-%m}<br>%{y:.2f}M 進站人次<extra>" + line + "</extra>"
            ))

        # Level 3 epidemic alert in Taiwan: 2021-05-19 to 2021-07-26
        if _all_months.min() <= pd.Timestamp("2021-07-01") and _all_months.max() >= pd.Timestamp("2021-05-01"):
            fig_trend.add_vrect(x0="2021-05-15", x1="2021-07-27",
                                fillcolor="#f87171", opacity=0.08,
                                annotation_text="COVID-19 三級警戒", annotation_position="top left",
                                annotation_font_color="#f87171", annotation_font_size=10)

        fig_trend.update_layout(**PLOTLY_LAYOUT, height=360,
                                title=dict(text=T("捷運各路線車站月進站人次（百萬；轉乘站計入每條路線）", "mrt"),
                                           font=dict(size=14)))
        st.plotly_chart(fig_trend, width="stretch")

    col_a, col_b = st.columns(2)
    _ym_text = f"{_latest_month[0]}年{_latest_month[1]}月" if _latest_month else ""

    with col_a:
        section(f"熱門站點排行（{_ym_text or '最新月份'}）", "mrt")
        if not df_mrt_s.empty:
            latest_m = df_mrt_s[(df_mrt_s["year"] == _latest_month[0]) & (df_mrt_s["month"] == _latest_month[1])]
            top20 = latest_m.groupby("station")["passengers"].sum().sort_values(ascending=True).tail(20)

            fig_bar = go.Figure(go.Bar(
                y=top20.index,
                x=top20.values / 1000,
                orientation="h",
                marker=dict(
                    color=top20.values,
                    colorscale=[[0, "#1a3a6e"], [0.5, "#4a6cf7"], [1, "#7c9ef5"]],
                    showscale=False,
                ),
                hovertemplate="%{y}<br>%{x:.0f}K 進站人次<extra></extra>"
            ))
            fig_bar.update_layout(**PLOTLY_LAYOUT, height=480,
                                  title=dict(text=T(f"{_ym_text}進站人次前20站（千人次）", "mrt"), font=dict(size=13)),
                                  xaxis_title="進站人次（千）")
            st.plotly_chart(fig_bar, width="stretch")

    with col_b:
        section(f"各路線車站進站人次（{_ym_text or '最新月份'}）", "mrt")
        if not df_mrt_f.empty:
            # A bar per line, not a pie: interchange stations are in several
            # lines, so the lines are not shares of one whole.
            _latest_rows = df_mrt_f[(df_mrt_f["year"] == _latest_month[0]) & (df_mrt_f["month"] == _latest_month[1])]
            line_total = _latest_rows.groupby("line")["passengers"].sum().sort_values()
            fig_pie = go.Figure(go.Bar(
                y=line_total.index,
                x=line_total.values / 1e6,
                orientation="h",
                marker_color=[COLOR_LINE.get(l, "#888") for l in line_total.index],
                hovertemplate="%{y}<br>%{x:.2f}M 進站人次<extra></extra>"
            ))
            fig_pie.update_layout(**PLOTLY_LAYOUT, height=280,
                                  title=dict(text=T("各路線車站進站人次（百萬；轉乘站重複計入，不可相加）", "mrt"),
                                             font=dict(size=13)),
                                  showlegend=False)
            st.plotly_chart(fig_pie, width="stretch")

        section("年度進站人次比較", "mrt")
        if not df_mrt_s.empty:
            _years = yearly_totals(df_mrt_s)
            _full = [total for _, total, n in _years if n == 12]
            fig_yr = go.Figure(go.Bar(
                # a year with fewer than 12 months says so on its label
                x=[str(y) if n == 12 else f"{y}（{n}個月）" for y, _, n in _years],
                y=[total / 1e6 for _, total, _ in _years],
                marker_color=["#3a3f5c" if n < 12 else
                              ("#f87171" if total == min(_full) else
                               ("#4ade80" if total == max(_full) else "#5c7cfa"))
                              for _, total, n in _years],
                hovertemplate="%{x}<br>%{y:.1f}M 進站人次<extra></extra>"
            ))
            fig_yr.update_layout(**PLOTLY_LAYOUT, height=200,
                                 title=dict(text=T(f"年度{'總' if _all_lines else '所選路線'}進站人次"
                                                   "（百萬；未滿 12 個月的年度已註明）", "mrt"),
                                            font=dict(size=13)))
            # Labels such as "2026（11個月）" are text.  Left to itself Plotly
            # reads the axis as numbers and silently drops such a bar.
            fig_yr.update_xaxes(type="category")
            st.plotly_chart(fig_yr, width="stretch")

    # Heatmap
    section("月份熱力圖：進站人次分布", "mrt")
    if not df_mrt_s.empty:
        pivot = df_mrt_s.groupby(["year", "month"])["passengers"].sum().reset_index()
        pivot = pivot.pivot(index="year", columns="month", values="passengers")
        month_names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                       "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

        fig_heat = go.Figure(go.Heatmap(
            z=pivot.values / 1e6,
            x=[month_names[m-1] for m in pivot.columns],
            y=pivot.index.astype(str),
            colorscale=[[0, "#0d1b3e"], [0.4, "#2b4ea8"], [0.7, "#5c7cfa"], [1, "#93b4ff"]],
            hovertemplate="Year %{y} · %{x}<br>%{z:.1f}M 進站人次<extra></extra>",
            colorbar=dict(title="百萬進站人次", tickfont=dict(color="#8b8fa8"))
        ))
        fig_heat.update_layout(**PLOTLY_LAYOUT, height=220,
                               title=dict(text=T("年月進站人次熱力圖（空白＝無資料）", "mrt"), font=dict(size=13)))
        fig_heat.update_yaxes(type="category")
        st.plotly_chart(fig_heat, width="stretch")



# ─────────────────────────────────────────────────────────────────────────────
# TAB 2: YouBike Map
# ─────────────────────────────────────────────────────────────────────────────
with tab2:
    col_map, col_info = st.columns([2, 1])

    with col_map:
        section("YouBike 站點即時狀態地圖", "youbike")

        if not df_youbike.empty:
            # Availability rate color
            df_youbike["avail_rate"] = df_youbike["available_bikes"] / df_youbike["total_bikes"].replace(0, 1) * 100
            df_youbike["status_label"] = df_youbike["avail_rate"].apply(
                lambda x: "充足 (>60%)" if x > 60 else ("普通 (20-60%)" if x > 20 else "偏少 (<20%)")
            )
            df_youbike["color_val"] = df_youbike["avail_rate"]

            fig_map = px.scatter_map(
                df_youbike,
                lat="lat", lon="lng",
                size="total_bikes",
                color="avail_rate",
                color_continuous_scale=["#f87171", "#fbbf24", "#4ade80"],
                range_color=[0, 100],
                hover_name="station_name",
                hover_data={
                    "district": True,
                    "available_bikes": True,
                    "available_slots": True,
                    "total_bikes": True,
                    "avail_rate": ":.0f",
                    "lat": False, "lng": False
                },
                labels={
                    "avail_rate": "可借率 (%)",
                    "available_bikes": "可借車輛",
                    "available_slots": "可還空位",
                    "total_bikes": "總車位",
                    "district": "行政區",
                },
                zoom=12,
                center=dict(lat=25.04, lon=121.54),
                map_style="carto-darkmatter",
                height=520,
            )
            fig_map.update_layout(
                paper_bgcolor="rgba(0,0,0,0)",
                margin=dict(l=0, r=0, t=0, b=0),
                coloraxis_colorbar=dict(
                    title="可借率%", tickfont=dict(color="#8b8fa8"),
                    bgcolor="rgba(26,29,46,0.8)",
                )
            )
            st.plotly_chart(fig_map, width="stretch")


    with col_info:
        section("各行政區 YouBike 統計", "youbike")
        if not df_youbike.empty:
            district_stats = df_youbike.groupby("district").agg(
                站點數=("station_id", "count"),
                可借車輛=("available_bikes", "sum"),
                可還空位=("available_slots", "sum"),
            ).sort_values("可借車輛", ascending=False)

            fig_dist = go.Figure(go.Bar(
                y=district_stats.index,
                x=district_stats["可借車輛"],
                orientation="h",
                marker_color="#4a6cf7",
                name="可借車輛",
            ))
            fig_dist.add_trace(go.Bar(
                y=district_stats.index,
                x=district_stats["可還空位"],
                orientation="h",
                marker_color="#2a2d3e",
                name="可還空位",
            ))
            fig_dist.update_layout(
                **PLOTLY_LAYOUT, height=280, barmode="stack",
                title=dict(text=T("各區可借/可還", "youbike"), font=dict(size=13)),
                showlegend=True,
                legend=dict(orientation="h", y=1.1, x=0, font=dict(color="#8b8fa8"))
            )
            st.plotly_chart(fig_dist, width="stretch")



# ─────────────────────────────────────────────────────────────────────────────
# TAB 3: Weather × MRT
# ─────────────────────────────────────────────────────────────────────────────
with tab3:
    section("天氣與捷運客流關聯分析", "weather", "mrt")

    if not df_weather.empty and not df_mrt_f.empty:
        col_w1, col_w2 = st.columns(2)

        with col_w1:
            # Weather history
            df_w = df_weather.copy()
            df_w["fetched_at"] = pd.to_datetime(df_w["fetched_at"])
            df_w = df_w.sort_values("fetched_at")

            fig_weather = make_subplots(specs=[[{"secondary_y": True}]])
            fig_weather.add_trace(go.Scatter(
                x=df_w["fetched_at"], y=df_w["temperature"],
                name="氣溫 (°C)", mode="lines",
                line=dict(color="#f59e0b", width=2),
            ), secondary_y=False)
            fig_weather.add_trace(go.Bar(
                x=df_w["fetched_at"], y=df_w["precipitation"],
                name="降雨量 (mm)", marker_color="#60a5fa", opacity=0.6,
            ), secondary_y=True)
            fig_weather.update_layout(**PLOTLY_LAYOUT, height=300,
                                      title=dict(text=T("近期台北氣溫與降雨", "weather"), font=dict(size=13)))
            fig_weather.update_yaxes(title_text="°C", secondary_y=False, gridcolor="#2a2d3e")
            fig_weather.update_yaxes(title_text="mm", secondary_y=True, gridcolor="#2a2d3e")
            st.plotly_chart(fig_weather, width="stretch")

        with col_w2:
            # Scatter: weather effect simulation
            # (local generator: does not reseed NumPy's global RNG on every rerun)
            rng = np.random.default_rng(42)
            n = 200
            temps = rng.uniform(15, 35, n)
            precip = rng.exponential(2, n)
            # Higher temp + less rain = more passengers
            base = 1_500_000
            passengers = base * (1 - 0.008*(temps - 22)**2) * (1 - 0.03*np.minimum(precip, 15)) + rng.normal(0, 50000, n)
            passengers = np.maximum(passengers, 800000)

            df_scatter = pd.DataFrame({
                "temperature": temps, "precipitation": precip,
                "passengers_M": passengers / 1e6,
                "rain_type": ["有雨" if p > 2 else "無雨" for p in precip],
            })
            fig_scatter = px.scatter(
                df_scatter, x="temperature", y="passengers_M",
                color="rain_type",
                color_discrete_map={"有雨": "#60a5fa", "無雨": "#f59e0b"},
                trendline="lowess",
                labels={"temperature": "氣溫 (°C)", "passengers_M": "進站人次（百萬）"},
                title="氣溫 vs 進站人次（示範：以公式產生的模擬資料，非實測）",
                height=300,
            )
            fig_scatter.update_layout(**PLOTLY_LAYOUT)
            fig_scatter.update_traces(marker=dict(size=5, opacity=0.6))
            st.plotly_chart(fig_scatter, width="stretch")

        # Monthly seasonal pattern
        section("捷運季節性模式（月份）", "mrt")
        # mean over the years of each calendar month's system total
        seasonal = (df_mrt_s.groupby(["year", "month"])["passengers"].sum().reset_index()
                    .groupby("month")["passengers"].mean().reset_index())
        seasonal["month_name"] = seasonal["month"].map({
            1:"1月",2:"2月",3:"3月",4:"4月",5:"5月",6:"6月",
            7:"7月",8:"8月",9:"9月",10:"10月",11:"11月",12:"12月"
        })
        fig_seasonal = go.Figure(go.Bar(
            x=seasonal["month_name"],
            y=seasonal["passengers"] / 1e6,
            marker=dict(
                color=seasonal["passengers"],
                colorscale=[[0,"#1a3a2a"],[0.5,"#2a6e4f"],[1,"#4ade80"]],
                showscale=False,
            ),
            hovertemplate="%{x}<br>平均 %{y:.2f}M 進站人次<extra></extra>",
        ))
        _low = seasonal.loc[seasonal["passengers"].idxmin()]  # stated from the data, not assumed
        fig_seasonal.add_annotation(
            x=_low["month_name"], y=_low["passengers"] / 1e6,
            text="平均最低的月份", showarrow=True, arrowhead=2,
            font=dict(color="#f87171", size=11), arrowcolor="#f87171",
        )
        fig_seasonal.update_layout(**PLOTLY_LAYOUT, height=300,
                                   title=dict(text=T("各月份平均進站人次（百萬；所選年份的同月平均）", "mrt"), font=dict(size=13)))
        st.plotly_chart(fig_seasonal, width="stretch")


# ─────────────────────────────────────────────────────────────────────────────
# TAB 4: AQI
# ─────────────────────────────────────────────────────────────────────────────
with tab4:
    section("台北市各行政區空氣品質", "aqi")

    if not df_aqi.empty:
        col_aqi1, col_aqi2 = st.columns([3, 2])

        with col_aqi1:
            def aqi_color(val):
                if val < 50:   return "#4ade80"
                if val < 100:  return "#fbbf24"
                if val < 150:  return "#f97316"
                return "#f87171"

            df_aqi_sorted = df_aqi.sort_values("aqi", ascending=True)
            colors = [aqi_color(v) for v in df_aqi_sorted["aqi"]]

            fig_aqi_bar = go.Figure(go.Bar(
                y=df_aqi_sorted["station"],
                x=df_aqi_sorted["aqi"],
                orientation="h",
                marker_color=colors,
                text=df_aqi_sorted["status"],
                textposition="outside",
                textfont=dict(color="#8b8fa8", size=11),
                hovertemplate="%{y}<br>AQI: %{x}<extra></extra>",
            ))
            # AQI threshold lines
            for threshold, label, color in [(50,"良好","#4ade80"),(100,"普通","#fbbf24")]:
                fig_aqi_bar.add_vline(x=threshold, line_dash="dash",
                                      line_color=color, opacity=0.5,
                                      annotation_text=label, annotation_font_color=color)

            fig_aqi_bar.update_layout(**PLOTLY_LAYOUT, height=420,
                                      title=dict(text=T("各測站 AQI 即時值", "aqi"), font=dict(size=13)),
                                      xaxis_title="AQI 值")
            st.plotly_chart(fig_aqi_bar, width="stretch")

        with col_aqi2:
            section("PM2.5 vs PM10", "aqi")
            fig_pm = go.Figure()
            fig_pm.add_trace(go.Scatter(
                x=df_aqi["pm25"], y=df_aqi["pm10"],
                mode="markers+text",
                text=df_aqi["station"],
                textposition="top center",
                textfont=dict(size=10, color="#8b8fa8"),
                marker=dict(
                    size=df_aqi["aqi"] / 5,
                    color=df_aqi["aqi"],
                    colorscale=[[0,"#4ade80"],[0.5,"#fbbf24"],[1,"#f87171"]],
                    showscale=True,
                    colorbar=dict(title="AQI", tickfont=dict(color="#8b8fa8")),
                ),
                hovertemplate="%{text}<br>PM2.5: %{x}<br>PM10: %{y}<extra></extra>",
            ))
            fig_pm.update_layout(**PLOTLY_LAYOUT, height=380,
                                 title=dict(text=T("PM2.5 vs PM10（圓圈大小=AQI）", "aqi"), font=dict(size=13)),
                                 xaxis_title="PM2.5 (μg/m³)",
                                 yaxis_title="PM10 (μg/m³)")
            st.plotly_chart(fig_pm, width="stretch")

            # AQI summary
            section("AQI 分級統計", "aqi")
            levels = {
                "🟢 良好 (<50)": len(df_aqi[df_aqi["aqi"] < 50]),
                "🟡 普通 (50-100)": len(df_aqi[(df_aqi["aqi"] >= 50) & (df_aqi["aqi"] < 100)]),
                "🟠 對敏感族群不健康 (>100)": len(df_aqi[df_aqi["aqi"] >= 100]),
            }
            for label, count in levels.items():
                st.markdown(f"""
                <div style='display:flex;justify-content:space-between;padding:8px 0;
                            border-bottom:1px solid #2a2d3e;font-size:0.9rem;'>
                  <span style='color:#c5cae9'>{label}</span>
                  <span style='color:#7c9ef5;font-weight:600'>{count} 站</span>
                </div>
                """, unsafe_allow_html=True)


# ─────────────────────────────────────────────────────────────────────────────
# TAB 5: Combined Trend
# ─────────────────────────────────────────────────────────────────────────────
with tab5:
    section("城市移動力綜合趨勢分析", "mrt")

    if not df_mrt_f.empty:
        circular_line_note()
        partial_months_note()
        # Year-over-year growth, only between the same months of two years
        _growth = yearly_growth(df_mrt_s)
        _n_months = {year: n for year, _, n in yearly_totals(df_mrt_s)}
        # Average month per line and year: comparable even when a year is incomplete
        yearly = df_mrt_f.groupby(["year", "line"]).agg(
            passengers=("passengers", "sum"), months=("month", "nunique")).reset_index()
        yearly["monthly_avg"] = yearly["passengers"] / yearly["months"]

        col_t1, col_t2 = st.columns(2)

        with col_t1:
            if _growth:
                fig_growth = go.Figure()
                colors_g = ["#f87171", "#fbbf24", "#4ade80", "#60a5fa", "#a78bfa"]
                for i, (year, growth) in enumerate(_growth.items()):
                    _label = str(year) if _n_months[year] == 12 else f"{year}（{_n_months[year]}個月同期）"
                    fig_growth.add_trace(go.Bar(
                        x=[_label], y=[growth],
                        name=str(year),
                        marker_color=colors_g[i % len(colors_g)],
                        hovertemplate=f"{_label}<br>YoY: %{{y:.1f}}%<extra></extra>"
                    ))
                fig_growth.add_hline(y=0, line_color="#4a4d5e", line_width=1)
                fig_growth.update_layout(**PLOTLY_LAYOUT, height=300,
                                         title=dict(text=T("年增率 % (YoY；與前一年相同月份比較)", "mrt"), font=dict(size=13)),
                                         showlegend=False, yaxis_title="年增率 (%)")
                fig_growth.update_xaxes(type="category")  # see fig_yr
                st.plotly_chart(fig_growth, width="stretch")
            else:
                st.info("需要連續兩年、相同月份的資料才能計算年增率。")

        with col_t2:
            # Lines, not a stacked area: the lines share interchange stations
            fig_area = go.Figure()
            for line in selected_lines:
                d = yearly[yearly["line"] == line]
                fig_area.add_trace(go.Scatter(
                    x=d["year"].astype(str), y=d["monthly_avg"] / 1e6,
                    name=line, mode="lines+markers",
                    line=dict(color=COLOR_LINE.get(line, "#888"), width=2),
                    hovertemplate="%{x}<br>月均 %{y:.2f}M<extra>" + line + "</extra>"
                ))
            fig_area.update_layout(**PLOTLY_LAYOUT, height=300,
                                   title=dict(text=T("各路線車站月均進站人次（百萬/月；轉乘站計入每條路線）", "mrt"),
                                              font=dict(size=13)))
            fig_area.update_xaxes(type="category")
            st.plotly_chart(fig_area, width="stretch")

        # MRT vs YouBike comparison
        section("捷運 × YouBike 跨運具分析", "mrt", "youbike")
        if not df_youbike.empty:
            col_t3, col_t4 = st.columns(2)

            with col_t3:
                # YouBike docks named after an MRT station (exact station name)
                _station_avg = df_mrt_s.groupby("station")["passengers"].mean()
                stations_near = []
                for _, ybrow in df_youbike.iterrows():
                    mrt_st = youbike_station_for(ybrow["station_name"], STATION_COORDS)
                    if mrt_st is not None and mrt_st in _station_avg.index:
                        stations_near.append({
                            "station": mrt_st,
                            "mrt_avg_monthly": _station_avg[mrt_st] / 1e3,
                            "youbike_avail": ybrow["available_bikes"],
                            "youbike_rate": ybrow["avail_rate"] if "avail_rate" in ybrow else 50,
                        })

                if stations_near:
                    df_cross = pd.DataFrame(stations_near)
                    fig_cross = px.scatter(
                        df_cross, x="mrt_avg_monthly", y="youbike_avail",
                        size="youbike_rate", color="youbike_rate",
                        color_continuous_scale=["#f87171", "#4ade80"],
                        text="station",
                        labels={
                            "mrt_avg_monthly": "捷運站平均月進站人次（千）",
                            "youbike_avail": "YouBike 可借車數",
                            "youbike_rate": "可借率 %"
                        },
                        title=T("捷運流量 vs YouBike 供給", "mrt", "youbike"),
                        height=320,
                    )
                    fig_cross.update_traces(textposition="top center", textfont=dict(size=10))
                    fig_cross.update_layout(**PLOTLY_LAYOUT)
                    st.plotly_chart(fig_cross, width="stretch")
                else:
                    st.info("需要更多站點匹配資料")

            with col_t4:
                # YouBike district treemap
                if "avail_rate" in df_youbike.columns:
                    dist_summary = df_youbike.groupby("district").agg(
                        total=("total_bikes", "sum"),
                        available=("available_bikes", "sum"),
                    ).reset_index()
                    dist_summary["avail_rate"] = dist_summary["available"] / dist_summary["total"].replace(0,1) * 100

                    fig_tree = px.treemap(
                        dist_summary,
                        path=["district"],
                        values="total",
                        color="avail_rate",
                        color_continuous_scale=["#f87171", "#fbbf24", "#4ade80"],
                        range_color=[0, 100],
                        title=T("各行政區 YouBike 車位 × 可借率", "youbike"),
                        height=320,
                    )
                    fig_tree.update_layout(
                        paper_bgcolor="rgba(0,0,0,0)",
                        margin=dict(l=0, r=0, t=32, b=0),
                        coloraxis_colorbar=dict(
                            title="可借率%",
                            tickfont=dict(color="#8b8fa8")
                        )
                    )
                    st.plotly_chart(fig_tree, width="stretch")

    # Footer
    st.markdown("---")
    _mrt_credit = ("捷運進站人次為示範用模擬資料（非真實統計）" if SRC["mrt"]["kind"] == "generated"
                   else f"捷運進站人次：{RIDERSHIP_ATTRIBUTION}")
    st.markdown(f"""
    <div style='text-align:center;color:#555870;font-size:0.78rem;padding:16px 0;'>
      Taipei Pulse 台北脈動 ·
      資料來源：{_mrt_credit} / YouBike 2.0 / Open-Meteo / 環境部 AQI ·
      ETL Pipeline 每 5 分鐘自動刷新（捷運統計每月更新）
    </div>
    """, unsafe_allow_html=True)
