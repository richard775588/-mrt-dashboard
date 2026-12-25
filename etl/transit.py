"""Small pure helpers for the trip-advice tab (no network, no Streamlit)."""

import math
import re

from etl.text import clean_text

_STOP_UID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def haversine(lat1, lng1, lat2, lng2):
    """Great-circle distance in metres."""
    R = 6371000
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi, dlam = math.radians(lat2 - lat1), math.radians(lng2 - lng1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2) ** 2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def is_valid_stop_uid(uid):
    """True if ``uid`` is safe to place inside an OData ``$filter`` literal."""
    return isinstance(uid, str) and bool(_STOP_UID_RE.match(uid))


def nearest_bus_stop(stops, lat, lng):
    """Pick the closest stop from a TDX ``Bus/Stop`` response.

    Returns ``{"uid", "name", "distance_m"}`` or None when the list holds no
    usable stop.  Records without a position or with an unsafe id are ignored.
    """
    best = None
    for stop in stops if isinstance(stops, list) else []:
        try:
            uid = stop["StopUID"]
            pos = stop["StopPosition"]
            dist = haversine(lat, lng, float(pos["PositionLat"]), float(pos["PositionLon"]))
            name = clean_text(stop["StopName"]["Zh_tw"], 40)
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        if not is_valid_stop_uid(uid) or not name or not math.isfinite(dist):
            continue
        if best is None or dist < best["distance_m"]:
            best = {"uid": uid, "name": name, "distance_m": dist}
    return best


def next_buses(etas, limit=3):
    """Soonest arrivals from a TDX ``EstimatedTimeOfArrival`` response.

    Only buses that are actually running (``StopStatus`` 0) and have an
    estimate are kept.  Returns a list of ``(route_name, minutes)``.
    """
    valid = []
    for e in etas if isinstance(etas, list) else []:
        try:
            if e.get("StopStatus") != 0 or e.get("EstimateTime") is None:
                continue
            minutes = int(e["EstimateTime"]) // 60
            name = clean_text(e["RouteName"]["Zh_tw"], 20)
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            continue
        if name and 0 <= minutes <= 24 * 60:
            valid.append((name, minutes))
    valid.sort(key=lambda x: x[1])
    return valid[:limit]


def month_over_month(df):
    """(latest month total, % change vs the previous calendar month, (year, month)).

    ``df`` needs ``year``, ``month`` and ``passengers`` columns.  The previous
    month is found across year boundaries (January compares with December);
    when it is not in the data the change is None instead of a bogus number.
    An empty selection gives ``(None, None, None)``: no data is not 0 riders.
    """
    if df.empty:
        return None, None, None
    period = df["year"] * 12 + (df["month"] - 1)
    latest = int(period.max())
    total = int(df.loc[period == latest, "passengers"].sum())
    prev = int(df.loc[period == latest - 1, "passengers"].sum())
    when = (latest // 12, latest % 12 + 1)
    if prev <= 0:
        return total, None, when
    return total, (total - prev) / prev * 100, when


def station_months(df):
    """One row per (year, month, station).

    mrt_monthly holds an interchange station once per line, each time with
    the station's full count.  Any total over several lines must count such
    a station once, or the busiest stations are counted two or three times.
    """
    return df.drop_duplicates(["year", "month", "station"])


def yearly_totals(df):
    """[(year, total, months present)] in year order.

    ``df`` must already be one row per station and month (station_months).
    A year with fewer than 12 months is not a full-year figure; callers must
    say so next to the number.
    """
    if df.empty:
        return []
    result = []
    for year, part in df.groupby("year"):
        result.append((int(year), int(part["passengers"].sum()), int(part["month"].nunique())))
    return result


def yearly_growth(df):
    """{year: % change} against the same months one year earlier.

    A year is only compared when every one of its months is also present in
    the year before; otherwise it is left out, because a 12-month year
    against an 11-month year is not a growth rate.  ``df`` as in yearly_totals.
    """
    if df.empty:
        return {}
    monthly = df.groupby(["year", "month"])["passengers"].sum()
    growth = {}
    for year in sorted({int(y) for y, _ in monthly.index}):
        months = [m for y, m in monthly.index if y == year]
        if not all((year - 1, m) in monthly.index for m in months):
            continue
        before = sum(int(monthly[(year - 1, m)]) for m in months)
        if before > 0:
            growth[year] = (sum(int(monthly[(year, m)]) for m in months) - before) / before * 100
    return growth


def youbike_station_for(station_name, mrt_names):
    """The MRT station a YouBike dock is named after ("捷運中山站(2號出口)" →
    "中山"), or None.  The whole name between 捷運 and 站 must match:
    "中山" must not claim "捷運中山國中站".
    """
    for name in mrt_names:
        if f"捷運{name}站" in str(station_name):
            return name
    return None


# Monitoring stations in Taipei City as published by the Ministry of
# Environment (the live feed), followed by the extra names that only exist in
# the built-in demo data.
AQI_STATION_COORDS = {
    "士林": (25.10334, 121.51666), "中山": (25.06236, 121.52653),
    "萬華": (25.046503, 121.50797), "古亭": (25.020609, 121.52956),
    "松山": (25.05, 121.57861), "大同": (25.063314, 121.51342),
    "陽明": (25.182722, 121.52959),
    # demo data only
    "信義": (25.0322, 121.5678), "北投": (25.1313, 121.4989),
    "內湖": (25.0830, 121.5872), "南港": (25.0549, 121.6077),
    "木柵": (25.0000, 121.5667),
}


def nearest_aqi_station(available, lat, lng):
    """Name of the closest station among those that actually have a reading.

    ``available`` is the list of station names in the current AQI data.
    Returns None when none of them has known coordinates: never falls back to
    an arbitrary station.
    """
    known = [name for name in available if name in AQI_STATION_COORDS]
    if not known:
        return None
    return min(known, key=lambda n: haversine(lat, lng, *AQI_STATION_COORDS[n]))


def parse_geocode(data):
    """First result of a Nominatim search as ``(lat, lng, name)``, or None
    when nothing was found.  Raises ValueError on a malformed answer, so the
    caller reports an outage (and the answer is not cached) instead of
    crashing on it.
    """
    if not isinstance(data, list):
        raise ValueError("unexpected geocoder answer")
    if not data:
        return None
    first = data[0]
    try:
        lat, lng = float(first["lat"]), float(first["lon"])
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("geocoder result without usable coordinates") from None
    if not (math.isfinite(lat) and math.isfinite(lng) and -90 <= lat <= 90 and -180 <= lng <= 180):
        raise ValueError("geocoder coordinates out of range")
    name = clean_text(str(first.get("display_name") or "").split(",")[0], 40)
    return lat, lng, name
