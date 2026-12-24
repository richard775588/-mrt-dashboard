"""Small pure helpers for the trip-advice tab (no network, no Streamlit)."""

import math
import re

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
            name = str(stop["StopName"]["Zh_tw"])
        except (KeyError, TypeError, ValueError):
            continue
        if not is_valid_stop_uid(uid):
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
            valid.append((str(e["RouteName"]["Zh_tw"]), int(e["EstimateTime"]) // 60))
        except (KeyError, TypeError, ValueError, AttributeError):
            continue
    valid.sort(key=lambda x: x[1])
    return valid[:limit]


def month_over_month(df):
    """(latest month total, % change vs the previous calendar month).

    ``df`` needs ``year``, ``month`` and ``passengers`` columns.  The previous
    month is found across year boundaries (January compares with December);
    when it is not in the data the change is None instead of a bogus number.
    """
    if df.empty:
        return 0, None
    period = df["year"] * 12 + (df["month"] - 1)
    latest = period.max()
    total = int(df.loc[period == latest, "passengers"].sum())
    prev = int(df.loc[period == latest - 1, "passengers"].sum())
    if prev <= 0:
        return total, None
    return total, (total - prev) / prev * 100
