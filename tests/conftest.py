"""Shared fixtures: every test gets its own SQLite file and no network."""
import io
import json
import os
import sys
from datetime import date, datetime, timedelta

import pytest
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from etl import pipeline, ridership  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")
_REAL_REQUEST = requests.sessions.Session.request

FIXTURE_FILES = {
    pipeline.YOUBIKE_URL: "youbike_immediate.json",
    pipeline.WEATHER_URL: "open_meteo_hourly.json",
    pipeline.AQI_URL: "moenv_aqi.json",
}


FIXTURE_DAY = date(2026, 12, 25)  # the day the live answers were saved
# tests/fixtures/ridership_202611.ods: the official file for November 2026.
# Only the two author fields in its meta.xml were emptied; the data sheets
# (content.xml) are byte for byte the published ones (see test_ridership.py).
RIDERSHIP_FIXTURE = (2026, 11)


def load_fixture(name, raw=False):
    """A saved API answer, moved in time so that it looks freshly fetched.

    The pipeline refuses weather without a recent reading and dates YouBike
    data by the feed's own ``updateTime``, so the saved answers would turn
    "old" the day after they were recorded.  Weather hours are shifted by
    whole days (the day of recording becomes today) and the YouBike update
    time becomes one minute ago, both by the pipeline's (patchable) clock.
    ``raw=True`` returns the file as saved.
    """
    with open(os.path.join(FIXTURES, name), encoding="utf-8") as f:
        data = json.load(f)
    if raw:
        return data
    now = pipeline.now_taipei()
    if name == "open_meteo_hourly.json":
        shift = timedelta(days=(now.date() - FIXTURE_DAY).days)
        data["hourly"]["time"] = [
            (datetime.fromisoformat(t) + shift).isoformat(timespec="minutes") for t in data["hourly"]["time"]]
    elif name == "youbike_immediate.json":
        stamp = (now - timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S")
        for record in data:
            if isinstance(record, dict) and "updateTime" in record:
                record["updateTime"] = record["srcUpdateTime"] = stamp
    return data


def ridership_fixture():
    with open(os.path.join(FIXTURES, "ridership_202611.ods"), "rb") as f:
        return f.read()


def json_response(body, status=200):
    """A requests.Response that can be read as a stream, like a real one."""
    raw = json.dumps(body).encode("utf-8")
    resp = requests.Response()
    resp.status_code = status
    resp.raw = io.BytesIO(raw)
    return resp


class NetworkBlocked(requests.ConnectionError):
    pass


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    """Temp database, no API key, and any real HTTP request fails loudly.

    Only loopback addresses are let through (a test starts its own tiny
    server to check time limits).
    """
    monkeypatch.setattr(pipeline, "DB_PATH", str(tmp_path / "test.db"))
    monkeypatch.delenv(pipeline.AQI_API_KEY_ENV, raising=False)
    monkeypatch.setitem(pipeline._last_run, "finished", None)
    monkeypatch.setitem(pipeline._last_run, "results", None)
    monkeypatch.setattr(pipeline, "MRT_PAUSE", 0)  # no politeness pause between fake downloads

    def blocked(self, method, url, *args, **kwargs):
        if url.startswith("http://127.0.0.1:"):
            return _REAL_REQUEST(self, method, url, *args, **kwargs)
        raise NetworkBlocked(f"network disabled in tests: {method} {url.split('?')[0]}")

    monkeypatch.setattr(requests.sessions.Session, "request", blocked)
    yield


@pytest.fixture
def fake_api(monkeypatch):
    """Serve the saved fixture responses instead of the real APIs.

    Returns the list of (url, params) calls that were made.
    """
    calls = []

    def fake_get_json(url, params=None):
        calls.append((url, params))
        return load_fixture(FIXTURE_FILES[url])

    monkeypatch.setattr(pipeline, "_get_json", fake_get_json)
    monkeypatch.setenv(pipeline.AQI_API_KEY_ENV, "test-key-not-real")
    return calls


def serve_ridership(monkeypatch, files):
    """Serve ``files`` ({(year, month): bytes}) as the monthly ridership
    files; every other month answers 404 like a month that is not published.
    ``files`` may be changed later.  Returns the list of requested URLs."""
    calls = []

    def fake_get_file(url):
        calls.append(url)
        for (year, month), data in files.items():
            if url == ridership.ridership_url(year, month):
                return data
        response = requests.Response()
        response.status_code = 404
        raise requests.HTTPError("404 Not Found", response=response)

    monkeypatch.setattr(pipeline, "_get_file", fake_get_file)
    return calls


@pytest.fixture
def metro_files(monkeypatch):
    """Serve the saved official ridership file for 2026-11 only.  Returns
    the list of URLs that were requested."""
    return serve_ridership(monkeypatch, {RIDERSHIP_FIXTURE: ridership_fixture()})


@pytest.fixture
def api_down(monkeypatch):
    def down(url, params=None):
        raise ConnectionError("upstream is down")

    def switch():
        monkeypatch.setattr(pipeline, "_get_json", down)
    return switch
