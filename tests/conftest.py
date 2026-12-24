"""Shared fixtures: every test gets its own SQLite file and no network."""
import io
import json
import os
import sys

import pytest
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from etl import pipeline  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")
_REAL_REQUEST = requests.sessions.Session.request

FIXTURE_FILES = {
    pipeline.YOUBIKE_URL: "youbike_immediate.json",
    pipeline.WEATHER_URL: "open_meteo_hourly.json",
    pipeline.AQI_URL: "moenv_aqi.json",
}


def load_fixture(name):
    with open(os.path.join(FIXTURES, name), encoding="utf-8") as f:
        return json.load(f)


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


@pytest.fixture
def api_down(monkeypatch):
    def down(url, params=None):
        raise ConnectionError("upstream is down")

    def switch():
        monkeypatch.setattr(pipeline, "_get_json", down)
    return switch
