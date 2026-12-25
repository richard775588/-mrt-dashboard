"""Official Taipei Metro ridership files: parsing, loading, caching, labels.

tests/fixtures/ridership_202611.ods is the unmodified official file for
November 2026 (臺北大眾捷運股份有限公司「各站進出量統計」).
"""
import io
import zipfile
from datetime import datetime, timedelta

import pytest
import requests

from conftest import RIDERSHIP_FIXTURE, ridership_fixture
from etl import pipeline, ridership

NOW = datetime(2026, 12, 25, 9, 0)
URL_NOV = ridership.ridership_url(2026, 11)


# ── helpers ──────────────────────────────────────────────────────────────────

def make_ods(year, month, stations, skip_days=(), extra_rows="", prolog="", sheets=("進站資料", "出站資料")):
    """A minimal spreadsheet in the layout of the official file.

    ``stations`` is {name: value for every day, or a list with one value per
    day (None = empty cell)}.
    """
    import calendar
    days = calendar.monthrange(year, month)[1]
    cell = '<table:table-cell office:value-type="float" office:value="{0}"><text:p>{0}</text:p></table:table-cell>'
    head = "".join(f"<table:table-cell><text:p>{n}</text:p></table:table-cell>" for n in ["車站日期", *stations])
    rows = [f"<table:table-row>{head}</table:table-row>"]
    for day in range(1, days + 1):
        if day in skip_days:
            continue
        cells = [f'<table:table-cell office:value-type="date" office:date-value="{year}-{month:02d}-{day:02d}T00:00:00">'
                 f"<text:p>{year}/{month}/{day}</text:p></table:table-cell>"]
        for values in stations.values():
            value = values[day - 1] if isinstance(values, list) else values
            cells.append("<table:table-cell/>" if value is None else cell.format(value))
        cells.append('<table:table-cell table:number-columns-repeated="16000"/>')  # padding, as in real files
        rows.append(f"<table:table-row>{''.join(cells)}</table:table-row>")
    body = "".join(rows) + extra_rows
    tables = "".join(f'<table:table table:name="{name}">{body}</table:table>' for name in sheets)
    xml = (f'<?xml version="1.0" encoding="UTF-8"?>{prolog}'
           '<office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" '
           'xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" '
           'xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0">'
           f"<office:body><office:spreadsheet>{tables}</office:spreadsheet></office:body></office:document-content>")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("content.xml", xml)
    return buffer.getvalue()


def not_found():
    response = requests.Response()
    response.status_code = 404
    return requests.HTTPError("404 Not Found", response=response)


def real_rows(where="", args=()):
    with pipeline.db() as conn:
        return conn.execute(f"SELECT year, month, station, line, passengers, exits, origin FROM mrt_monthly {where}",
                            args).fetchall()


def fetch_log():
    with pipeline.db() as conn:
        return {(r[0], r[1]): (r[2], r[3]) for r in
                conn.execute("SELECT year, month, result, note FROM mrt_fetch_log")}


# ── the official file ────────────────────────────────────────────────────────

def test_official_file_gives_monthly_totals_per_station():
    parsed = ridership.parse_ridership_ods(ridership_fixture(), 2026, 11)
    assert (parsed["year"], parsed["month"], parsed["days"]) == (2026, 11, 30)
    assert len(parsed["entries"]) == 120 and parsed["incomplete"] == []
    # checked by hand against the official file (sum of the 30 daily cells)
    assert parsed["entries"]["台北車站"] == 4_750_196
    assert parsed["exits"]["台北車站"] == 4_679_170
    assert sum(parsed["entries"].values()) == 67_946_914
    # the file has no exit counts for the circular line: not invented, just absent
    assert "Y板橋" in parsed["entries"] and "Y板橋" not in parsed["exits"]


def test_every_station_of_the_official_file_matches_a_page_station_exactly():
    parsed = ridership.parse_ridership_ods(ridership_fixture(), 2026, 11)
    rows, unmatched = pipeline.ridership_rows(parsed, "2026-12-25T09:00:00")
    assert unmatched == []
    assert {r[2] for r in rows} == set(pipeline.STATION_LINES)          # all 120, no extras
    assert len(pipeline.STATION_LINES) == 120
    assert set(pipeline.STATION_COORDS) <= set(pipeline.STATION_LINES)   # map pins use the same names
    # the two 板橋 stations are told apart by the file's own line prefix
    by_station = {r[2]: r for r in rows}
    assert by_station["板橋"][4] == parsed["entries"]["BL板橋"]
    assert by_station["板橋（環狀線）"][4] == parsed["entries"]["Y板橋"]


def test_station_names_are_matched_exactly_never_by_similarity():
    assert pipeline.match_station("中山") == "中山"
    assert pipeline.match_station("BL板橋") == "板橋"
    for unknown in ("中山站", "臺北車站", "Taipei Main Station", "板橋 ", "新站", ""):
        assert pipeline.match_station(unknown) is None, unknown


def test_unknown_station_columns_are_reported_and_left_out():
    stations = {name: 100 for name in pipeline.STATION_LINES if "板橋" not in name}
    stations.update({"BL板橋": 5, "Y板橋": 6, "新開的站": 7, "台北車站南": 8})
    parsed = ridership.parse_ridership_ods(make_ods(2026, 11, stations), 2026, 11)
    rows, unmatched = pipeline.ridership_rows(parsed, "x")
    assert unmatched == ["台北車站南", "新開的站"]
    assert not any(r[2] in ("新開的站", "台北車站南") for r in rows)
    assert {r[4] for r in rows if r[2] == "台北車站"} == {3000}             # 30 days × 100, not 3000 + 240


def test_interchange_station_gets_one_row_per_line_with_the_full_count():
    parsed = ridership.parse_ridership_ods(ridership_fixture(), 2026, 11)
    rows, _ = pipeline.ridership_rows(parsed, "x")
    taipei = [r for r in rows if r[2] == "台北車站"]
    assert sorted(r[3] for r in taipei) == ["板南線", "淡水信義線"]
    assert {r[4] for r in taipei} == {4_750_196}
    assert all(r[7] == pipeline.REAL for r in rows)


@pytest.mark.parametrize("build, message", [
    (lambda: make_ods(2026, 10, {"台北車站": 1}), "expected 2026-11"),              # another month's file
    (lambda: make_ods(2026, 11, {"台北車站": 1}, skip_days=(17,)), "29 of 30 days"),  # a day is missing
    (lambda: make_ods(2026, 11, {"台北車站": 1}, prolog='<!DOCTYPE x [<!ENTITY a "b">]>'), "DTD"),
    (lambda: make_ods(2026, 11, {"台北車站": 1}, sheets=("出站資料",)), "進站資料"),
    (lambda: make_ods(2026, 11, {"台北車站": 1, "台北車站 ": 2}), "repeats a station"),
    (lambda: b"<html>Service unavailable</html>", "OpenDocument"),
    (lambda: b"PK" + b"\0" * (ridership.MAX_ODS_BYTES + 1), "too large"),
    (lambda: make_ods(2026, 11, {"台北車站": [None] * 30}), "no complete station"),
])
def test_unusable_files_are_rejected(build, message):
    with pytest.raises(ValueError, match=message):
        ridership.parse_ridership_ods(build(), 2026, 11)


def test_station_with_a_missing_or_impossible_day_is_left_out_not_summed():
    good = [10] * 30
    stations = {
        "台北車站": good,
        "中山": [10] * 29 + [None],          # one empty cell
        "西門": [10] * 29 + [-5],            # negative
        "松山": [10] * 29 + [10.5],          # not a whole number
        "南港": [10] * 29 + [10 ** 9],       # absurd
    }
    parsed = ridership.parse_ridership_ods(make_ods(2026, 11, stations), 2026, 11)
    assert parsed["entries"] == {"台北車站": 300}
    assert sorted(parsed["incomplete"]) == ["中山", "南港", "松山", "西門"]


def test_a_duplicate_day_is_rejected():
    extra = ('<table:table-row><table:table-cell office:value-type="date" office:date-value="2026-11-05T00:00:00"/>'
             '<table:table-cell office:value-type="float" office:value="1"/></table:table-row>')
    with pytest.raises(ValueError, match="repeats 2026-11-05"):
        ridership.parse_ridership_ods(make_ods(2026, 11, {"台北車站": 1}, extra_rows=extra), 2026, 11)


def test_a_file_with_too_few_known_stations_is_rejected():
    parsed = ridership.parse_ridership_ods(make_ods(2026, 11, {"台北車站": 1, "中山": 1}), 2026, 11)
    with pytest.raises(ValueError, match="only 2 of 120"):
        pipeline.ridership_rows(parsed, "x")


# ── loading and caching ──────────────────────────────────────────────────────

def test_real_month_is_loaded_and_replaces_the_demo_rows(metro_files):
    pipeline.init_db()
    assert pipeline.fetch_mrt_data(NOW) == "live"
    rows = real_rows()
    assert {(r[0], r[1]) for r in rows} == {RIDERSHIP_FIXTURE}
    assert {r[6] for r in rows} == {pipeline.REAL}
    assert len(rows) == sum(len(v) for v in pipeline.MRT_STATIONS.values()) == 136
    assert {r[4] for r in rows if r[2] == "台北車站"} == {4_750_196}
    status = pipeline.get_status()["mrt"]
    assert status["mode"] == "live" and status["detail"].startswith("1 months, 2026-11 to 2026-11")
    assert fetch_log()[(2026, 11)] == ("ok", "")


def test_demo_rows_and_real_rows_are_never_mixed(metro_files, monkeypatch):
    pipeline.init_db()
    real_get = pipeline._get_file
    monkeypatch.setattr(pipeline, "_get_file", lambda url: (_ for _ in ()).throw(ConnectionError("down")))
    assert pipeline.fetch_mrt_data(NOW) == "synthetic"
    assert {r[6] for r in real_rows()} == {pipeline.GENERATED}
    assert pipeline.get_status()["mrt"]["mode"] == "synthetic"

    monkeypatch.setattr(pipeline, "_get_file", real_get)
    assert pipeline.fetch_mrt_data(NOW + timedelta(hours=1)) == "live"
    assert {r[6] for r in real_rows()} == {pipeline.REAL}                # every demo row is gone
    assert {(r[0], r[1]) for r in real_rows()} == {RIDERSHIP_FIXTURE}    # and no demo month fills the gaps


def test_each_month_is_downloaded_once_and_missing_months_are_not_hammered(metro_files):
    pipeline.init_db()
    pipeline.fetch_mrt_data(NOW)
    assert len(metro_files) == pipeline.MRT_MONTHS_PER_RUN               # newest first, a bounded batch
    assert metro_files[0] == URL_NOV
    for _ in range(5):                                                   # later runs work through the backlog
        pipeline.fetch_mrt_data(NOW + timedelta(minutes=5))
    wanted = len(pipeline._months(pipeline.MRT_START, (2026, 11)))
    assert len(metro_files) == wanted == 83                              # every month asked for exactly once
    assert metro_files.count(URL_NOV) == 1
    assert len(set(metro_files)) == 83

    pipeline.fetch_mrt_data(NOW + timedelta(hours=5))                    # missing files: not again within 6 h
    assert len(metro_files) == 83
    pipeline.fetch_mrt_data(NOW + timedelta(hours=7))                    # then retried, but only the missing ones
    assert len(metro_files) == 83 + pipeline.MRT_MONTHS_PER_RUN
    assert metro_files.count(URL_NOV) == 1
    assert pipeline.get_status()["mrt"]["mode"] == "live"


def test_outage_keeps_the_real_months_and_pauses_the_downloads(metro_files, monkeypatch):
    pipeline.init_db()
    pipeline.fetch_mrt_data(NOW, max_months=1)
    before = real_rows()
    calls = []

    def down(url):
        calls.append(url)
        raise requests.ConnectionError("upstream is down")

    monkeypatch.setattr(pipeline, "_get_file", down)
    assert pipeline.fetch_mrt_data(NOW + timedelta(minutes=5)) == "stale"
    assert len(calls) == 1                                               # stops at the first failure
    assert pipeline.fetch_mrt_data(NOW + timedelta(minutes=10)) == "stale"
    assert len(calls) == 1                                               # and waits 30 minutes
    assert real_rows() == before                                         # last good data untouched
    status = pipeline.get_status()["mrt"]
    assert status["mode"] == "stale" and "download failed" in status["detail"]
    assert pipeline.fetch_mrt_data(NOW + timedelta(minutes=40)) == "stale"
    assert len(calls) == 2


def test_invalid_file_is_not_stored_and_not_retried_for_a_day(monkeypatch):
    pipeline.init_db()
    calls = []

    def serve(url):
        calls.append(url)
        if url == URL_NOV:
            return ridership_fixture()
        if url == ridership.ridership_url(2026, 10):
            return ridership_fixture()                                   # November's content under October's name
        raise not_found()

    monkeypatch.setattr(pipeline, "_get_file", serve)
    assert pipeline.fetch_mrt_data(NOW, max_months=2) == "live"
    assert {(r[0], r[1]) for r in real_rows()} == {(2026, 11)}
    result, note = fetch_log()[(2026, 10)]
    assert result == "invalid" and "expected 2026-10" in note
    pipeline.fetch_mrt_data(NOW + timedelta(hours=7), max_months=1)
    assert ridership.ridership_url(2026, 10) not in calls[2:]
    pipeline.fetch_mrt_data(NOW + timedelta(hours=25), max_months=1)
    assert calls[-1] == ridership.ridership_url(2026, 10)


def test_unmatched_columns_are_recorded_with_the_month(monkeypatch):
    pipeline.init_db()
    stations = {name: 100 for name in pipeline.STATION_LINES if "板橋" not in name}
    stations.update({"BL板橋": 5, "Y板橋": 6, "新開的站": 7})

    def serve(url):
        if url == URL_NOV:
            return make_ods(2026, 11, stations)
        raise not_found()

    monkeypatch.setattr(pipeline, "_get_file", serve)
    pipeline.fetch_mrt_data(NOW, max_months=1)
    assert fetch_log()[(2026, 11)] == ("ok", "unmatched: 新開的站")
    assert not real_rows("WHERE station = ?", ("新開的站",))


def test_the_download_is_size_limited(monkeypatch):
    """A monthly file is about 80 KB; anything over 2 MB is refused while reading."""
    from conftest import json_response
    monkeypatch.setattr(requests.sessions.Session, "request",
                        lambda self, method, url, **kw: json_response("x" * (ridership.MAX_ODS_BYTES + 10)))
    with pytest.raises(ValueError, match="too large"):
        pipeline._get_file(URL_NOV)


# ── what the page may claim ──────────────────────────────────────────────────

LIVE = {"mode": "live", "last_success": "2026-12-25T09:00:00"}


def test_expected_latest_month_follows_the_publication_day():
    assert pipeline.expected_latest_month(datetime(2026, 12, 25)) == (2026, 11)
    assert pipeline.expected_latest_month(datetime(2026, 12, 14)) == (2026, 10)   # November not due yet
    assert pipeline.expected_latest_month(datetime(2027, 1, 20)) == (2026, 12)
    assert pipeline.expected_latest_month(datetime(2027, 1, 3)) == (2026, 11)


def test_mrt_state_is_generated_unless_rows_and_status_are_both_real():
    months = [(2026, 10), (2026, 11)]
    assert pipeline.mrt_state(None, months, NOW)["kind"] == "generated"
    assert pipeline.mrt_state({"mode": "synthetic"}, months, NOW)["kind"] == "generated"
    assert pipeline.mrt_state(LIVE, [], NOW)["kind"] == "generated"
    state = pipeline.mrt_state(LIVE, months, NOW)
    assert state["kind"] == "live" and state["as_of"] == (2026, 11)


def test_mrt_state_reports_gaps_and_a_missing_newest_month():
    state = pipeline.mrt_state(LIVE, [(2020, 1), (2020, 3), (2026, 11)], datetime(2027, 1, 20))
    assert state["kind"] == "stale"                                      # December 2026 should be out
    assert state["missing"][:2] == [(2020, 2), (2020, 4)] and len(state["missing"]) == 80
    # an outage does not make the newest month old
    assert pipeline.mrt_state({"mode": "stale", "last_success": "x"}, [(2026, 11)], NOW)["kind"] == "live"


def test_ridership_rows_written_by_old_code_count_as_generated(metro_files):
    """Review N1: `main` rewrites the table without the origin mark while the
    status still says real."""
    pipeline.init_db()
    pipeline.fetch_mrt_data(NOW, max_months=1)
    with pipeline.db() as conn:
        conn.execute("INSERT INTO mrt_monthly (year,month,station,line,passengers,fetched_at) "
                     "VALUES (2026,12,'台北車站','板南線',999,'2027-01-01T00:00:00')")
        assert conn.execute("SELECT COUNT(*) FROM mrt_monthly WHERE origin IS NULL").fetchone()[0] == 1
    pipeline.fetch_mrt_data(NOW + timedelta(minutes=5), max_months=0)    # next run, nothing to download
    assert {r[6] for r in real_rows()} == {pipeline.REAL}                # the unmarked row is gone
    assert {(r[0], r[1]) for r in real_rows()} == {(2026, 11)}
