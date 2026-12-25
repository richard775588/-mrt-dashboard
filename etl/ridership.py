"""
Taipei Metro station ridership: the official monthly files.

Source   臺北大眾捷運股份有限公司「各站進出量統計」
         https://www.metro.taipei/cp.aspx?n=FF31501BEBDD0136
Files    https://web.metro.taipei/RidershipPerStation/YYYYMM_cht.ods
         one OpenDocument spreadsheet per month (about 80 KB), published
         around the 10th of the following month, no key needed
Content  two sheets, 進站資料 (entries) and 出站資料 (exits): one row per day,
         one column per station.  No hourly values and no line column.
Licence  the site's 政府網站資料開放宣告: free, non-exclusive, reusable;
         the source must be named.

This module only turns one file into monthly totals (pure functions, tested
offline).  Downloading, caching and storing live in etl/pipeline.py.
"""

import calendar
import io
import re
import zipfile
from datetime import date
from xml.etree import ElementTree

RIDERSHIP_PAGE = "https://www.metro.taipei/cp.aspx?n=FF31501BEBDD0136"
RIDERSHIP_URL = "https://web.metro.taipei/RidershipPerStation/{year}{month:02d}_cht.ods"
RIDERSHIP_ATTRIBUTION = "臺北大眾捷運股份有限公司「各站進出量統計」"

MAX_ODS_BYTES = 2_000_000       # a real file is about 80 KB
MAX_CONTENT_BYTES = 20_000_000  # content.xml of a real file is about 1 MB
MAX_COLUMNS = 400
MAX_DAILY_COUNT = 1_000_000     # per station and day; the busiest station averages 164,000

ENTRY_SHEET = "進站資料"
EXIT_SHEET = "出站資料"

_TABLE_NS = "urn:oasis:names:tc:opendocument:xmlns:table:1.0"
_OFFICE_NS = "urn:oasis:names:tc:opendocument:xmlns:office:1.0"
_T = "{%s}" % _TABLE_NS
_O = "{%s}" % _OFFICE_NS
_ENCODING = re.compile(rb"""encoding\s*=\s*["']([A-Za-z0-9._-]+)["']""")


def ridership_url(year, month):
    return RIDERSHIP_URL.format(year=int(year), month=int(month))


def _content_xml(data):
    if len(data) > MAX_ODS_BYTES:
        raise ValueError("ridership file too large")
    try:
        archive = zipfile.ZipFile(io.BytesIO(data))
        info = archive.getinfo("content.xml")
    except (zipfile.BadZipFile, KeyError):
        raise ValueError("not an OpenDocument spreadsheet") from None
    if info.file_size > MAX_CONTENT_BYTES:
        raise ValueError("ridership file content too large")
    try:
        with archive.open(info) as f:
            xml = f.read(MAX_CONTENT_BYTES + 1)
    except Exception as e:
        # Damaged compressed data (zlib.error), a wrong checksum (BadZipFile),
        # an encrypted entry (RuntimeError), an unknown compression method
        # (NotImplementedError), a cut-off entry (EOFError)...: all of them
        # mean "this file is unusable", which callers handle as ValueError.
        raise ValueError(f"ridership file cannot be unpacked ({type(e).__name__})") from None
    if len(xml) > MAX_CONTENT_BYTES:
        raise ValueError("ridership file content too large")
    # Only UTF-8 is accepted (what the official files use), so that the byte
    # checks below cannot be sidestepped by another encoding such as UTF-16.
    declared = _ENCODING.search(xml[:200])
    if xml[:2] in (b"\xff\xfe", b"\xfe\xff") or b"\x00" in xml[:200] or (
            declared and declared.group(1).lower() not in (b"utf-8", b"utf8")):
        raise ValueError("ridership file is not UTF-8")
    try:
        xml.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("ridership file is not UTF-8") from None
    # A spreadsheet has no use for a DTD; refusing one rules out entity tricks.
    if b"<!DOCTYPE" in xml or b"<!ENTITY" in xml:
        raise ValueError("ridership file contains a DTD")
    return xml


def _rows(table):
    """Rows of one sheet as lists of (text, value) with repeats expanded."""
    for row in table.iter(_T + "table-row"):
        cells = []
        for cell in row:
            if cell.tag not in (_T + "table-cell", _T + "covered-table-cell"):
                continue
            try:
                repeat = int(cell.get(_T + "number-columns-repeated", "1"))
            except ValueError:
                repeat = 1
            text = "".join(cell.itertext()).strip()
            value = cell.get(_O + "date-value") or cell.get(_O + "value")
            if text == "" and value is None:
                # Trailing padding is often "repeat 16000 empty cells".
                repeat = min(repeat, MAX_COLUMNS - len(cells))
            if len(cells) + repeat > MAX_COLUMNS:
                raise ValueError("ridership sheet has too many columns")
            cells.extend([(text, value)] * max(repeat, 0))
        while cells and cells[-1] == ("", None):
            cells.pop()
        if cells:
            yield cells


def _count(cell):
    """A whole, plausible daily count, or None for an empty or odd cell."""
    if cell is None or cell[1] is None:
        return None
    try:
        number = float(cell[1])
    except ValueError:
        return None
    if number != number or number < 0 or number > MAX_DAILY_COUNT or number != int(number):
        return None
    return int(number)


def _parse_sheet(table, year, month):
    """{station name: monthly total} for stations with a count on every day
    of the month, and the names of stations that miss one or more days."""
    rows = list(_rows(table))
    if len(rows) < 2:
        raise ValueError("ridership sheet is empty")
    names = [" ".join(text.split()) for text, _ in rows[0][1:]]
    if not any(names):
        raise ValueError("ridership sheet has no station header")
    if len(set(n for n in names if n)) != len([n for n in names if n]):
        raise ValueError("ridership sheet repeats a station name")

    days_in_month = calendar.monthrange(year, month)[1]
    per_day = {}
    for row in rows[1:]:
        stamp = row[0][1]
        try:
            day = date.fromisoformat(str(stamp)[:10])
        except ValueError:
            raise ValueError(f"ridership row without a date: {row[0][0][:20]!r}") from None
        if (day.year, day.month) != (year, month):
            raise ValueError(f"ridership file holds {day:%Y-%m}, expected {year}-{month:02d}")
        if day.day in per_day:
            raise ValueError(f"ridership file repeats {day}")
        if len(row) > len(rows[0]):
            # e.g. a repeated cell: every count after it would land on the wrong station
            raise ValueError(f"ridership row for {day} has more cells than the header")
        per_day[day.day] = row[1:]
    if set(per_day) != set(range(1, days_in_month + 1)):
        raise ValueError(f"ridership file covers {len(per_day)} of {days_in_month} days")

    totals, incomplete = {}, []
    for index, name in enumerate(names):
        if not name:
            continue
        counts = [_count(cells[index]) if index < len(cells) else None for cells in per_day.values()]
        if None in counts:
            incomplete.append(name)
        else:
            totals[name] = sum(counts)
    return totals, incomplete


def parse_ridership_ods(data, year, month):
    """Monthly totals per station from one official file.

    Returns {"year", "month", "days", "entries": {name: total},
    "exits": {name: total}, "incomplete": [names]}.  Station names are the
    file's own (see pipeline.match_station for the mapping to the page).

    A station is only included when it has a count for every day of the
    month: a partial month is never passed off as a monthly total.  Its name
    is listed in "incomplete" instead.  Raises ValueError when the file is
    not the requested month or not a complete calendar month.
    """
    year, month = int(year), int(month)
    try:
        root = ElementTree.fromstring(_content_xml(data))
    except ElementTree.ParseError:
        raise ValueError("ridership file is not valid XML") from None
    tables = {t.get(_T + "name"): t for t in root.iter(_T + "table")}
    if ENTRY_SHEET not in tables:
        raise ValueError(f"ridership file has no {ENTRY_SHEET} sheet")
    entries, incomplete = _parse_sheet(tables[ENTRY_SHEET], year, month)
    if not entries:
        raise ValueError("ridership file contained no complete station")
    exits = {}
    if EXIT_SHEET in tables:
        try:
            exits, _ = _parse_sheet(tables[EXIT_SHEET], year, month)
        except ValueError:
            exits = {}  # exits are optional extra detail; entries are the measure
    return {
        "year": year, "month": month,
        "days": calendar.monthrange(year, month)[1],
        "entries": entries, "exits": exits, "incomplete": incomplete,
    }
