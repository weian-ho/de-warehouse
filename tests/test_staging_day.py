"""T073: day completeness checks and the daily-file download. No database, no network, no Airflow."""

import hashlib
from datetime import UTC, date, datetime

import pytest
import responses

from warehouse.bulk import bulk_url, download_day, missing_file_error
from warehouse.errors import PermanentError, TransientError
from warehouse.validate import FAIL, PASS, DayEvidence, check_day, day_proven_by_staging

D = date(2024, 12, 10)


LO = 1_733_788_800_000_000  # 2024-12-10 00:00 UTC in µs
HI = LO + 86_400_000_000
NEAR_PREV, NEAR_NEXT = LO - 1_000_000, HI + 1_000_000  # 1 s before / after the day: adjacent days
FAR_PREV, FAR_NEXT = LO - 30 * 86_400_000_000, HI + 30 * 86_400_000_000  # 30 days away


def ev(rows, min_id, max_id, prev_id, next_id, prev_ts=NEAR_PREV, next_ts=NEAR_NEXT) -> DayEvidence:
    return DayEvidence(D, rows, min_id, max_id, prev_id, next_id, prev_ts, next_ts)


# ---- check_day: is the day correct? (validate_staging) ------------------------------------------
@pytest.mark.parametrize(
    "evidence, expected",
    [
        (ev(100, 1000, 1099, 999, 1100), [PASS, PASS, PASS]),  # complete, both edges join
        (ev(99, 1000, 1099, 999, 1100), [FAIL, PASS, PASS]),  # hole inside
        (ev(100, 1001, 1100, 999, 1101), [PASS, FAIL, PASS]),  # first trade of the day missing (T067)
        (ev(100, 1000, 1099, 999, 1101), [PASS, PASS, FAIL]),  # last trade of the day missing
        (ev(100, 1000, 1099, None, None), [PASS, PASS, PASS]),  # no neighbours: edges not checkable
        (ev(0, None, None, 999, 1000), [FAIL, FAIL, FAIL]),  # no trades at all
        # neighbours weeks away: the missing ids are a coverage gap OUTSIDE the day, not checkable
        (ev(100, 1000, 1099, 500, 1100, prev_ts=FAR_PREV), [PASS, PASS, PASS]),  # the 2026-12-18 case
        (ev(100, 1000, 1099, 999, 5000, next_ts=FAR_NEXT), [PASS, PASS, PASS]),
        # ... but a gap to a neighbour on the ADJACENT day is still caught
        (ev(100, 1000, 1099, 500, 1100, prev_ts=NEAR_PREV), [PASS, FAIL, PASS]),
    ],
)
def test_check_day(evidence, expected):
    assert [r.status for r in check_day("BTCUSDT/2024-12-10", evidence)] == expected


# ---- day_proven_by_staging: has the REST tail passed through the whole day? (ensure_staging) -------
@pytest.mark.parametrize(
    "evidence, proven",
    [
        (ev(100, 1000, 1099, 999, 1100), True),
        (ev(100, 1000, 1099, None, 1100), False),  # nothing before: the tail may have started mid-day
        (ev(100, 1001, 1100, 999, 1101), False),  # a neighbour exists but doesn't join (first trade missing)
        (ev(100, 1000, 1099, 999, 1101), False),  # ... or the last trade is missing
        (ev(100, 1000, 1099, 500, 1100, prev_ts=FAR_PREV), False),  # far neighbour: not proven, load the file
        (ev(100, 1000, 1099, 999, None), False),  # nothing after: the day may not be over in staging
        (ev(99, 1000, 1099, 999, 1100), False),
        (ev(0, None, None, 999, 1000), False),
    ],
)
def test_day_proven_by_staging(evidence, proven):
    assert day_proven_by_staging(evidence) is proven


# ---- a missing daily file: late or never? ------------------------------------------------------
def test_missing_file_is_transient_while_it_may_still_be_published():
    now = datetime(2024, 12, 11, 3, 0, tzinfo=UTC)  # D + 1 day + 3 h
    assert isinstance(missing_file_error("BTCUSDT", D, now), TransientError)


def test_missing_file_is_permanent_once_overdue():
    now = datetime(2024, 12, 13, 0, 0, tzinfo=UTC)  # D + 1 day + 48 h: due
    assert isinstance(missing_file_error("BTCUSDT", D, now), PermanentError)


# ---- download_day ---------------------------------------------------------------------------
BASE = "https://bulk.example"
URL = bulk_url(BASE, "BTCUSDT", D)
ZIP = b"PK fake zip bytes"
RECENT = datetime(2024, 12, 11, 3, 0, tzinfo=UTC)
OLD = datetime(2025, 6, 1, tzinfo=UTC)


def checksum(body: bytes = ZIP) -> str:
    return f"{hashlib.sha256(body).hexdigest()}  BTCUSDT-aggTrades-2024-12-10.zip\n"


@responses.activate
def test_download_verifies_checksum_and_keeps_bronze_copy(tmp_path):
    responses.get(URL + ".CHECKSUM", body=checksum())
    responses.get(URL, body=ZIP)
    path = download_day(BASE, "BTCUSDT", D, tmp_path, now=RECENT)
    assert path.read_bytes() == ZIP
    assert path.with_name(path.name + ".CHECKSUM").is_file()
    assert sorted(p.name for p in tmp_path.iterdir()) == [path.name, path.name + ".CHECKSUM"]  # no .part left


@responses.activate
def test_corrupted_download_never_appears_under_its_real_name(tmp_path):
    responses.get(URL + ".CHECKSUM", body=checksum(b"something else"))
    responses.get(URL, body=ZIP)
    with pytest.raises(TransientError, match="sha256 mismatch"):
        download_day(BASE, "BTCUSDT", D, tmp_path, now=RECENT)
    assert list(tmp_path.iterdir()) == []  # neither the zip nor the .part: backfill can trust is_file()


@pytest.mark.parametrize("status", [403, 404])
@pytest.mark.parametrize("now, error", [(RECENT, TransientError), (OLD, PermanentError)])
@responses.activate
def test_missing_file_classified_by_age(tmp_path, status, now, error):
    responses.get(URL + ".CHECKSUM", status=status)
    with pytest.raises(error):
        download_day(BASE, "BTCUSDT", D, tmp_path, now=now)


@responses.activate
def test_server_error_is_transient(tmp_path):
    responses.get(URL + ".CHECKSUM", status=503)
    with pytest.raises(TransientError):
        download_day(BASE, "BTCUSDT", D, tmp_path, now=OLD)


@responses.activate
def test_already_downloaded_file_is_reused_without_network(tmp_path):
    (tmp_path / "BTCUSDT-aggTrades-2024-12-10.zip").write_bytes(ZIP)
    path = download_day(BASE, "BTCUSDT", D, tmp_path, now=RECENT)  # no responses registered: any call fails
    assert path.read_bytes() == ZIP
