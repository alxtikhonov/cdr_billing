from datetime import date, datetime

import pytest

from cdr_billing.errors import NoRouteFoundError
from cdr_billing.models import CallDisposition, NormalizedCDR, SwitchVendor
from cdr_billing.rating.engine import RatingEngine
from cdr_billing.rating.rate_table import RateTable
from tests.unit.test_rate_table import make_entry


def _cdr(duration_sec=125, disposition=CallDisposition.ANSWERED.value, destination="447911123456"):
    return NormalizedCDR(
        call_id="c1",
        vendor=SwitchVendor.MEDIO.value,
        orig_carrier="CARR-001",
        term_carrier="CARR-002",
        source_number="14155550000",
        destination_number=destination,
        start_time=datetime(2026, 1, 1, 0, 0, 0),
        answer_time=datetime(2026, 1, 1, 0, 0, 3),
        end_time=datetime(2026, 1, 1, 0, 2, 8),
        duration_sec=duration_sec,
        disposition=disposition,
        orig_trunk_group="TG1",
        term_trunk_group="TG2",
        release_cause="16",
        source_file="f.cdr",
        source_line=1,
    )


@pytest.fixture
def engine():
    table = RateTable()
    table.add(make_entry("44", rate="0.02", increment=60, min_dur=0, connect_fee="0.00"))
    table.add(make_entry("1", rate="0.01", increment=6, min_dur=6, connect_fee="0.005"))
    return RatingEngine(table)


def test_answered_call_billed_per_minute_increment(engine):
    # 125s duration, 60s increment -> billed 180s (3 minutes)
    rated = engine.rate(_cdr(duration_sec=125, destination="447911123456"))
    assert rated.billed_seconds == 180
    assert rated.charge_micros == 3 * 20000  # 3 min * 0.02 USD/min in micros


def test_unanswered_call_has_zero_charge(engine):
    rated = engine.rate(_cdr(duration_sec=0, disposition=CallDisposition.NO_ANSWER.value,
                              destination="447911123456"))
    assert rated.billed_seconds == 0
    assert rated.charge_micros == 0
    # still prefix-matched for reporting purposes
    assert rated.matched_prefix == "44"


def test_min_duration_floor_applied(engine):
    # 2s actual duration, min_duration=6, increment=6 -> billed 6s
    rated = engine.rate(_cdr(duration_sec=2, destination="14155550000"))
    assert rated.billed_seconds == 6


def test_increment_rounding_up(engine):
    # 7s duration, increment=6, min=6 -> rounds up to 12s
    rated = engine.rate(_cdr(duration_sec=7, destination="14155550000"))
    assert rated.billed_seconds == 12


def test_connect_fee_applied_on_answer(engine):
    rated = engine.rate(_cdr(duration_sec=6, destination="14155550000"))
    assert rated.connect_fee_micros == 5000
    expected_minute_charge = round(6 / 60 * 10000)
    assert rated.charge_micros == 5000 + expected_minute_charge


def test_no_route_found_raises(engine):
    with pytest.raises(NoRouteFoundError):
        engine.rate(_cdr(destination="99999999999"))


def test_money_math_is_pure_integer(engine):
    rated = engine.rate(_cdr(duration_sec=600, destination="447911123456"))
    assert isinstance(rated.charge_micros, int)
    assert isinstance(rated.billed_seconds, int)


def test_effective_dated_rate_uses_call_start_date():
    table = RateTable()
    table.add(make_entry("44", rate="0.02", effective_from=date(2025, 1, 1)))
    table.add(make_entry("44", rate="0.05", effective_from=date(2026, 2, 1)))
    engine = RatingEngine(table)

    january = _cdr(duration_sec=60, destination="447911123456")
    january.start_time = datetime(2026, 1, 31, 23, 59, 59)
    assert engine.rate(january).rate_micros_per_min == 20000

    february = _cdr(duration_sec=60, destination="447911123456")
    february.start_time = datetime(2026, 2, 1, 0, 0, 0)
    assert engine.rate(february).rate_micros_per_min == 50000


def test_effective_dated_rate_before_first_version_has_no_route():
    table = RateTable()
    table.add(make_entry("44", rate="0.02", effective_from=date(2025, 1, 1)))
    engine = RatingEngine(table)

    cdr = _cdr(duration_sec=60, destination="447911123456")
    cdr.start_time = datetime(2024, 12, 31, 23, 59, 59)
    with pytest.raises(NoRouteFoundError):
        engine.rate(cdr)
