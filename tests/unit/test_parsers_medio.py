from datetime import datetime

import pytest

from cdr_billing.errors import MalformedCDRError
from cdr_billing.models import CallDisposition, MalformedReason
from cdr_billing.parsers.medio import MedioParser

VALID_LINE = (
    "10|CALL-0001|CARR-001|CARR-002|14155550123|447911123456|"
    "20260821120000|20260821120003|20260821120203|120|1|TG-IN-1|TG-OUT-9|16"
)


@pytest.fixture
def parser():
    return MedioParser()


def test_parses_valid_line(parser):
    cdr = parser.parse_line(VALID_LINE, "sample.cdr", 1)
    assert cdr.call_id == "CALL-0001"
    assert cdr.orig_carrier == "CARR-001"
    assert cdr.term_carrier == "CARR-002"
    assert cdr.source_number == "14155550123"
    assert cdr.destination_number == "447911123456"
    assert cdr.start_time == datetime(2026, 8, 21, 12, 0, 0)
    assert cdr.answer_time == datetime(2026, 8, 21, 12, 0, 3)
    assert cdr.end_time == datetime(2026, 8, 21, 12, 2, 3)
    assert cdr.duration_sec == 120
    assert cdr.disposition == CallDisposition.ANSWERED.value


def test_unanswered_call_has_none_answer_time(parser):
    line = VALID_LINE.replace("20260821120003", "0").replace("|1|", "|2|")
    cdr = parser.parse_line(line, "sample.cdr", 1)
    assert cdr.answer_time is None
    assert cdr.disposition == CallDisposition.NO_ANSWER.value


def test_unknown_disposition_code_maps_to_unknown(parser):
    line = VALID_LINE.replace("|1|", "|99|")
    cdr = parser.parse_line(line, "sample.cdr", 1)
    assert cdr.disposition == CallDisposition.UNKNOWN.value


def test_field_count_mismatch_raises(parser):
    line = "10|CALL-0001|CARR-001"
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line(line, "sample.cdr", 1)
    assert exc_info.value.reason == MalformedReason.FIELD_COUNT_MISMATCH.value


def test_bad_timestamp_raises(parser):
    line = VALID_LINE.replace("20260821120000", "notadate")
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line(line, "sample.cdr", 1)
    assert exc_info.value.reason == MalformedReason.BAD_TIMESTAMP.value


def test_bad_duration_raises(parser):
    line = VALID_LINE.replace("|120|", "|not-a-number|")
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line(line, "sample.cdr", 1)
    assert exc_info.value.reason == MalformedReason.BAD_DURATION.value


def test_negative_duration_raises(parser):
    line = VALID_LINE.replace("|120|", "|-5|")
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line(line, "sample.cdr", 1)
    assert exc_info.value.reason == MalformedReason.BAD_DURATION.value


def test_bad_number_raises(parser):
    line = VALID_LINE.replace("14155550123", "not-a-number")
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line(line, "sample.cdr", 1)
    assert exc_info.value.reason == MalformedReason.BAD_NUMBER.value


def test_empty_line_raises(parser):
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line("", "sample.cdr", 1)
    assert exc_info.value.reason == MalformedReason.EMPTY_LINE.value


def test_header_detection(parser):
    assert parser.is_header("record_type|call_id|...")
    assert not parser.is_header(VALID_LINE)
