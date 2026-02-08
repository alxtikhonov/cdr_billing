from datetime import datetime

import pytest

from cdr_billing.errors import MalformedCDRError
from cdr_billing.models import CallDisposition, MalformedReason
from cdr_billing.parsers.sonus import SonusParser

HEADER = (
    "GlobalCallID,CallId,IngressPeer,EgressPeer,CallingNumber,CalledNumber,"
    "StartTime,ConnectTime,ReleaseTime,Duration,TerminationCause,"
    "IngressTrunkGroup,EgressTrunkGroup,SIPResponseCode"
)
VALID_LINE = (
    "GCID-9001,CALL-9001,PEER-IN-1,PEER-OUT-2,14155550123,447911123456,"
    "2026-08-21T12:00:00Z,2026-08-21T12:00:03Z,2026-08-21T12:02:03Z,120,"
    "NORMAL_CLEARING,TG-IN-1,TG-OUT-9,200"
)


@pytest.fixture
def parser():
    return SonusParser()


def test_parses_valid_line(parser):
    cdr = parser.parse_line(VALID_LINE, "sample.csv", 2)
    assert cdr.call_id == "CALL-9001"
    assert cdr.orig_carrier == "PEER-IN-1"
    assert cdr.term_carrier == "PEER-OUT-2"
    assert cdr.start_time == datetime(2026, 8, 21, 12, 0, 0)
    assert cdr.answer_time == datetime(2026, 8, 21, 12, 0, 3)
    assert cdr.duration_sec == 120
    assert cdr.disposition == CallDisposition.ANSWERED.value


def test_unanswered_call(parser):
    line = VALID_LINE.replace("2026-08-21T12:00:03Z", "").replace(
        "NORMAL_CLEARING", "NO_ANSWER"
    )
    cdr = parser.parse_line(line, "sample.csv", 2)
    assert cdr.answer_time is None
    assert cdr.disposition == CallDisposition.NO_ANSWER.value


def test_header_is_skipped(parser):
    assert parser.is_header(HEADER)
    assert not parser.is_header(VALID_LINE)


def test_field_count_mismatch(parser):
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line("GCID-1,CALL-1,PEER-A", "sample.csv", 1)
    assert exc_info.value.reason == MalformedReason.FIELD_COUNT_MISMATCH.value


def test_bad_timestamp(parser):
    line = VALID_LINE.replace("2026-08-21T12:00:00Z", "banana")
    with pytest.raises(MalformedCDRError) as exc_info:
        parser.parse_line(line, "sample.csv", 1)
    assert exc_info.value.reason == MalformedReason.BAD_TIMESTAMP.value


def test_unknown_termination_cause_maps_unknown(parser):
    line = VALID_LINE.replace("NORMAL_CLEARING", "SOME_WEIRD_CAUSE")
    cdr = parser.parse_line(line, "sample.csv", 1)
    assert cdr.disposition == CallDisposition.UNKNOWN.value


def test_quoted_csv_field_with_comma(parser):
    line = VALID_LINE.replace("PEER-IN-1", '"PEER, IN, 1"')
    cdr = parser.parse_line(line, "sample.csv", 1)
    assert cdr.orig_carrier == "PEER, IN, 1"
