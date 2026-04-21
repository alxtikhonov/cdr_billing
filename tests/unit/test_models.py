from datetime import datetime

from cdr_billing.models import (
    CallDisposition,
    NormalizedCDR,
    ShardStats,
    SwitchVendor,
)


def _cdr(**overrides):
    base = dict(
        call_id="abc-123",
        vendor=SwitchVendor.MEDIO.value,
        orig_carrier="CARR-001",
        term_carrier="CARR-002",
        source_number="14155550000",
        destination_number="447911123456",
        start_time=datetime(2026, 1, 1, 12, 0, 0),
        answer_time=datetime(2026, 1, 1, 12, 0, 3),
        end_time=datetime(2026, 1, 1, 12, 2, 3),
        duration_sec=120,
        disposition=CallDisposition.ANSWERED.value,
        orig_trunk_group="TG-1",
        term_trunk_group="TG-9",
        release_cause="16",
        source_file="test.cdr",
        source_line=1,
    )
    base.update(overrides)
    return NormalizedCDR(**base)


def test_normalized_cdr_has_slots_not_dict():
    cdr = _cdr()
    assert not hasattr(cdr, "__dict__")
    assert cdr.duration_sec == 120


def test_normalized_cdr_equality_from_dataclass():
    assert _cdr() == _cdr()
    assert _cdr(call_id="different") != _cdr()


def test_shard_stats_merge():
    a = ShardStats(lines_read=10, parsed_ok=8, malformed=2, malformed_by_reason={"BAD_NUMBER": 2})
    b = ShardStats(lines_read=5, parsed_ok=4, malformed=1,
                   malformed_by_reason={"BAD_NUMBER": 1, "BAD_DURATION": 1})
    a.merge(b)
    assert a.lines_read == 15
    assert a.parsed_ok == 12
    assert a.malformed == 3
    assert a.malformed_by_reason == {"BAD_NUMBER": 3, "BAD_DURATION": 1}
