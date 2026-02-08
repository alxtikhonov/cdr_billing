"""Parser for Medio-style CDR export files.

Format (documented assumption -- see README "Known limitations"; exact
Medio field layouts vary by deployment/version, adjust ``FIELD_COUNT`` and
the indices below to match your real export spec):

Pipe-delimited, one record per line, no header row::

    record_type|call_id|orig_carrier|term_carrier|ani|dnis|start_time|
    answer_time|end_time|duration|disposition_code|orig_trunk_group|
    term_trunk_group|release_cause

* ``start_time`` / ``answer_time`` / ``end_time`` are ``YYYYMMDDHHMMSS``,
  assumed UTC.
* ``answer_time`` is the literal string ``"0"`` for unanswered calls.
* ``duration`` is talk time in whole seconds (answer -> end), ``0`` for
  unanswered calls.
* ``disposition_code`` is a small integer, mapped via ``DISPOSITION_MAP``.
"""
from __future__ import annotations

from cdr_billing.errors import MalformedCDRError
from cdr_billing.models import CallDisposition, MalformedReason, NormalizedCDR, SwitchVendor
from cdr_billing.parsers.base import (
    BaseParser,
    normalize_number,
    parse_duration,
    parse_optional_timestamp,
    parse_timestamp,
    require_field_count,
)

FIELD_COUNT = 14
TIMESTAMP_FMT = "%Y%m%d%H%M%S"
UNANSWERED_SENTINELS = ("0", "", "00000000000000")

DISPOSITION_MAP = {
    "1": CallDisposition.ANSWERED.value,
    "2": CallDisposition.NO_ANSWER.value,
    "3": CallDisposition.BUSY.value,
    "4": CallDisposition.FAILED.value,
    "5": CallDisposition.CONGESTION.value,
}

(
    IDX_RECORD_TYPE,
    IDX_CALL_ID,
    IDX_ORIG_CARRIER,
    IDX_TERM_CARRIER,
    IDX_ANI,
    IDX_DNIS,
    IDX_START,
    IDX_ANSWER,
    IDX_END,
    IDX_DURATION,
    IDX_DISPOSITION,
    IDX_ORIG_TG,
    IDX_TERM_TG,
    IDX_RELEASE_CAUSE,
) = range(FIELD_COUNT)


class MedioParser(BaseParser):
    name = "medio"

    def is_header(self, line: str) -> bool:
        return line.startswith("record_type|") or line.startswith("#")

    def parse_line(self, line: str, source_file: str, source_line: int) -> NormalizedCDR:
        stripped = line.rstrip("\r\n")
        if not stripped:
            raise MalformedCDRError(MalformedReason.EMPTY_LINE.value, "blank line")

        fields = stripped.split("|")
        require_field_count(fields, FIELD_COUNT, stripped)

        call_id = fields[IDX_CALL_ID].strip()
        if not call_id:
            raise MalformedCDRError(
                MalformedReason.FIELD_COUNT_MISMATCH.value, "empty call_id", stripped
            )

        source_number = normalize_number(fields[IDX_ANI])
        destination_number = normalize_number(fields[IDX_DNIS])

        start_time = parse_timestamp(fields[IDX_START], TIMESTAMP_FMT)
        answer_time = parse_optional_timestamp(
            fields[IDX_ANSWER], TIMESTAMP_FMT, UNANSWERED_SENTINELS
        )
        end_time = parse_timestamp(fields[IDX_END], TIMESTAMP_FMT)
        duration_sec = parse_duration(fields[IDX_DURATION])

        disposition = DISPOSITION_MAP.get(
            fields[IDX_DISPOSITION].strip(), CallDisposition.UNKNOWN.value
        )

        return NormalizedCDR(
            call_id=call_id,
            vendor=SwitchVendor.MEDIO.value,
            orig_carrier=fields[IDX_ORIG_CARRIER].strip(),
            term_carrier=fields[IDX_TERM_CARRIER].strip(),
            source_number=source_number,
            destination_number=destination_number,
            start_time=start_time,
            answer_time=answer_time,
            end_time=end_time,
            duration_sec=duration_sec,
            disposition=disposition,
            orig_trunk_group=fields[IDX_ORIG_TG].strip(),
            term_trunk_group=fields[IDX_TERM_TG].strip(),
            release_cause=fields[IDX_RELEASE_CAUSE].strip(),
            source_file=source_file,
            source_line=source_line,
        )
