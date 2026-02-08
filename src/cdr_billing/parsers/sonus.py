"""Parser for Sonus (Ribbon) SBC-style CDR export files.

Format (documented assumption -- see README "Known limitations"; exact
Sonus field layouts vary by platform/software version, adjust
``FIELD_COUNT`` and the indices below to match your real export spec):

CSV with a header row::

    GlobalCallID,CallId,IngressPeer,EgressPeer,CallingNumber,CalledNumber,
    StartTime,ConnectTime,ReleaseTime,Duration,TerminationCause,
    IngressTrunkGroup,EgressTrunkGroup,SIPResponseCode

* Timestamps are ISO-8601 UTC with a trailing ``Z``
  (``2026-08-21T14:03:11Z``).
* ``ConnectTime`` is empty for calls that were never answered.
* ``Duration`` is talk time in whole seconds (connect -> release).
* ``CallId`` (not ``GlobalCallID``) is treated as the per-leg unique
  identifier used for rating/dedup, since a single ``GlobalCallID`` can
  span an ingress and an egress leg on a B2BUA.

We use the stdlib ``csv`` module (not ``str.split(",")``) so that quoted
fields containing commas (e.g. free-text peer names) are handled
correctly; see the README Trade-offs section for the throughput cost of
that choice.
"""
from __future__ import annotations

import csv
import io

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
TIMESTAMP_FMT = "%Y-%m-%dT%H:%M:%SZ"
UNANSWERED_SENTINELS = ("", "0")
HEADER_PREFIX = "GlobalCallID,"

TERMINATION_CAUSE_MAP = {
    "NORMAL_CLEARING": CallDisposition.ANSWERED.value,
    "NO_ANSWER": CallDisposition.NO_ANSWER.value,
    "USER_BUSY": CallDisposition.BUSY.value,
    "CALL_REJECTED": CallDisposition.FAILED.value,
    "NETWORK_CONGESTION": CallDisposition.CONGESTION.value,
}

(
    IDX_GLOBAL_CALL_ID,
    IDX_CALL_ID,
    IDX_INGRESS_PEER,
    IDX_EGRESS_PEER,
    IDX_CALLING_NUMBER,
    IDX_CALLED_NUMBER,
    IDX_START_TIME,
    IDX_CONNECT_TIME,
    IDX_RELEASE_TIME,
    IDX_DURATION,
    IDX_TERMINATION_CAUSE,
    IDX_INGRESS_TG,
    IDX_EGRESS_TG,
    IDX_SIP_RESPONSE_CODE,
) = range(FIELD_COUNT)


class SonusParser(BaseParser):
    name = "sonus"

    def is_header(self, line: str) -> bool:
        return line.startswith(HEADER_PREFIX)

    def parse_line(self, line: str, source_file: str, source_line: int) -> NormalizedCDR:
        stripped = line.rstrip("\r\n")
        if not stripped:
            raise MalformedCDRError(MalformedReason.EMPTY_LINE.value, "blank line")

        try:
            fields = next(csv.reader(io.StringIO(stripped)))
        except csv.Error as exc:
            raise MalformedCDRError(
                MalformedReason.UNKNOWN_FORMAT.value, f"CSV parse error: {exc}", stripped
            ) from exc

        require_field_count(fields, FIELD_COUNT, stripped)

        call_id = fields[IDX_CALL_ID].strip()
        if not call_id:
            raise MalformedCDRError(
                MalformedReason.FIELD_COUNT_MISMATCH.value, "empty CallId", stripped
            )

        source_number = normalize_number(fields[IDX_CALLING_NUMBER])
        destination_number = normalize_number(fields[IDX_CALLED_NUMBER])

        start_time = parse_timestamp(fields[IDX_START_TIME], TIMESTAMP_FMT)
        answer_time = parse_optional_timestamp(
            fields[IDX_CONNECT_TIME], TIMESTAMP_FMT, UNANSWERED_SENTINELS
        )
        end_time = parse_timestamp(fields[IDX_RELEASE_TIME], TIMESTAMP_FMT)
        duration_sec = parse_duration(fields[IDX_DURATION])

        disposition = TERMINATION_CAUSE_MAP.get(
            fields[IDX_TERMINATION_CAUSE].strip(), CallDisposition.UNKNOWN.value
        )

        return NormalizedCDR(
            call_id=call_id,
            vendor=SwitchVendor.SONUS.value,
            orig_carrier=fields[IDX_INGRESS_PEER].strip(),
            term_carrier=fields[IDX_EGRESS_PEER].strip(),
            source_number=source_number,
            destination_number=destination_number,
            start_time=start_time,
            answer_time=answer_time,
            end_time=end_time,
            duration_sec=duration_sec,
            disposition=disposition,
            orig_trunk_group=fields[IDX_INGRESS_TG].strip(),
            term_trunk_group=fields[IDX_EGRESS_TG].strip(),
            release_cause=fields[IDX_SIP_RESPONSE_CODE].strip(),
            source_file=source_file,
            source_line=source_line,
        )
