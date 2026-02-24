"""Vendor-agnostic data models shared across the pipeline.

Design notes (see README "Trade-offs" section for the full rationale):

* ``NormalizedCDR`` and ``RatedCDR`` use ``@dataclass`` combined with a
  hand-written ``__slots__`` tuple. Plain dataclasses store attributes in a
  per-instance ``__dict__``, which is expensive at 100M-row scale (roughly
  4-5x the memory of an equivalent ``__slots__`` object, plus slower
  attribute access). Manually declaring ``__slots__`` alongside
  ``@dataclass`` is safe here because none of the fields have default
  values (a class-level default would collide with the slot descriptor).
  This pattern works unchanged on Python 3.9 -- the native
  ``@dataclass(slots=True)`` keyword argument only exists from 3.10 onward.

* Money is represented as integer "micros" (1 currency unit == 1_000_000
  micros), not ``float`` or ``decimal.Decimal``. Floats accumulate rounding
  error across hundreds of millions of additions; ``Decimal`` is correct
  but roughly an order of magnitude slower in tight loops. Fixed-point
  integer arithmetic is exact and fast, and is the same technique used by
  several large-scale ad-billing systems.
"""
from __future__ import annotations

import enum
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


class SwitchVendor(str, enum.Enum):
    MEDIO = "MEDIO"
    SONUS = "SONUS"


class CallDisposition(str, enum.Enum):
    ANSWERED = "ANSWERED"
    NO_ANSWER = "NO_ANSWER"
    BUSY = "BUSY"
    FAILED = "FAILED"
    CONGESTION = "CONGESTION"
    UNKNOWN = "UNKNOWN"


class MalformedReason(str, enum.Enum):
    FIELD_COUNT_MISMATCH = "FIELD_COUNT_MISMATCH"
    BAD_TIMESTAMP = "BAD_TIMESTAMP"
    BAD_DURATION = "BAD_DURATION"
    BAD_NUMBER = "BAD_NUMBER"
    EMPTY_LINE = "EMPTY_LINE"
    UNKNOWN_FORMAT = "UNKNOWN_FORMAT"
    ENCODING_ERROR = "ENCODING_ERROR"


class QuarantineReason(str, enum.Enum):
    """Reasons a syntactically valid CDR can still fail to be billed."""

    DUPLICATE = "DUPLICATE"
    NO_RATE_FOUND = "NO_RATE_FOUND"
    NO_PEER_AVAILABLE = "NO_PEER_AVAILABLE"


@dataclass
class NormalizedCDR:
    """A single call detail record, normalized from any vendor format."""

    __slots__ = (
        "call_id",
        "vendor",
        "orig_carrier",
        "term_carrier",
        "source_number",
        "destination_number",
        "start_time",
        "answer_time",
        "end_time",
        "duration_sec",
        "disposition",
        "orig_trunk_group",
        "term_trunk_group",
        "release_cause",
        "source_file",
        "source_line",
    )

    call_id: str
    vendor: str
    orig_carrier: str
    term_carrier: str
    source_number: str
    destination_number: str
    start_time: datetime
    answer_time: Optional[datetime]
    end_time: datetime
    duration_sec: int
    disposition: str
    orig_trunk_group: str
    term_trunk_group: str
    release_cause: str
    source_file: str
    source_line: int


@dataclass
class RatedCDR:
    """A ``NormalizedCDR`` enriched with rating, routing and margin data."""

    __slots__ = (
        "cdr",
        "matched_prefix",
        "rate_micros_per_min",
        "increment_sec",
        "min_duration_sec",
        "billed_seconds",
        "connect_fee_micros",
        "charge_micros",
        "currency",
        "term_peer",
        "cost_micros_per_min",
        "cost_micros",
        "margin_micros",
    )

    cdr: NormalizedCDR
    matched_prefix: str
    rate_micros_per_min: int
    increment_sec: int
    min_duration_sec: int
    billed_seconds: int
    connect_fee_micros: int
    charge_micros: int
    currency: str
    term_peer: str
    cost_micros_per_min: int
    cost_micros: int
    margin_micros: int


@dataclass
class MalformedRecord:
    """A raw line that could not be parsed into a ``NormalizedCDR``."""

    raw_line: str
    reason: str
    detail: str
    source_file: str
    source_line: int


@dataclass
class QuarantinedCDR:
    """A syntactically valid CDR that was excluded from billing."""

    cdr: NormalizedCDR
    reason: str
    detail: str = ""


@dataclass
class ShardStats:
    """Per-shard processing counters, merged by the pipeline reducer."""

    file_path: str = ""
    shard_index: int = -1
    lines_read: int = 0
    parsed_ok: int = 0
    malformed: int = 0
    duplicates: int = 0
    unrated: int = 0
    no_peer: int = 0
    cost_unknown: int = 0
    rated_ok: int = 0
    elapsed_sec: float = 0.0
    malformed_by_reason: dict = field(default_factory=dict)

    def merge(self, other: "ShardStats") -> None:
        self.lines_read += other.lines_read
        self.parsed_ok += other.parsed_ok
        self.malformed += other.malformed
        self.duplicates += other.duplicates
        self.unrated += other.unrated
        self.no_peer += other.no_peer
        self.cost_unknown += other.cost_unknown
        self.rated_ok += other.rated_ok
        self.elapsed_sec = max(self.elapsed_sec, other.elapsed_sec)
        for reason, count in other.malformed_by_reason.items():
            self.malformed_by_reason[reason] = self.malformed_by_reason.get(reason, 0) + count
