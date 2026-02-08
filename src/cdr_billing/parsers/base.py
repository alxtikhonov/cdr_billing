"""Shared parser interface and validation helpers.

Each vendor parser is a small, stateless class that turns one raw CDR line
into a :class:`~cdr_billing.models.NormalizedCDR`, or raises
:class:`~cdr_billing.errors.MalformedCDRError`. Keeping parsers stateless
and side-effect free means they can be freely shared across worker
processes and unit-tested in complete isolation from I/O.
"""
from __future__ import annotations

import abc
from datetime import datetime
from typing import Optional

from cdr_billing.errors import MalformedCDRError
from cdr_billing.models import MalformedReason, NormalizedCDR

# Phone numbers are normalized to bare digit strings (no '+', no separators).
_MIN_NUMBER_LEN = 5
_MAX_NUMBER_LEN = 15


class BaseParser(abc.ABC):
    """Interface implemented by every vendor-specific CDR parser."""

    #: short machine-readable name, e.g. "medio" / "sonus"
    name: str = "base"

    @abc.abstractmethod
    def parse_line(self, line: str, source_file: str, source_line: int) -> NormalizedCDR:
        """Parse a single raw line into a NormalizedCDR.

        Raises:
            MalformedCDRError: if the line cannot be parsed or fails
                validation.
        """
        raise NotImplementedError

    def is_header(self, line: str) -> bool:
        """Return True if ``line`` is a header row that should be skipped."""
        return False


def normalize_number(raw: str) -> str:
    """Strip common formatting from a phone number and validate its shape.

    Raises:
        MalformedCDRError: if what remains isn't a plausible E.164-style
            digit string.
    """
    digits = raw.strip()
    if digits.startswith("+"):
        digits = digits[1:]
    digits = digits.replace(" ", "").replace("-", "")
    if not digits.isdigit() or not (_MIN_NUMBER_LEN <= len(digits) <= _MAX_NUMBER_LEN):
        raise MalformedCDRError(
            MalformedReason.BAD_NUMBER.value, f"invalid phone number: {raw!r}", raw
        )
    return digits


def parse_duration(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as exc:
        raise MalformedCDRError(
            MalformedReason.BAD_DURATION.value, f"duration is not an integer: {raw!r}"
        ) from exc
    if value < 0:
        raise MalformedCDRError(
            MalformedReason.BAD_DURATION.value, f"negative duration: {value}"
        )
    return value


def parse_timestamp(raw: str, fmt: str) -> datetime:
    try:
        return datetime.strptime(raw, fmt)
    except ValueError as exc:
        raise MalformedCDRError(
            MalformedReason.BAD_TIMESTAMP.value,
            f"timestamp {raw!r} does not match format {fmt!r}",
        ) from exc


def parse_optional_timestamp(raw: str, fmt: str, empty_sentinels: tuple) -> Optional[datetime]:
    if raw in empty_sentinels:
        return None
    return parse_timestamp(raw, fmt)


def require_field_count(fields, expected: int, raw_line: str) -> None:
    if len(fields) != expected:
        raise MalformedCDRError(
            MalformedReason.FIELD_COUNT_MISMATCH.value,
            f"expected {expected} fields, got {len(fields)}",
            raw_line,
        )
