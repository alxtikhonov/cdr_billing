"""Parser lookup and best-effort format auto-detection."""
from __future__ import annotations

from typing import Optional

from cdr_billing.parsers.base import BaseParser
from cdr_billing.parsers.medio import MedioParser
from cdr_billing.parsers.sonus import SonusParser

PARSERS = {
    "medio": MedioParser(),
    "sonus": SonusParser(),
}


def get_parser(name: str) -> BaseParser:
    try:
        return PARSERS[name.lower()]
    except KeyError as exc:
        raise ValueError(
            f"unknown CDR format {name!r}; known formats: {sorted(PARSERS)}"
        ) from exc


def sniff_format(first_non_empty_line: str) -> Optional[str]:
    """Best-effort format detection from a single sample line.

    This is a convenience for ad-hoc use (e.g. a drag-and-drop file
    somewhere). Production ingestion should always pass ``--format``
    explicitly rather than rely on sniffing, since a malformed first line
    could cause an entire file to be misrouted to the wrong parser.
    """
    line = first_non_empty_line.strip()
    if not line:
        return None
    if line.startswith("GlobalCallID,"):
        return "sonus"
    if line.count("|") >= 10:
        return "medio"
    return None
