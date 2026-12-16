"""Rate deck loading and destination-prefix rate lookup.

Rating uses a **prefix trie** (nested ``dict``) rather than a flat list of
prefixes, so that longest-prefix-match lookup costs O(number of digits) --
about 15 dict lookups worst case -- regardless of how many thousands of
prefixes are in the deck. See README "Trade-offs" for why a trie was
chosen over a pre-compiled sorted numeric-range table (the alternative
used by some carrier-grade LCR engines): the trie is simpler to build
incrementally, trivially correct, and fast enough that in this pipeline
the per-row *parsing and I/O* cost dominates well before rate lookup does.

Longest-prefix-match semantics, in order of priority:

1. A longer (more specific) matching prefix always wins over a shorter one,
   regardless of carrier.
2. Among entries sharing the same (longest) prefix, a carrier-specific
   entry wins over the wildcard ("*") entry for that prefix.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Optional

WILDCARD_CARRIER = "*"


@dataclass(frozen=True)
class RateEntry:
    prefix: str
    carrier: str
    rate_micros_per_min: int
    increment_sec: int
    min_duration_sec: int
    connect_fee_micros: int
    currency: str
    effective_from: date


def _to_micros(amount_str: str) -> int:
    """Parse a decimal currency string (e.g. "0.0125") into integer micros.

    Uses ``Decimal`` rather than binary ``float`` so values such as
    ``"0.009350"`` convert exactly, and rounds half-up to the nearest micro
    when a rate has more than six decimal places.
    """
    try:
        amount = Decimal(amount_str.strip())
    except InvalidOperation as exc:
        raise ValueError(f"invalid decimal amount: {amount_str!r}") from exc
    micros = (amount * 1_000_000).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(micros)


class RateTable:
    """Prefix trie mapping (destination prefix, carrier) -> RateEntry."""

    def __init__(self) -> None:
        self._root: dict = {}
        self._entry_count = 0

    @classmethod
    def load_csv(cls, path: str) -> "RateTable":
        table = cls()
        with open(path, "r", newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            required = {
                "prefix", "carrier", "rate_per_min", "increment_sec",
                "min_duration_sec", "connect_fee", "currency", "effective_from",
            }
            missing = required - set(reader.fieldnames or [])
            if missing:
                raise ValueError(f"rate deck {path} is missing columns: {sorted(missing)}")
            for row in reader:
                entry = RateEntry(
                    prefix=row["prefix"].strip(),
                    carrier=row["carrier"].strip() or WILDCARD_CARRIER,
                    rate_micros_per_min=_to_micros(row["rate_per_min"]),
                    increment_sec=int(row["increment_sec"]),
                    min_duration_sec=int(row["min_duration_sec"]),
                    connect_fee_micros=_to_micros(row["connect_fee"]),
                    currency=row["currency"].strip(),
                    effective_from=datetime.strptime(
                        row["effective_from"].strip(), "%Y-%m-%d"
                    ).date(),
                )
                table.add(entry)
        return table

    def add(self, entry: RateEntry) -> None:
        node = self._root
        for digit in entry.prefix:
            node = node.setdefault(digit, {})
        node.setdefault("$", {})[entry.carrier] = entry
        self._entry_count += 1

    def __len__(self) -> int:
        return self._entry_count

    def match(self, destination: str, carrier: str) -> Optional[RateEntry]:
        """Return the best matching RateEntry, or None if no prefix matches."""
        node = self._root
        best: Optional[RateEntry] = None
        for digit in destination:
            nxt = node.get(digit)
            if nxt is None:
                break
            node = nxt
            entries = node.get("$")
            if entries:
                candidate = entries.get(carrier) or entries.get(WILDCARD_CARRIER)
                if candidate is not None:
                    best = candidate
        return best
