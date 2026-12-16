"""Termination routing / peering (least-cost routing).

Conceptually this mirrors ``rating.rate_table`` (a destination-prefix
trie), but here each prefix node can carry *several* competing
termination peers, since real LCR needs a ranked candidate list, not a
single answer:

* Within a prefix node, candidates are ordered by ``(priority, cost)`` --
  a lower priority number is tried first regardless of cost (e.g. a
  "preferred/contracted" peer group), and cost breaks ties within a
  priority tier.
* Across prefix depths, the **most specific matching prefix is tried
  first**; if every peer at that depth is disabled or excluded (e.g.
  already tried and rejected, or over capacity), routing falls back to
  the next-less-specific prefix rather than failing outright. This models
  real-world LCR fallback (route to a specialized peer for a specific
  area code if possible, otherwise the peer covering the whole country).
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import FrozenSet, List, Optional


@dataclass(frozen=True)
class RouteEntry:
    prefix: str
    peer: str
    cost_micros_per_min: int
    priority: int
    enabled: bool


def _to_micros(amount_str: str) -> int:
    """Parse a decimal currency string into integer micros without binary floats."""
    try:
        amount = Decimal(amount_str.strip())
    except InvalidOperation as exc:
        raise ValueError(f"invalid decimal amount: {amount_str!r}") from exc
    micros = (amount * 1_000_000).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(micros)


class RoutingTable:
    def __init__(self) -> None:
        self._root: dict = {}
        self._entry_count = 0

    @classmethod
    def load_csv(cls, path: str) -> "RoutingTable":
        table = cls()
        with open(path, "r", newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            required = {"prefix", "peer", "cost_per_min", "priority", "enabled"}
            missing = required - set(reader.fieldnames or [])
            if missing:
                raise ValueError(f"routing table {path} is missing columns: {sorted(missing)}")
            for row in reader:
                table.add(
                    RouteEntry(
                        prefix=row["prefix"].strip(),
                        peer=row["peer"].strip(),
                        cost_micros_per_min=_to_micros(row["cost_per_min"]),
                        priority=int(row["priority"]),
                        enabled=row["enabled"].strip().lower() in ("1", "true", "yes"),
                    )
                )
        return table

    def add(self, entry: RouteEntry) -> None:
        node = self._root
        for digit in entry.prefix:
            node = node.setdefault(digit, {})
        node.setdefault("$", []).append(entry)
        node["$"].sort(key=lambda e: (e.priority, e.cost_micros_per_min))
        self._entry_count += 1

    def __len__(self) -> int:
        return self._entry_count

    def candidates(self, destination: str) -> List[RouteEntry]:
        """All route entries covering ``destination``, most specific prefix first."""
        node = self._root
        levels: List[List[RouteEntry]] = []
        for digit in destination:
            nxt = node.get(digit)
            if nxt is None:
                break
            node = nxt
            if "$" in node:
                levels.append(node["$"])
        result: List[RouteEntry] = []
        for level in reversed(levels):
            result.extend(level)
        return result

    def select_route(
        self, destination: str, exclude_peers: FrozenSet[str] = frozenset()
    ) -> Optional[RouteEntry]:
        for entry in self.candidates(destination):
            if entry.enabled and entry.peer not in exclude_peers:
                return entry
        return None

    def cost_for_peer(self, destination: str, peer: str) -> Optional[RouteEntry]:
        """Look up the termination cost for a *specific* peer (the one the
        switch actually used), rather than picking the least-cost option.

        Used by the pipeline to compute the margin on a call that has
        already happened; ``select_route`` is used separately for
        forward-looking "what peer should a new call use" decisions.
        """
        for entry in self.candidates(destination):
            if entry.peer == peer:
                return entry
        return None
