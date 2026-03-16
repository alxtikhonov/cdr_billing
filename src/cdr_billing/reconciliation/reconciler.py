"""Reconciliation between our rated CDRs and a counterparty's records.

The counterparty side is deliberately generic (``call_id``, ``duration_sec``,
``charge_micros``) so the same reconciler works for two common wholesale
scenarios: comparing our CDRs against the other leg's CDRs from a peering
partner, or against a carrier's monthly invoice summary. Matching is by
``call_id``; within a match, both duration and charge are compared against
configurable tolerances, since exact-to-the-second/micro agreement is rare
even between two correctly functioning switches (rounding, differing
billing increments, clock skew).
"""
from __future__ import annotations

import csv
import random
from dataclasses import dataclass, field
from typing import Dict, Iterable, List


@dataclass(frozen=True)
class ReconciliationRecord:
    call_id: str
    duration_sec: int
    charge_micros: int


@dataclass
class ReconciliationResult:
    matched_exact: int = 0
    matched_with_variance: int = 0
    missing_in_theirs: List[str] = field(default_factory=list)
    missing_in_ours: List[str] = field(default_factory=list)
    variance_details: List[dict] = field(default_factory=list)
    total_our_charge_micros: int = 0
    total_their_charge_micros: int = 0

    @property
    def total_matched(self) -> int:
        return self.matched_exact + self.matched_with_variance

    @property
    def charge_delta_micros(self) -> int:
        return self.total_our_charge_micros - self.total_their_charge_micros

    def summary(self) -> dict:
        return {
            "matched_exact": self.matched_exact,
            "matched_with_variance": self.matched_with_variance,
            "missing_in_theirs": len(self.missing_in_theirs),
            "missing_in_ours": len(self.missing_in_ours),
            "total_our_charge": round(self.total_our_charge_micros / 1_000_000, 6),
            "total_their_charge": round(self.total_their_charge_micros / 1_000_000, 6),
            "charge_delta": round(self.charge_delta_micros / 1_000_000, 6),
        }

    def write_variance_csv(self, path: str) -> None:
        fieldnames = [
            "call_id", "our_duration_sec", "their_duration_sec", "duration_diff_sec",
            "our_charge", "their_charge", "charge_diff",
        ]
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(self.variance_details)


class Reconciler:
    def __init__(self, duration_tolerance_sec: int = 1, charge_tolerance_micros: int = 1000):
        self.duration_tolerance_sec = duration_tolerance_sec
        self.charge_tolerance_micros = charge_tolerance_micros

    def reconcile(
        self,
        ours: Iterable[ReconciliationRecord],
        theirs: Iterable[ReconciliationRecord],
    ) -> ReconciliationResult:
        our_map: Dict[str, ReconciliationRecord] = {r.call_id: r for r in ours}
        their_map: Dict[str, ReconciliationRecord] = {r.call_id: r for r in theirs}
        result = ReconciliationResult()

        for call_id in sorted(set(our_map) | set(their_map)):
            o = our_map.get(call_id)
            t = their_map.get(call_id)

            if o is not None and t is not None:
                result.total_our_charge_micros += o.charge_micros
                result.total_their_charge_micros += t.charge_micros
                duration_diff = abs(o.duration_sec - t.duration_sec)
                charge_diff = abs(o.charge_micros - t.charge_micros)
                if (
                    duration_diff <= self.duration_tolerance_sec
                    and charge_diff <= self.charge_tolerance_micros
                ):
                    result.matched_exact += 1
                else:
                    result.matched_with_variance += 1
                    result.variance_details.append(
                        {
                            "call_id": call_id,
                            "our_duration_sec": o.duration_sec,
                            "their_duration_sec": t.duration_sec,
                            "duration_diff_sec": duration_diff,
                            "our_charge": round(o.charge_micros / 1_000_000, 6),
                            "their_charge": round(t.charge_micros / 1_000_000, 6),
                            "charge_diff": round(charge_diff / 1_000_000, 6),
                        }
                    )
            elif o is not None:
                result.missing_in_theirs.append(call_id)
                result.total_our_charge_micros += o.charge_micros
            else:
                assert t is not None
                result.missing_in_ours.append(call_id)
                result.total_their_charge_micros += t.charge_micros

        return result


def perturb_for_counterparty(
    records: List[ReconciliationRecord],
    seed: int = 0,
    drop_rate: float = 0.01,
    extra_rate: float = 0.005,
    variance_rate: float = 0.02,
    variance_pct: float = 0.05,
) -> List[ReconciliationRecord]:
    """Build a synthetic "counterparty view" of ``records`` with realistic
    discrepancies, for demos/tests: some records missing entirely (drop_rate),
    some extra records that don't exist on our side (extra_rate), and some
    records present but with a perturbed duration/charge (variance_rate).
    """
    rng = random.Random(seed)
    result: List[ReconciliationRecord] = []
    for r in records:
        if rng.random() < drop_rate:
            continue
        if rng.random() < variance_rate:
            factor = 1 + rng.uniform(-variance_pct, variance_pct)
            result.append(
                ReconciliationRecord(
                    call_id=r.call_id,
                    duration_sec=max(0, round(r.duration_sec * factor)),
                    charge_micros=max(0, round(r.charge_micros * factor)),
                )
            )
        else:
            result.append(r)

    n_extra = round(len(records) * extra_rate)
    for i in range(n_extra):
        result.append(
            ReconciliationRecord(
                call_id=f"EXTRA-COUNTERPARTY-{seed}-{i:06d}",
                duration_sec=rng.randint(10, 600),
                charge_micros=rng.randint(1000, 50000),
            )
        )
    return result
