"""Streaming aggregation of RatedCDRs into billing summary buckets.

Each worker process holds its own ``Aggregator`` while it rates its shard
of input, so no cross-process locking is needed during the hot path; the
pipeline reducer then calls ``Aggregator.merge()`` to combine the small
number of per-worker aggregators (one per worker, not one per row) into a
single global report. This is the classic map-side partial aggregation /
reduce-side merge pattern, done with plain dicts since a single day's
worth of (date, carrier, carrier, country) buckets is a few thousand keys
at most -- nowhere near large enough to need anything fancier.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from typing import Dict, Iterator, List, Tuple

from cdr_billing.models import CallDisposition, RatedCDR

BucketKey = Tuple[str, str, str, str]  # (bucket_date, orig_carrier, term_carrier, country)


class CountryLookup:
    """Best-effort E.164 prefix -> country label lookup.

    Illustrative, not exhaustive -- see README "Known limitations". Real
    deployments should use a maintained E.164 country-code table.
    """

    def __init__(self, prefix_to_country: Dict[str, str]):
        # longest prefix first, so a linear scan naturally finds the most
        # specific match; the table is small (tens of entries) so this is
        # not worth a trie.
        self._entries = sorted(prefix_to_country.items(), key=lambda kv: -len(kv[0]))

    @classmethod
    def load_csv(cls, path: str) -> "CountryLookup":
        mapping = {}
        with open(path, "r", newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                mapping[row["prefix"].strip()] = row["country"].strip()
        return cls(mapping)

    def lookup(self, destination: str) -> str:
        for prefix, country in self._entries:
            if destination.startswith(prefix):
                return country
        return "UNKNOWN"


@dataclass
class AggregateBucket:
    total_calls: int = 0
    answered_calls: int = 0
    total_billed_seconds: int = 0
    total_charge_micros: int = 0
    total_cost_micros: int = 0
    total_margin_micros: int = 0

    def merge(self, other: "AggregateBucket") -> None:
        self.total_calls += other.total_calls
        self.answered_calls += other.answered_calls
        self.total_billed_seconds += other.total_billed_seconds
        self.total_charge_micros += other.total_charge_micros
        self.total_cost_micros += other.total_cost_micros
        self.total_margin_micros += other.total_margin_micros


class Aggregator:
    def __init__(self, country_lookup: CountryLookup):
        self._country_lookup = country_lookup
        self._buckets: Dict[BucketKey, AggregateBucket] = {}

    def add(self, rated: RatedCDR) -> None:
        cdr = rated.cdr
        bucket_date = cdr.start_time.strftime("%Y-%m-%d")
        country = self._country_lookup.lookup(cdr.destination_number)
        key = (bucket_date, cdr.orig_carrier, cdr.term_carrier, country)
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = AggregateBucket()
            self._buckets[key] = bucket

        bucket.total_calls += 1
        if cdr.disposition == CallDisposition.ANSWERED.value:
            bucket.answered_calls += 1
        bucket.total_billed_seconds += rated.billed_seconds
        bucket.total_charge_micros += rated.charge_micros
        bucket.total_cost_micros += rated.cost_micros
        bucket.total_margin_micros += rated.margin_micros

    def merge(self, other: "Aggregator") -> None:
        for key, bucket in other._buckets.items():
            existing = self._buckets.get(key)
            if existing is None:
                self._buckets[key] = bucket
            else:
                existing.merge(bucket)

    def __len__(self) -> int:
        return len(self._buckets)

    def to_rows(self) -> Iterator[dict]:
        for (bucket_date, orig_carrier, term_carrier, country), b in sorted(
            self._buckets.items()
        ):
            asr = (b.answered_calls / b.total_calls) if b.total_calls else 0.0
            aloc_sec = (b.total_billed_seconds / b.answered_calls) if b.answered_calls else 0.0
            yield {
                "bucket_date": bucket_date,
                "orig_carrier": orig_carrier,
                "term_carrier": term_carrier,
                "country": country,
                "total_calls": b.total_calls,
                "answered_calls": b.answered_calls,
                "asr_pct": round(asr * 100, 2),
                "total_billed_minutes": round(b.total_billed_seconds / 60, 4),
                "aloc_sec": round(aloc_sec, 2),
                "total_charge": round(b.total_charge_micros / 1_000_000, 6),
                "total_cost": round(b.total_cost_micros / 1_000_000, 6),
                "total_margin": round(b.total_margin_micros / 1_000_000, 6),
            }

    def write_csv(self, path: str) -> None:
        rows = list(self.to_rows())
        fieldnames = [
            "bucket_date", "orig_carrier", "term_carrier", "country",
            "total_calls", "answered_calls", "asr_pct", "total_billed_minutes",
            "aloc_sec", "total_charge", "total_cost", "total_margin",
        ]
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
