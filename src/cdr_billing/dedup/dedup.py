"""Duplicate CDR detection.

Two strategies are provided, trading memory for exactness:

* ``ExactDeduplicator`` -- a plain Python ``set`` of call_ids. Zero false
  positives or negatives, but a CPython ``set`` of N ~30-character strings
  costs on the order of 100+ bytes/entry once object and hash-table
  overhead are counted, which becomes multiple GB well before N reaches
  100M. Appropriate when the unique-key cardinality is in the low tens of
  millions or memory is not tightly constrained.

* ``BloomDeduplicator`` -- a fixed-size bit array with k hash functions.
  Memory is fixed up front from ``(expected_items, false_positive_rate)``
  and is independent of key length -- e.g. ~180 MB covers 100M items at a
  0.1% false-positive rate, vs. several GB for an exact set. The cost is a
  small, one-directional, *tunable* error: a Bloom filter never produces a
  false negative (a real duplicate is always caught), but a small fraction
  of genuinely unique records can collide and be wrongly dropped as
  "duplicate". See README "Trade-offs" for the two-stage strategy
  (Bloom pre-filter + exact recheck of the flagged subset) recommended for
  financial-grade exactness at very large scale.

Both share the same ``check_and_add(key) -> bool`` interface (True means
"this key has been seen before, in this deduplicator's lifetime") so the
pipeline can swap strategies via configuration without any other code
change.
"""
from __future__ import annotations

import abc
import hashlib
import math
import struct
from dataclasses import dataclass


@dataclass
class DedupStats:
    total_checked: int = 0
    duplicates_found: int = 0

    @property
    def unique(self) -> int:
        return self.total_checked - self.duplicates_found

    def merge(self, other: "DedupStats") -> None:
        self.total_checked += other.total_checked
        self.duplicates_found += other.duplicates_found


class Deduplicator(abc.ABC):
    def __init__(self) -> None:
        self.stats = DedupStats()

    @abc.abstractmethod
    def check_and_add(self, key: str) -> bool:
        """Return True if ``key`` has been seen before; record it either way."""
        raise NotImplementedError

    @abc.abstractmethod
    def size_bytes(self) -> int:
        """Approximate memory footprint of the underlying structure."""
        raise NotImplementedError


class NoOpDeduplicator(Deduplicator):
    """Always reports "new"; used when dedup is disabled (DEDUP_STRATEGY=none)."""

    def check_and_add(self, key: str) -> bool:
        self.stats.total_checked += 1
        return False

    def size_bytes(self) -> int:
        return 0


class ExactDeduplicator(Deduplicator):
    def __init__(self) -> None:
        super().__init__()
        self._seen: set = set()

    def check_and_add(self, key: str) -> bool:
        self.stats.total_checked += 1
        if key in self._seen:
            self.stats.duplicates_found += 1
            return True
        self._seen.add(key)
        return False

    def size_bytes(self) -> int:
        # sys.getsizeof underestimates set-of-str overhead; this is a rough
        # empirical approximation (str object + hash table slot overhead).
        return len(self._seen) * 110


class BloomFilter:
    """Fixed-size Bloom filter using double hashing (Kirsch-Mitzenmacher)."""

    def __init__(self, expected_items: int, false_positive_rate: float):
        if expected_items < 1:
            raise ValueError("expected_items must be >= 1")
        if not (0 < false_positive_rate < 1):
            raise ValueError("false_positive_rate must be in (0, 1)")

        n = expected_items
        p = false_positive_rate
        m = max(8, math.ceil(-(n * math.log(p)) / (math.log(2) ** 2)))
        k = max(1, round((m / n) * math.log(2)))

        self.num_bits = m
        self.num_hashes = k
        self.expected_items = n
        self._bits = bytearray((m + 7) // 8)
        self._items_added = 0

    def _indices(self, key: str):
        digest = hashlib.blake2b(key.encode("utf-8"), digest_size=16).digest()
        h1, h2 = struct.unpack("<QQ", digest)
        if h2 % 2 == 0:
            h2 += 1  # keep the step odd relative to power-of-two-ish m for better coverage
        for i in range(self.num_hashes):
            yield (h1 + i * h2) % self.num_bits

    def _get_bit(self, idx: int) -> bool:
        return bool(self._bits[idx >> 3] & (1 << (idx & 7)))

    def _set_bit(self, idx: int) -> None:
        self._bits[idx >> 3] |= 1 << (idx & 7)

    def might_contain(self, key: str) -> bool:
        return all(self._get_bit(i) for i in self._indices(key))

    def add(self, key: str) -> None:
        for i in self._indices(key):
            self._set_bit(i)
        self._items_added += 1

    def current_false_positive_rate(self) -> float:
        """Estimated FP rate given how many items have actually been added so far."""
        if self._items_added == 0:
            return 0.0
        exponent = -self.num_hashes * self._items_added / self.num_bits
        return (1 - math.exp(exponent)) ** self.num_hashes

    def size_bytes(self) -> int:
        return len(self._bits)


class BloomDeduplicator(Deduplicator):
    def __init__(self, expected_items: int, false_positive_rate: float):
        super().__init__()
        self._filter = BloomFilter(expected_items, false_positive_rate)

    def check_and_add(self, key: str) -> bool:
        self.stats.total_checked += 1
        if self._filter.might_contain(key):
            self.stats.duplicates_found += 1
            return True
        self._filter.add(key)
        return False

    def size_bytes(self) -> int:
        return self._filter.size_bytes()

    @property
    def estimated_false_positive_rate(self) -> float:
        return self._filter.current_false_positive_rate()


def create_deduplicator(
    strategy: str, expected_items: int = 10_000_000, false_positive_rate: float = 0.0001
) -> Deduplicator:
    if strategy == "exact":
        return ExactDeduplicator()
    if strategy == "bloom":
        return BloomDeduplicator(expected_items, false_positive_rate)
    if strategy == "none":
        return NoOpDeduplicator()
    raise ValueError(f"unknown dedup strategy: {strategy!r}")
