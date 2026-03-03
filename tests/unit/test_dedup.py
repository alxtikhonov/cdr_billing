import random
import string

import pytest

from cdr_billing.dedup.dedup import (
    BloomDeduplicator,
    BloomFilter,
    ExactDeduplicator,
    NoOpDeduplicator,
    create_deduplicator,
)


def random_keys(n, seed=1):
    rng = random.Random(seed)
    return [
        "".join(rng.choices(string.ascii_letters + string.digits, k=20)) for _ in range(n)
    ]


def test_exact_dedup_basic():
    d = ExactDeduplicator()
    assert d.check_and_add("a") is False
    assert d.check_and_add("b") is False
    assert d.check_and_add("a") is True
    assert d.stats.total_checked == 3
    assert d.stats.duplicates_found == 1
    assert d.stats.unique == 2


def test_exact_dedup_never_false_positive_or_negative():
    keys = random_keys(5000)
    d = ExactDeduplicator()
    seen = set()
    for k in keys + keys[:1000]:  # reintroduce 1000 known duplicates
        is_dup = d.check_and_add(k)
        assert is_dup == (k in seen)
        seen.add(k)


def test_noop_dedup_always_new():
    d = NoOpDeduplicator()
    assert d.check_and_add("x") is False
    assert d.check_and_add("x") is False
    assert d.stats.duplicates_found == 0


def test_bloom_filter_no_false_negatives():
    keys = random_keys(2000)
    bf = BloomFilter(expected_items=2000, false_positive_rate=0.01)
    for k in keys:
        bf.add(k)
    for k in keys:
        assert bf.might_contain(k) is True  # zero false negatives, always


def test_bloom_filter_false_positive_rate_within_expected_bounds():
    n = 20000
    target_fp = 0.01
    bf = BloomFilter(expected_items=n, false_positive_rate=target_fp)
    added = random_keys(n, seed=1)
    probes = random_keys(n, seed=2)  # different RNG seed -> effectively disjoint
    for k in added:
        bf.add(k)
    false_positives = sum(1 for k in probes if bf.might_contain(k))
    observed_fp_rate = false_positives / n
    # generous bound: real FP rate should be in the right ballpark of target
    assert observed_fp_rate < target_fp * 3


def test_bloom_dedup_no_false_negatives_with_real_duplicates():
    d = BloomDeduplicator(expected_items=5000, false_positive_rate=0.001)
    keys = random_keys(3000)
    first_pass = [d.check_and_add(k) for k in keys]
    assert all(is_dup is False for is_dup in first_pass) or sum(first_pass) / len(first_pass) < 0.01
    second_pass = [d.check_and_add(k) for k in keys]
    assert all(second_pass)  # every real repeat must be caught -- no false negatives


def test_bloom_filter_rejects_bad_params():
    with pytest.raises(ValueError):
        BloomFilter(expected_items=0, false_positive_rate=0.01)
    with pytest.raises(ValueError):
        BloomFilter(expected_items=100, false_positive_rate=0)
    with pytest.raises(ValueError):
        BloomFilter(expected_items=100, false_positive_rate=1)


def test_bloom_size_bytes_much_smaller_than_exact_for_large_n():
    n = 200_000
    bloom = BloomDeduplicator(expected_items=n, false_positive_rate=0.001)
    exact = ExactDeduplicator()
    keys = random_keys(n)
    for k in keys:
        bloom.check_and_add(k)
        exact.check_and_add(k)
    assert bloom.size_bytes() < exact.size_bytes() / 4


def test_create_deduplicator_factory():
    assert isinstance(create_deduplicator("exact"), ExactDeduplicator)
    assert isinstance(create_deduplicator("bloom", 1000, 0.01), BloomDeduplicator)
    assert isinstance(create_deduplicator("none"), NoOpDeduplicator)
    with pytest.raises(ValueError):
        create_deduplicator("magic")
