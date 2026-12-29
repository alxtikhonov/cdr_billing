import gzip
from datetime import datetime

import pytest

from cdr_billing.errors import MalformedCDRError
from cdr_billing.generator.synthetic import generate_parallel, generate_part
from cdr_billing.parsers.medio import MedioParser
from cdr_billing.parsers.sonus import SonusParser


def _read_lines(path, gz=False):
    opener = gzip.open if gz else open
    with opener(path, "rt", encoding="utf-8", errors="replace") as fh:
        return [line.rstrip("\n") for line in fh]


@pytest.mark.parametrize("vendor", ["medio", "sonus"])
def test_generate_part_reproducible(tmp_path, vendor):
    out1 = tmp_path / "a.out"
    out2 = tmp_path / "b.out"
    base_time = datetime(2024, 1, 1)
    stats1 = generate_part(
        vendor, 500, str(out1), seed=7, malformed_rate=0, duplicate_rate=0, base_time=base_time
    )
    stats2 = generate_part(
        vendor, 500, str(out2), seed=7, malformed_rate=0, duplicate_rate=0, base_time=base_time
    )
    assert _read_lines(str(out1)) == _read_lines(str(out2))
    assert stats1.valid_lines == stats2.valid_lines == 500


def test_medio_output_is_fully_parseable_without_corruption(tmp_path):
    out = tmp_path / "medio.cdr"
    generate_part("medio", 1000, str(out), seed=1, malformed_rate=0, duplicate_rate=0)
    parser = MedioParser()
    lines = _read_lines(str(out))
    for i, line in enumerate(lines):
        cdr = parser.parse_line(line, "medio.cdr", i)
        assert cdr.call_id


def test_sonus_output_is_fully_parseable_without_corruption(tmp_path):
    out = tmp_path / "sonus.csv"
    generate_part("sonus", 1000, str(out), seed=1, malformed_rate=0, duplicate_rate=0)
    parser = SonusParser()
    lines = _read_lines(str(out))
    assert parser.is_header(lines[0])
    for i, line in enumerate(lines[1:], start=1):
        cdr = parser.parse_line(line, "sonus.csv", i)
        assert cdr.call_id


def test_malformed_rate_is_approximately_respected(tmp_path):
    out = tmp_path / "medio.cdr"
    n = 20000
    rate = 0.02
    stats = generate_part("medio", n, str(out), seed=3, malformed_rate=rate, duplicate_rate=0)
    observed_rate = stats.malformed_lines / n
    assert abs(observed_rate - rate) < 0.01  # generous statistical tolerance
    parser = MedioParser()
    lines = _read_lines(str(out))
    failures = 0
    for i, line in enumerate(lines):
        try:
            parser.parse_line(line, "medio.cdr", i)
        except MalformedCDRError:
            failures += 1
    assert failures == stats.malformed_lines


def test_duplicate_rate_is_approximately_respected(tmp_path):
    out = tmp_path / "medio.cdr"
    n = 20000
    rate = 0.02
    stats = generate_part("medio", n, str(out), seed=5, malformed_rate=0, duplicate_rate=rate)
    observed_rate = stats.duplicate_lines / n
    assert abs(observed_rate - rate) < 0.01
    lines = _read_lines(str(out))
    call_ids = [line.split("|")[1] for line in lines]
    assert len(call_ids) != len(set(call_ids))  # real duplicates exist
    assert (len(call_ids) - len(set(call_ids))) > 0


def test_gzip_output(tmp_path):
    out = tmp_path / "medio.cdr.gz"
    generate_part("medio", 200, str(out), seed=9, gzip_output=True,
                  malformed_rate=0, duplicate_rate=0)
    lines = _read_lines(str(out), gz=True)
    assert len(lines) == 200


def test_generate_parallel_produces_distinct_call_ids(tmp_path):
    paths = generate_parallel(
        "medio", total_count=600, output_dir=str(tmp_path), parts=3, seed=11,
        malformed_rate=0, duplicate_rate=0,
    )
    assert len(paths) == 3
    all_call_ids = []
    for p in paths:
        for line in _read_lines(p):
            all_call_ids.append(line.split("|")[1])
    assert len(all_call_ids) == 600
    assert len(set(all_call_ids)) == 600  # no cross-part collisions
