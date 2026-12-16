import gzip
import random
import string

import pytest

from cdr_billing.io.readers import (
    compute_byte_range_shards,
    contains_replacement_char,
    iter_lines_in_range,
)


def make_lines(n, seed=1):
    rng = random.Random(seed)
    return [
        "".join(rng.choices(string.ascii_letters, k=rng.randint(5, 40))) for _ in range(n)
    ]


def write_lines(path, lines):
    with open(path, "w", newline="\n", encoding="utf-8") as fh:
        for line in lines:
            fh.write(line + "\n")


@pytest.mark.parametrize("n_shards", [1, 2, 3, 7, 16])
def test_shards_reconstruct_full_file_exactly(tmp_path, n_shards):
    lines = make_lines(500)
    path = tmp_path / "data.cdr"
    write_lines(str(path), lines)

    shards = compute_byte_range_shards(str(path), n_shards)
    reconstructed = []
    for start, end in shards:
        for line in iter_lines_in_range(str(path), start, end):
            reconstructed.append(line.rstrip("\n"))

    assert reconstructed == lines


def test_shards_are_contiguous_and_non_overlapping(tmp_path):
    lines = make_lines(1000)
    path = tmp_path / "data.cdr"
    write_lines(str(path), lines)

    shards = compute_byte_range_shards(str(path), 5)
    assert shards[0][0] == 0
    assert shards[-1][1] == path.stat().st_size
    for (s1, e1), (s2, e2) in zip(shards, shards[1:]):
        assert e1 == s2


def test_more_shards_than_lines_degenerates_gracefully(tmp_path):
    lines = make_lines(3)
    path = tmp_path / "small.cdr"
    write_lines(str(path), lines)

    shards = compute_byte_range_shards(str(path), 50)
    reconstructed = []
    for start, end in shards:
        for line in iter_lines_in_range(str(path), start, end):
            reconstructed.append(line.rstrip("\n"))
    assert reconstructed == lines


def test_empty_file(tmp_path):
    path = tmp_path / "empty.cdr"
    path.write_text("")
    shards = compute_byte_range_shards(str(path), 4)
    assert shards == [(0, 0)]
    lines = list(iter_lines_in_range(str(path), 0, 0))
    assert lines == []


def test_gzip_file_is_single_shard(tmp_path):
    lines = make_lines(200)
    path = tmp_path / "data.cdr.gz"
    with gzip.open(str(path), "wt", encoding="utf-8", newline="\n") as fh:
        for line in lines:
            fh.write(line + "\n")

    shards = compute_byte_range_shards(str(path), 8)
    assert len(shards) == 1

    reconstructed = [
        line.rstrip("\r\n") for line in iter_lines_in_range(str(path), *shards[0])
    ]
    assert reconstructed == lines


def test_invalid_utf8_is_replaced_not_raised(tmp_path):
    path = tmp_path / "bad.cdr"
    with open(path, "wb") as fh:
        fh.write(b"good|line|one\n")
        fh.write(b"bad\xff\xfeline\n")
        fh.write(b"good|line|two\n")

    lines = list(iter_lines_in_range(str(path), 0, path.stat().st_size))
    assert len(lines) == 3
    assert contains_replacement_char(lines[1])
    assert not contains_replacement_char(lines[0])
    assert not contains_replacement_char(lines[2])


def test_no_line_is_split_across_shard_boundary(tmp_path):
    # lines of very different lengths to stress boundary snapping
    lines = [f"{'x' * (i % 37 + 1)}|{i}" for i in range(300)]
    path = tmp_path / "mixed.cdr"
    write_lines(str(path), lines)

    shards = compute_byte_range_shards(str(path), 11)
    total_lines = 0
    for start, end in shards:
        for line in iter_lines_in_range(str(path), start, end):
            assert line.endswith("\n")
            total_lines += 1
    assert total_lines == len(lines)
