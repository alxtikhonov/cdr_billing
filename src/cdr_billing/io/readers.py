"""Streaming, shardable reading of (potentially very large) CDR files.

``compute_byte_range_shards`` splits one input file into N contiguous,
non-overlapping byte ranges, each snapped forward to the next newline so
that no shard starts or ends mid-line. Each shard can then be handed to a
separate worker process, which ``seek()``s directly to its start offset
and reads only its own slice -- the file is never loaded into memory as a
whole, and no worker reads bytes another worker owns. This is the same
idea as a Hadoop/Spark "input split" for a text file, implemented with
nothing but the stdlib.

Gzip-compressed inputs (``.gz``) cannot be seeked into at an arbitrary
compressed byte offset and have that reliably land on a line boundary in
the decompressed stream, so they are always treated as a single shard
(one worker streams the whole file sequentially). This is a real
throughput limitation for very large ``.gz`` files -- see README "Known
limitations" -- worked around in practice by generating/storing large
inputs uncompressed, or pre-splitting them into several smaller ``.gz``
files (each of which becomes its own single-shard input).
"""
from __future__ import annotations

import gzip
import os
from typing import Iterator, List, Tuple


def compute_byte_range_shards(path: str, n_shards: int) -> List[Tuple[int, int]]:
    if path.endswith(".gz"):
        return [(0, os.path.getsize(path))]

    size = os.path.getsize(path)
    if size == 0:
        return [(0, 0)]

    n_shards = max(1, n_shards)
    raw_bounds = [round(i * size / n_shards) for i in range(n_shards + 1)]
    raw_bounds[0] = 0
    raw_bounds[-1] = size

    adjusted = [0]
    with open(path, "rb") as fh:
        for boundary in raw_bounds[1:-1]:
            fh.seek(boundary)
            fh.readline()  # consume the (possibly partial) line straddling the boundary
            adjusted.append(fh.tell())
    adjusted.append(size)

    shards: List[Tuple[int, int]] = []
    for i in range(len(adjusted) - 1):
        start, end = adjusted[i], adjusted[i + 1]
        if end > start:
            shards.append((start, end))
    return shards or [(0, size)]


def iter_lines_in_range(path: str, start: int, end: int) -> Iterator[str]:
    """Yield decoded lines (with trailing newline stripped by caller if desired).

    Invalid UTF-8 bytes are replaced with U+FFFD rather than raising, so a
    single corrupted byte sequence degrades to a malformed *record*
    downstream (see ``pipeline``) instead of crashing the whole shard.
    """
    if path.endswith(".gz"):
        with gzip.open(path, "rb") as fh:
            for raw_line in fh:
                yield raw_line.decode("utf-8", errors="replace")
        return

    with open(path, "rb") as fh:
        fh.seek(start)
        pos = start
        while pos < end:
            raw_line = fh.readline()
            if not raw_line:
                break
            pos += len(raw_line)
            yield raw_line.decode("utf-8", errors="replace")


def contains_replacement_char(line: str) -> bool:
    return "\ufffd" in line
