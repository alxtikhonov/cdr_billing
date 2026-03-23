"""Buffered output writers for rated CDR shards.

Parquet is the preferred output format: it's columnar (good compression,
fast downstream aggregation with pandas/DuckDB/Spark) and keeps a real
schema (unlike CSV, where every value round-trips through a string). A
CSV writer is also provided for environments that can't install pyarrow,
at the cost of larger files and no type information.
"""
from __future__ import annotations

import abc
import csv
from typing import List, Sequence, Tuple

from cdr_billing.models import RatedCDR

# (column_name, kind) where kind in {"str", "int", "timestamp"}
RATED_CDR_SCHEMA: List[Tuple[str, str]] = [
    ("call_id", "str"),
    ("vendor", "str"),
    ("orig_carrier", "str"),
    ("term_carrier", "str"),
    ("source_number", "str"),
    ("destination_number", "str"),
    ("start_time", "timestamp"),
    ("answer_time", "timestamp"),
    ("end_time", "timestamp"),
    ("duration_sec", "int"),
    ("disposition", "str"),
    ("orig_trunk_group", "str"),
    ("term_trunk_group", "str"),
    ("release_cause", "str"),
    ("matched_prefix", "str"),
    ("rate_micros_per_min", "int"),
    ("increment_sec", "int"),
    ("min_duration_sec", "int"),
    ("billed_seconds", "int"),
    ("connect_fee_micros", "int"),
    ("charge_micros", "int"),
    ("currency", "str"),
    ("term_peer", "str"),
    ("cost_micros_per_min", "int"),
    ("cost_micros", "int"),
    ("margin_micros", "int"),
    ("source_file", "str"),
    ("source_line", "int"),
]

RATED_CDR_COLUMNS = [name for name, _ in RATED_CDR_SCHEMA]


def rated_cdr_to_row(rated: RatedCDR) -> tuple:
    c = rated.cdr
    return (
        c.call_id,
        c.vendor,
        c.orig_carrier,
        c.term_carrier,
        c.source_number,
        c.destination_number,
        c.start_time,
        c.answer_time,
        c.end_time,
        c.duration_sec,
        c.disposition,
        c.orig_trunk_group,
        c.term_trunk_group,
        c.release_cause,
        rated.matched_prefix,
        rated.rate_micros_per_min,
        rated.increment_sec,
        rated.min_duration_sec,
        rated.billed_seconds,
        rated.connect_fee_micros,
        rated.charge_micros,
        rated.currency,
        rated.term_peer,
        rated.cost_micros_per_min,
        rated.cost_micros,
        rated.margin_micros,
        c.source_file,
        c.source_line,
    )


class ShardWriter(abc.ABC):
    @abc.abstractmethod
    def write_row(self, row: Sequence) -> None:
        raise NotImplementedError

    @abc.abstractmethod
    def close(self) -> None:
        raise NotImplementedError

    def __enter__(self) -> "ShardWriter":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


class CsvShardWriter(ShardWriter):
    def __init__(self, path: str, columns: Sequence[str]):
        self._fh = open(path, "w", newline="", encoding="utf-8")
        self._writer = csv.writer(self._fh)
        self._writer.writerow(columns)

    def write_row(self, row: Sequence) -> None:
        self._writer.writerow(row)

    def close(self) -> None:
        self._fh.close()


def _pa_type_for(kind: str):
    import pyarrow as pa

    if kind == "str":
        return pa.string()
    if kind == "int":
        return pa.int64()
    if kind == "timestamp":
        return pa.timestamp("us")
    raise ValueError(f"unknown column kind: {kind}")


class ParquetShardWriter(ShardWriter):
    def __init__(
        self,
        path: str,
        schema: Sequence[Tuple[str, str]] = RATED_CDR_SCHEMA,
        batch_size: int = 50_000,
    ):
        import pyarrow as pa
        import pyarrow.parquet as pq

        self._pa = pa
        self._pq = pq
        self._path = path
        self._columns = [name for name, _ in schema]
        self._schema = pa.schema([(name, _pa_type_for(kind)) for name, kind in schema])
        self._batch_size = batch_size
        self._buffers = {name: [] for name in self._columns}
        self._writer = None
        self._buffered_rows = 0

    def write_row(self, row: Sequence) -> None:
        for name, value in zip(self._columns, row):
            self._buffers[name].append(value)
        self._buffered_rows += 1
        if self._buffered_rows >= self._batch_size:
            self._flush()

    def _flush(self) -> None:
        if self._buffered_rows == 0:
            return
        arrays = [
            self._pa.array(self._buffers[name], type=field.type)
            for name, field in zip(self._columns, self._schema)
        ]
        batch = self._pa.RecordBatch.from_arrays(arrays, schema=self._schema)
        if self._writer is None:
            self._writer = self._pq.ParquetWriter(self._path, self._schema)
        self._writer.write_batch(batch)
        for name in self._columns:
            self._buffers[name].clear()
        self._buffered_rows = 0

    def close(self) -> None:
        self._flush()
        if self._writer is not None:
            self._writer.close()
        else:
            # No rows were ever written; still leave a valid, empty Parquet
            # file behind so downstream globbing (DuckDB/pandas) doesn't choke.
            empty_arrays = [self._pa.array([], type=field.type) for field in self._schema]
            table = self._pa.Table.from_arrays(empty_arrays, schema=self._schema)
            self._pq.write_table(table, self._path)


def create_shard_writer(
    output_format: str, path: str, schema: Sequence[Tuple[str, str]] = RATED_CDR_SCHEMA
) -> ShardWriter:
    if output_format == "csv":
        return CsvShardWriter(path, [name for name, _ in schema])
    if output_format == "parquet":
        return ParquetShardWriter(path, schema)
    raise ValueError(f"unknown output format: {output_format!r}")
