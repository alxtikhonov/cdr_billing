from datetime import datetime

from cdr_billing.io.writers import (
    RATED_CDR_COLUMNS,
    CsvShardWriter,
    ParquetShardWriter,
    create_shard_writer,
    rated_cdr_to_row,
)
from cdr_billing.models import CallDisposition, NormalizedCDR, RatedCDR, SwitchVendor


def _rated_cdr():
    cdr = NormalizedCDR(
        call_id="c1",
        vendor=SwitchVendor.MEDIO.value,
        orig_carrier="CARR-001",
        term_carrier="CARR-002",
        source_number="14155550000",
        destination_number="447911123456",
        start_time=datetime(2026, 1, 1, 0, 0, 0),
        answer_time=datetime(2026, 1, 1, 0, 0, 3),
        end_time=datetime(2026, 1, 1, 0, 3, 3),
        duration_sec=180,
        disposition=CallDisposition.ANSWERED.value,
        orig_trunk_group="TG1",
        term_trunk_group="TG2",
        release_cause="16",
        source_file="f.cdr",
        source_line=1,
    )
    return RatedCDR(
        cdr=cdr,
        matched_prefix="44",
        rate_micros_per_min=20000,
        increment_sec=60,
        min_duration_sec=0,
        billed_seconds=180,
        connect_fee_micros=0,
        charge_micros=60000,
        currency="USD",
        term_peer="CARR-002",
        cost_micros_per_min=10000,
        cost_micros=30000,
        margin_micros=30000,
    )


def test_rated_cdr_to_row_matches_column_count():
    row = rated_cdr_to_row(_rated_cdr())
    assert len(row) == len(RATED_CDR_COLUMNS)


def test_csv_shard_writer(tmp_path):
    path = tmp_path / "out.csv"
    writer = CsvShardWriter(str(path), RATED_CDR_COLUMNS)
    writer.write_row(rated_cdr_to_row(_rated_cdr()))
    writer.close()

    lines = path.read_text().splitlines()
    assert lines[0].split(",") == RATED_CDR_COLUMNS
    assert "c1" in lines[1]


def test_parquet_shard_writer_roundtrip(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "out.parquet"
    writer = ParquetShardWriter(str(path), batch_size=1)
    writer.write_row(rated_cdr_to_row(_rated_cdr()))
    writer.write_row(rated_cdr_to_row(_rated_cdr()))
    writer.close()

    table = pq.read_table(str(path))
    assert table.num_rows == 2
    assert table.column("call_id")[0].as_py() == "c1"
    assert table.column("charge_micros")[0].as_py() == 60000


def test_parquet_shard_writer_empty_still_creates_valid_file(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "empty.parquet"
    writer = ParquetShardWriter(str(path))
    writer.close()
    table = pq.read_table(str(path))
    assert table.num_rows == 0
    assert table.column_names == RATED_CDR_COLUMNS


def test_context_manager_closes(tmp_path):
    path = tmp_path / "ctx.csv"
    with create_shard_writer("csv", str(path)) as writer:
        writer.write_row(rated_cdr_to_row(_rated_cdr()))
    assert path.read_text().count("\n") == 2


def test_create_shard_writer_unknown_format_raises():
    import pytest

    with pytest.raises(ValueError):
        create_shard_writer("xml", "whatever")
