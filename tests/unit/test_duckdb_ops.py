from datetime import datetime

import pytest

duckdb = pytest.importorskip("duckdb")

from cdr_billing.io.writers import ParquetShardWriter, rated_cdr_to_row  # noqa: E402
from cdr_billing.models import CallDisposition, NormalizedCDR, RatedCDR, SwitchVendor  # noqa: E402
from cdr_billing.pipeline.duckdb_ops import (  # noqa: E402
    aggregate_duckdb,
    dedup_verify,
    reconcile_duckdb,
)


def _rated(call_id, orig, term, charge_micros, source_file, source_line, billed_seconds=60):
    cdr = NormalizedCDR(
        call_id=call_id,
        vendor=SwitchVendor.MEDIO.value,
        orig_carrier=orig,
        term_carrier=term,
        source_number="14155550000",
        destination_number="447911123456",
        start_time=datetime(2026, 1, 1, 10, 0, 0),
        answer_time=datetime(2026, 1, 1, 10, 0, 3),
        end_time=datetime(2026, 1, 1, 10, 1, 3),
        duration_sec=billed_seconds,
        disposition=CallDisposition.ANSWERED.value,
        orig_trunk_group="TG1",
        term_trunk_group="TG2",
        release_cause="16",
        source_file=source_file,
        source_line=source_line,
    )
    return RatedCDR(
        cdr=cdr,
        matched_prefix="44",
        rate_micros_per_min=20000,
        increment_sec=60,
        min_duration_sec=0,
        billed_seconds=billed_seconds,
        connect_fee_micros=0,
        charge_micros=charge_micros,
        currency="USD",
        term_peer=term,
        cost_micros_per_min=10000,
        cost_micros=charge_micros // 2,
        margin_micros=charge_micros - charge_micros // 2,
    )


def write_shard(path, rated_rows):
    writer = ParquetShardWriter(path)
    for r in rated_rows:
        writer.write_row(rated_cdr_to_row(r))
    writer.close()


def test_aggregate_duckdb_groups_correctly(tmp_path):
    write_shard(
        str(tmp_path / "part0.parquet"),
        [
            _rated("a", "CARR-001", "CARR-002", 10000, "f.cdr", 1),
            _rated("b", "CARR-001", "CARR-002", 20000, "f.cdr", 2),
            _rated("c", "CARR-003", "CARR-004", 5000, "f.cdr", 3),
        ],
    )
    rows = aggregate_duckdb(str(tmp_path / "*.parquet"))
    by_pair = {(r["orig_carrier"], r["term_carrier"]): r for r in rows}
    assert by_pair[("CARR-001", "CARR-002")]["total_calls"] == 2
    assert by_pair[("CARR-001", "CARR-002")]["total_charge"] == pytest.approx(0.03)
    assert by_pair[("CARR-003", "CARR-004")]["total_calls"] == 1


def test_aggregate_duckdb_writes_csv(tmp_path):
    write_shard(
        str(tmp_path / "part0.parquet"),
        [_rated("a", "CARR-001", "CARR-002", 10000, "f.cdr", 1)],
    )
    out_csv = tmp_path / "agg.csv"
    aggregate_duckdb(str(tmp_path / "*.parquet"), output_csv=str(out_csv))
    assert out_csv.exists()
    assert "total_charge" in out_csv.read_text().splitlines()[0]


def test_dedup_verify_detects_cross_shard_duplicate(tmp_path):
    write_shard(
        str(tmp_path / "part0.parquet"),
        [_rated("dup-1", "CARR-001", "CARR-002", 10000, "f.cdr", 1)],
    )
    write_shard(
        str(tmp_path / "part1.parquet"),
        [_rated("dup-1", "CARR-001", "CARR-002", 10000, "f.cdr", 500)],
    )
    report = dedup_verify(str(tmp_path / "*.parquet"))
    assert report["unique_call_ids"] == 1
    assert report["cross_shard_duplicate_rows"] == 1
    assert report["duplicate_charge_total"] == pytest.approx(0.01)


def test_dedup_verify_no_duplicates(tmp_path):
    write_shard(
        str(tmp_path / "part0.parquet"),
        [_rated("a", "CARR-001", "CARR-002", 10000, "f.cdr", 1),
         _rated("b", "CARR-001", "CARR-002", 10000, "f.cdr", 2)],
    )
    report = dedup_verify(str(tmp_path / "*.parquet"))
    assert report["unique_call_ids"] == 2
    assert report["cross_shard_duplicate_rows"] == 0


def test_reconcile_duckdb(tmp_path):
    ours_dir = tmp_path / "ours"
    theirs_dir = tmp_path / "theirs"
    ours_dir.mkdir()
    theirs_dir.mkdir()
    write_shard(
        str(ours_dir / "part0.parquet"),
        [_rated("a", "CARR-001", "CARR-002", 10000, "f.cdr", 1),
         _rated("b", "CARR-001", "CARR-002", 20000, "f.cdr", 2)],
    )
    write_shard(
        str(theirs_dir / "part0.parquet"),
        [_rated("a", "CARR-001", "CARR-002", 10000, "f.cdr", 1),
         _rated("c", "CARR-001", "CARR-002", 7000, "f.cdr", 3)],
    )
    report = reconcile_duckdb(str(ours_dir / "*.parquet"), str(theirs_dir / "*.parquet"))
    assert report["matched"] == 1
    assert report["missing_in_theirs"] == 1  # "b" only on our side
    assert report["missing_in_ours"] == 1  # "c" only on their side
    assert report["total_our_charge"] == pytest.approx(0.03)
    assert report["total_their_charge"] == pytest.approx(0.017)
