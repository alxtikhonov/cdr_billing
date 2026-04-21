"""Optional DuckDB-backed operations over the Parquet output shards.

The default ``python`` engine's dedup stage is **local to each shard**
(see ``pipeline.worker`` docstring) -- fast and parallel, but it can miss
a duplicate whose two copies land in different shards. DuckDB's
out-of-core, vectorized SQL engine can scan *all* rated output shards at
once and do an exact, global duplicate check with a single window-function
query, without ever loading the full dataset into Python objects. The
same engine is used here for fast aggregation and reconciliation SQL,
since ``GROUP BY`` / ``FULL OUTER JOIN`` are exactly what a columnar SQL
engine is built to do quickly.

This module is only imported when ``ENGINE=duckdb`` (or the relevant CLI
subcommand is used) so that ``duckdb`` remains an optional dependency for
users who only need the pure-Python pipeline.
"""
from __future__ import annotations

from typing import Optional


def _connect():
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover - exercised only without duckdb installed
        raise ImportError(
            "the 'duckdb' engine requires the optional duckdb dependency: "
            "pip install 'cdr-billing[duckdb]'"
        ) from exc
    return duckdb.connect(database=":memory:")


def dedup_verify(parquet_glob: str) -> dict:
    """Exact, cross-shard duplicate check over already-rated Parquet output.

    Returns counts plus the total charge attributable to the extra
    (cross-shard) duplicate rows, so a billing correction can be applied
    without re-running the whole pipeline.
    """
    con = _connect()
    query = f"""
        WITH ranked AS (
            SELECT
                call_id,
                charge_micros,
                ROW_NUMBER() OVER (
                    PARTITION BY call_id ORDER BY source_file, source_line
                ) AS rn
            FROM read_parquet('{parquet_glob}')
        )
        SELECT
            COUNT(*) FILTER (WHERE rn = 1) AS unique_call_ids,
            COUNT(*) FILTER (WHERE rn > 1) AS cross_shard_duplicate_rows,
            COALESCE(SUM(charge_micros) FILTER (WHERE rn > 1), 0) AS duplicate_charge_micros
        FROM ranked
    """
    row = con.execute(query).fetchone()
    unique_call_ids, duplicate_rows, duplicate_charge_micros = row
    return {
        "unique_call_ids": unique_call_ids,
        "cross_shard_duplicate_rows": duplicate_rows,
        "duplicate_charge_total": round(duplicate_charge_micros / 1_000_000, 6),
    }


def aggregate_duckdb(parquet_glob: str, output_csv: Optional[str] = None) -> list:
    """SQL GROUP BY aggregation equivalent to ``aggregation.Aggregator``,
    run by DuckDB's vectorized engine directly over Parquet files on disk.
    """
    con = _connect()
    query = f"""
        SELECT
            CAST(start_time AS DATE) AS bucket_date,
            orig_carrier,
            term_carrier,
            COUNT(*) AS total_calls,
            SUM(CASE WHEN disposition = 'ANSWERED' THEN 1 ELSE 0 END) AS answered_calls,
            ROUND(100.0 * SUM(CASE WHEN disposition = 'ANSWERED' THEN 1 ELSE 0 END)
                  / COUNT(*), 2) AS asr_pct,
            ROUND(SUM(billed_seconds) / 60.0, 4) AS total_billed_minutes,
            ROUND(SUM(charge_micros) / 1000000.0, 6) AS total_charge,
            ROUND(SUM(cost_micros) / 1000000.0, 6) AS total_cost,
            ROUND(SUM(margin_micros) / 1000000.0, 6) AS total_margin
        FROM read_parquet('{parquet_glob}')
        GROUP BY 1, 2, 3
        ORDER BY 1, 2, 3
    """
    result = con.execute(query)
    columns = [d[0] for d in result.description]
    rows = [dict(zip(columns, r)) for r in result.fetchall()]

    if output_csv:
        import csv

        with open(output_csv, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)

    return rows


def reconcile_duckdb(ours_glob: str, theirs_glob: str) -> dict:
    """FULL OUTER JOIN reconciliation between two Parquet datasets sharing
    a ``call_id`` column, run entirely inside DuckDB.
    """
    con = _connect()
    query = f"""
        WITH ours AS (
            SELECT call_id, billed_seconds AS duration_sec, charge_micros
            FROM read_parquet('{ours_glob}')
        ),
        theirs AS (
            SELECT call_id, billed_seconds AS duration_sec, charge_micros
            FROM read_parquet('{theirs_glob}')
        )
        SELECT
            COUNT(*) FILTER (WHERE o.call_id IS NOT NULL AND t.call_id IS NOT NULL) AS matched,
            COUNT(*) FILTER (WHERE o.call_id IS NOT NULL AND t.call_id IS NULL)
                AS missing_in_theirs,
            COUNT(*) FILTER (WHERE o.call_id IS NULL AND t.call_id IS NOT NULL) AS missing_in_ours,
            COALESCE(SUM(o.charge_micros), 0) AS total_our_charge_micros,
            COALESCE(SUM(t.charge_micros), 0) AS total_their_charge_micros
        FROM ours o
        FULL OUTER JOIN theirs t USING (call_id)
    """
    row = con.execute(query).fetchone()
    matched, missing_theirs, missing_ours, our_charge, their_charge = row
    return {
        "matched": matched,
        "missing_in_theirs": missing_theirs,
        "missing_in_ours": missing_ours,
        "total_our_charge": round(our_charge / 1_000_000, 6),
        "total_their_charge": round(their_charge / 1_000_000, 6),
        "charge_delta": round((our_charge - their_charge) / 1_000_000, 6),
    }
