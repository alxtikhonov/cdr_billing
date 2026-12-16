#!/usr/bin/env python3
"""Compare the multiprocessing Python pipeline against DuckDB post-processing.

For each dataset size this script:

1. Generates synthetic Medio + Sonus CDR files (the same code path as
   ``cdr-billing generate``).
2. Runs the full Python pipeline end to end for each requested worker count and
   records wall-clock throughput.
3. On the rated Parquet shards produced by the last (usually largest) worker
   count, times ``duckdb_ops.aggregate_duckdb()`` and
   ``duckdb_ops.dedup_verify()``: one warm-up call followed by
   ``--repeats`` timed calls, reporting the median.

The two engines are deliberately **not** doing the same amount of work: the
Python pipeline parses text, deduplicates, rates, routes and writes Parquet,
while DuckDB only reads the already-rated Parquet output. The comparison shows
where time goes in the full job; it is not a claim that DuckDB can replace the
parsing/rating hot path.

Results are written as JSON under ``benchmarks/results/`` so the volume chart
(``benchmarks/render_volume_chart.py``) can be regenerated from measured data.
Requires the optional duckdb extra: ``pip install -e ".[duckdb]"``.
"""
from __future__ import annotations

import argparse
import json
import multiprocessing
import os
import platform
import shutil
import statistics
import sys
import tempfile
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from cdr_billing.config import PipelineConfig  # noqa: E402
from cdr_billing.generator.reference_tables import write_all_reference_tables  # noqa: E402
from cdr_billing.generator.synthetic import generate_part  # noqa: E402
from cdr_billing.pipeline.pipeline import run_pipeline  # noqa: E402


def hardware_info() -> dict:
    return {
        "cpu_count": multiprocessing.cpu_count(),
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "machine": platform.machine(),
    }


def _median_time(fn, repeats: int):
    """Run ``fn`` once as a warm-up, then ``repeats`` times; return median and runs."""
    fn()  # warm-up: populate page cache / DuckDB's read path
    times = []
    value = None
    for _ in range(repeats):
        t0 = time.perf_counter()
        value = fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), times, value


def duckdb_benchmark(parquet_glob: str, rated_rows: int, repeats: int) -> dict:
    from cdr_billing.pipeline.duckdb_ops import aggregate_duckdb, dedup_verify

    agg_median, agg_runs, agg_rows = _median_time(
        lambda: aggregate_duckdb(parquet_glob), repeats
    )
    dedup_median, dedup_runs, dedup_report = _median_time(
        lambda: dedup_verify(parquet_glob), repeats
    )

    def rate(rows: int, seconds: float) -> float:
        return round(rows / seconds, 1) if seconds > 0 else 0.0

    return {
        "engine_rows_measured": rated_rows,
        "aggregate": {
            "median_sec": round(agg_median, 6),
            "runs_sec": [round(t, 6) for t in agg_runs],
            "rows_per_sec": rate(rated_rows, agg_median),
            "aggregate_rows_returned": len(agg_rows) if agg_rows is not None else 0,
        },
        "dedup_verify": {
            "median_sec": round(dedup_median, 6),
            "runs_sec": [round(t, 6) for t in dedup_runs],
            "rows_per_sec": rate(rated_rows, dedup_median),
            "report": dedup_report,
        },
    }


def run_volume(
    record_count: int,
    worker_counts,
    reference_paths: dict,
    work_dir: str,
    repeats: int,
    seed: int,
    dedup_strategy: str,
) -> dict:
    half = record_count // 2
    data_dir = os.path.join(work_dir, f"data_{record_count}")
    os.makedirs(data_dir, exist_ok=True)
    medio_path = os.path.join(data_dir, "medio.cdr")
    sonus_path = os.path.join(data_dir, "sonus.csv")

    t0 = time.perf_counter()
    generate_part("medio", half, medio_path, seed=seed, malformed_rate=0.001,
                  duplicate_rate=0.0005)
    generate_part("sonus", record_count - half, sonus_path, seed=seed + 1,
                  malformed_rate=0.001, duplicate_rate=0.0005)
    generation_sec = time.perf_counter() - t0
    inputs = [(medio_path, "medio"), (sonus_path, "sonus")]

    runs = []
    duckdb_result = None
    for workers in worker_counts:
        out_dir = os.path.join(work_dir, f"out_{record_count}_w{workers}")
        cfg = PipelineConfig(
            workers=workers,
            output_dir=out_dir,
            output_format="parquet",
            rate_deck_path=reference_paths["rate_deck"],
            routing_table_path=reference_paths["routing_table"],
            country_prefix_path=reference_paths["country_prefixes"],
            dedup_strategy=dedup_strategy,
        )
        t0 = time.perf_counter()
        result = run_pipeline(inputs, cfg)
        wall = time.perf_counter() - t0
        runs.append(
            {
                "workers": workers,
                "lines_read": result.stats.lines_read,
                "rated_rows": result.stats.rated_ok,
                "shard_count": result.shard_count,
                "elapsed_sec": round(wall, 3),
                "rows_per_sec": round(result.stats.lines_read / wall, 1),
            }
        )
        if workers == worker_counts[-1]:
            try:
                parquet_glob = os.path.join(out_dir, "rated", "*.parquet")
                duckdb_result = duckdb_benchmark(
                    parquet_glob, result.stats.rated_ok, repeats
                )
                duckdb_result["on_workers"] = workers
                duckdb_result["shard_count"] = result.shard_count
            except ImportError as exc:
                duckdb_result = {"available": False, "reason": str(exc)}
        shutil.rmtree(out_dir, ignore_errors=True)

    shutil.rmtree(data_dir, ignore_errors=True)
    return {
        "record_count": record_count,
        "data_generation_sec": round(generation_sec, 3),
        "pipeline": runs,
        "duckdb": duckdb_result,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--record-counts", type=int, nargs="+",
                        default=[100_000, 250_000, 500_000, 1_000_000])
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 4, 8])
    parser.add_argument("--work-dir", default=os.path.join(
        tempfile.gettempdir(), "cdr_billing_engine_comparison"))
    parser.add_argument("--results-dir", default=os.path.join(
        os.path.dirname(__file__), "results"))
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seed", type=int, default=100)
    parser.add_argument("--dedup-strategy", default="bloom",
                        choices=["bloom", "exact", "none"])
    args = parser.parse_args()

    try:
        import duckdb
    except ImportError:
        print(
            "error: this comparison needs the optional duckdb dependency: "
            "pip install -e '.[duckdb]'",
            file=sys.stderr,
        )
        return 2

    shutil.rmtree(args.work_dir, ignore_errors=True)
    os.makedirs(args.work_dir, exist_ok=True)
    os.makedirs(args.results_dir, exist_ok=True)

    print("Writing reference tables...", file=sys.stderr)
    reference_paths = write_all_reference_tables(os.path.join(args.work_dir, "reference"))

    volumes = []
    for i, record_count in enumerate(args.record_counts):
        print(
            f"Volume {record_count:,}: {len(args.workers)} worker configuration(s), "
            f"then DuckDB over rated Parquet...",
            file=sys.stderr,
        )
        volumes.append(
            run_volume(
                record_count=record_count,
                worker_counts=args.workers,
                reference_paths=reference_paths,
                work_dir=args.work_dir,
                repeats=args.repeats,
                seed=args.seed + i * 10,
                dedup_strategy=args.dedup_strategy,
            )
        )

    all_results = {
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "hardware": hardware_info(),
        "duckdb_version": duckdb.__version__,
        "dedup_strategy": args.dedup_strategy,
        "duckdb_repeats": args.repeats,
        "volumes": volumes,
    }

    ts_name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    json_path = os.path.join(args.results_dir, f"engine-comparison-{ts_name}.json")
    with open(json_path, "w", encoding="utf-8") as fh:
        json.dump(all_results, fh, indent=2)
    print(f"Wrote {json_path}", file=sys.stderr)

    shutil.rmtree(args.work_dir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
