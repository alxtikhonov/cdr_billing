#!/usr/bin/env python3
"""Throughput benchmark for the CDR billing pipeline.

Measures, on *this* machine, right now:

1. Worker-scaling: throughput at 1/2/4 workers over the same input.
2. Dedup strategy cost: bloom vs. exact vs. none.
3. Output format cost: parquet vs. csv.
4. Stage breakdown: parse-only vs. +dedup/rate/route/aggregate vs. full
   pipeline (+ Parquet write), to show where time actually goes.

Results are written to ``benchmarks/results/<timestamp>.json`` and a
Markdown table is printed to stdout (also written to
``benchmarks/RESULTS.md`` when ``--update-results-md`` is passed).

**Important**: multiprocessing throughput scales with available CPU
cores. Run this on a multi-core machine to see the worker-scaling story
play out; on a single-core machine, adding workers only adds process
overhead. The script reports ``os.cpu_count()`` in its output specifically
so results are never read out of context.

Usage::

    python benchmarks/run_benchmark.py --record-count 1000000
"""
from __future__ import annotations

import argparse
import json
import multiprocessing
import os
import platform
import shutil
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from cdr_billing.config import PipelineConfig  # noqa: E402
from cdr_billing.errors import MalformedCDRError, NoRouteFoundError  # noqa: E402
from cdr_billing.generator.reference_tables import write_all_reference_tables  # noqa: E402
from cdr_billing.generator.synthetic import generate_part  # noqa: E402
from cdr_billing.parsers.medio import MedioParser  # noqa: E402
from cdr_billing.pipeline.pipeline import run_pipeline  # noqa: E402


def hardware_info() -> dict:
    return {
        "cpu_count": multiprocessing.cpu_count(),
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "machine": platform.machine(),
    }


def worker_scaling_benchmark(data_paths, reference_paths, work_dir, worker_counts):
    results = []
    for w in worker_counts:
        out_dir = os.path.join(work_dir, f"out_workers_{w}")
        cfg = PipelineConfig(
            workers=w,
            output_dir=out_dir,
            output_format="parquet",
            rate_deck_path=reference_paths["rate_deck"],
            routing_table_path=reference_paths["routing_table"],
            country_prefix_path=reference_paths["country_prefixes"],
            dedup_strategy="bloom",
        )
        t0 = time.perf_counter()
        result = run_pipeline(data_paths, cfg)
        wall = time.perf_counter() - t0
        results.append(
            {
                "workers": w,
                "lines_read": result.stats.lines_read,
                "elapsed_sec": round(wall, 3),
                "rows_per_sec": round(result.stats.lines_read / wall, 1),
            }
        )
        shutil.rmtree(out_dir, ignore_errors=True)
    return results


def dedup_strategy_benchmark(data_paths, reference_paths, work_dir):
    results = []
    for strategy in ("none", "bloom", "exact"):
        out_dir = os.path.join(work_dir, f"out_dedup_{strategy}")
        cfg = PipelineConfig(
            workers=1,
            output_dir=out_dir,
            output_format="parquet",
            rate_deck_path=reference_paths["rate_deck"],
            routing_table_path=reference_paths["routing_table"],
            country_prefix_path=reference_paths["country_prefixes"],
            dedup_strategy=strategy,
        )
        t0 = time.perf_counter()
        result = run_pipeline(data_paths, cfg)
        wall = time.perf_counter() - t0
        results.append(
            {
                "dedup_strategy": strategy,
                "lines_read": result.stats.lines_read,
                "elapsed_sec": round(wall, 3),
                "rows_per_sec": round(result.stats.lines_read / wall, 1),
            }
        )
        shutil.rmtree(out_dir, ignore_errors=True)
    return results


def output_format_benchmark(data_paths, reference_paths, work_dir):
    results = []
    for fmt in ("parquet", "csv"):
        out_dir = os.path.join(work_dir, f"out_format_{fmt}")
        cfg = PipelineConfig(
            workers=1,
            output_dir=out_dir,
            output_format=fmt,
            rate_deck_path=reference_paths["rate_deck"],
            routing_table_path=reference_paths["routing_table"],
            country_prefix_path=reference_paths["country_prefixes"],
            dedup_strategy="bloom",
        )
        t0 = time.perf_counter()
        result = run_pipeline(data_paths, cfg)
        wall = time.perf_counter() - t0
        results.append(
            {
                "output_format": fmt,
                "lines_read": result.stats.lines_read,
                "elapsed_sec": round(wall, 3),
                "rows_per_sec": round(result.stats.lines_read / wall, 1),
            }
        )
        shutil.rmtree(out_dir, ignore_errors=True)
    return results


def stage_breakdown_benchmark(data_path, reference_paths, work_dir):
    from cdr_billing.aggregation.aggregator import Aggregator, CountryLookup
    from cdr_billing.dedup.dedup import create_deduplicator
    from cdr_billing.rating.engine import RatingEngine
    from cdr_billing.rating.rate_table import RateTable
    from cdr_billing.routing.router import RoutingTable

    parser = MedioParser()
    with open(data_path, encoding="utf-8", errors="replace") as fh:
        lines = fh.readlines()
    n = len(lines)

    # Stage 1: parse only
    t0 = time.perf_counter()
    for i, raw in enumerate(lines):
        try:
            parser.parse_line(raw.rstrip("\n"), "bench", i)
        except MalformedCDRError:
            pass
    parse_only_sec = time.perf_counter() - t0

    # Stage 2: parse + dedup + rate + route + aggregate (no I/O write)
    rate_table = RateTable.load_csv(reference_paths["rate_deck"])
    routing_table = RoutingTable.load_csv(reference_paths["routing_table"])
    country_lookup = CountryLookup.load_csv(reference_paths["country_prefixes"])
    engine = RatingEngine(rate_table)
    dedup = create_deduplicator("bloom", max(1000, n), 0.0001)
    agg = Aggregator(country_lookup)

    t0 = time.perf_counter()
    for i, raw in enumerate(lines):
        try:
            cdr = parser.parse_line(raw.rstrip("\n"), "bench", i)
        except MalformedCDRError:
            continue
        if dedup.check_and_add(cdr.call_id):
            continue
        try:
            rated = engine.rate(cdr)
        except NoRouteFoundError:
            continue
        route = routing_table.cost_for_peer(cdr.destination_number, cdr.term_carrier)
        if route is not None:
            rated.term_peer = route.peer
            rated.cost_micros_per_min = route.cost_micros_per_min
            if rated.billed_seconds > 0:
                rated.cost_micros = (
                    rated.billed_seconds * route.cost_micros_per_min + 30
                ) // 60
                rated.margin_micros = rated.charge_micros - rated.cost_micros
        agg.add(rated)
    no_write_sec = time.perf_counter() - t0

    # Stage 3: full pipeline (parse + dedup + rate + route + aggregate + Parquet write)
    out_dir = os.path.join(work_dir, "out_stage_full")
    cfg = PipelineConfig(
        workers=1,
        output_dir=out_dir,
        output_format="parquet",
        rate_deck_path=reference_paths["rate_deck"],
        routing_table_path=reference_paths["routing_table"],
        country_prefix_path=reference_paths["country_prefixes"],
        dedup_strategy="bloom",
    )
    t0 = time.perf_counter()
    run_pipeline([(data_path, "medio")], cfg)
    full_sec = time.perf_counter() - t0
    shutil.rmtree(out_dir, ignore_errors=True)

    return [
        {"stage": "parse only", "elapsed_sec": round(parse_only_sec, 3),
         "rows_per_sec": round(n / parse_only_sec, 1)},
        {"stage": "+ dedup/rate/route/aggregate (no write)", "elapsed_sec": round(no_write_sec, 3),
         "rows_per_sec": round(n / no_write_sec, 1)},
        {"stage": "+ Parquet write (full pipeline)", "elapsed_sec": round(full_sec, 3),
         "rows_per_sec": round(n / full_sec, 1)},
    ]


def to_markdown(all_results: dict) -> str:
    hw = all_results["hardware"]
    lines = []
    lines.append(f"_Generated {all_results['timestamp']} on {hw['platform']}, "
                  f"{hw['cpu_count']} CPU(s), Python {hw['python_version']}._")
    lines.append("")
    half = all_results["record_count"] // 2
    lines.append(
        f"Benchmark dataset: {all_results['record_count']:,} synthetic CDR records "
        f"({half:,} Medio + {half:,} Sonus)."
    )
    lines.append("")

    lines.append("### Worker scaling")
    lines.append("")
    lines.append("| Workers | Rows read | Elapsed (s) | Rows/sec |")
    lines.append("|---|---|---|---|")
    for r in all_results["worker_scaling"]:
        lines.append(
            f"| {r['workers']} | {r['lines_read']:,} | {r['elapsed_sec']} | "
            f"{r['rows_per_sec']:,} |"
        )
    lines.append("")

    lines.append("### Dedup strategy cost (workers=1)")
    lines.append("")
    lines.append("| Strategy | Rows read | Elapsed (s) | Rows/sec |")
    lines.append("|---|---|---|---|")
    for r in all_results["dedup_strategy"]:
        lines.append(
            f"| {r['dedup_strategy']} | {r['lines_read']:,} | {r['elapsed_sec']} | "
            f"{r['rows_per_sec']:,} |"
        )
    lines.append("")

    lines.append("### Output format cost (workers=1)")
    lines.append("")
    lines.append("| Format | Rows read | Elapsed (s) | Rows/sec |")
    lines.append("|---|---|---|---|")
    for r in all_results["output_format"]:
        lines.append(
            f"| {r['output_format']} | {r['lines_read']:,} | {r['elapsed_sec']} | "
            f"{r['rows_per_sec']:,} |"
        )
    lines.append("")

    lines.append("### Stage breakdown (workers=1, Medio input only)")
    lines.append("")
    lines.append("| Stage | Elapsed (s) | Rows/sec |")
    lines.append("|---|---|---|")
    for r in all_results["stage_breakdown"]:
        lines.append(f"| {r['stage']} | {r['elapsed_sec']} | {r['rows_per_sec']:,} |")
    lines.append("")

    best_rate = max(r["rows_per_sec"] for r in all_results["worker_scaling"])
    for target in (10_000_000, 100_000_000):
        est_seconds = target / best_rate
        lines.append(
            f"_Linear extrapolation only (see README Known Limitations): at "
            f"{best_rate:,.0f} rows/sec, {target:,} rows would take "
            f"~{est_seconds / 60:,.1f} minutes on hardware identical to this "
            f"benchmark machine._"
        )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--record-count", type=int, default=1_000_000)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--work-dir", default="/tmp/cdr_billing_benchmark")
    parser.add_argument("--results-dir", default=os.path.join(
        os.path.dirname(__file__), "results"))
    parser.add_argument("--update-results-md", action="store_true")
    args = parser.parse_args()

    shutil.rmtree(args.work_dir, ignore_errors=True)
    os.makedirs(args.work_dir, exist_ok=True)
    os.makedirs(args.results_dir, exist_ok=True)

    print("Writing reference tables...", file=sys.stderr)
    reference_paths = write_all_reference_tables(os.path.join(args.work_dir, "reference"))

    half = args.record_count // 2
    medio_path = os.path.join(args.work_dir, "medio.cdr")
    sonus_path = os.path.join(args.work_dir, "sonus.csv")
    print(f"Generating {half:,} Medio + {half:,} Sonus synthetic records...", file=sys.stderr)
    generate_part("medio", half, medio_path, seed=1, malformed_rate=0.001, duplicate_rate=0.0005)
    generate_part("sonus", half, sonus_path, seed=2, malformed_rate=0.001, duplicate_rate=0.0005)
    data_paths = [(medio_path, "medio"), (sonus_path, "sonus")]

    print("Running worker-scaling benchmark...", file=sys.stderr)
    worker_scaling = worker_scaling_benchmark(
        data_paths, reference_paths, args.work_dir, args.workers
    )

    smaller_half = min(half, 150_000)
    smaller_medio = os.path.join(args.work_dir, "medio_small.cdr")
    smaller_sonus = os.path.join(args.work_dir, "sonus_small.csv")
    generate_part("medio", smaller_half, smaller_medio, seed=3, malformed_rate=0.001,
                  duplicate_rate=0.0005)
    generate_part("sonus", smaller_half, smaller_sonus, seed=4, malformed_rate=0.001,
                  duplicate_rate=0.0005)
    smaller_paths = [(smaller_medio, "medio"), (smaller_sonus, "sonus")]

    print("Running dedup-strategy benchmark...", file=sys.stderr)
    dedup_strategy = dedup_strategy_benchmark(smaller_paths, reference_paths, args.work_dir)

    print("Running output-format benchmark...", file=sys.stderr)
    output_format = output_format_benchmark(smaller_paths, reference_paths, args.work_dir)

    print("Running stage-breakdown benchmark...", file=sys.stderr)
    stage_breakdown = stage_breakdown_benchmark(smaller_medio, reference_paths, args.work_dir)

    all_results = {
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "hardware": hardware_info(),
        "record_count": args.record_count,
        "worker_scaling": worker_scaling,
        "dedup_strategy": dedup_strategy,
        "output_format": output_format,
        "stage_breakdown": stage_breakdown,
    }

    ts_name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    json_path = os.path.join(args.results_dir, f"{ts_name}.json")
    with open(json_path, "w", encoding="utf-8") as fh:
        json.dump(all_results, fh, indent=2)
    print(f"Wrote {json_path}", file=sys.stderr)

    markdown = to_markdown(all_results)
    print(markdown)

    if args.update_results_md:
        results_md_path = os.path.join(os.path.dirname(__file__), "RESULTS.md")
        with open(results_md_path, "w", encoding="utf-8") as fh:
            fh.write("# Benchmark results\n\n")
            fh.write(markdown)
            fh.write("\n")
        print(f"Updated {results_md_path}", file=sys.stderr)

    shutil.rmtree(args.work_dir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
