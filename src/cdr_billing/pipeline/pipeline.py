"""Top-level pipeline orchestration.

The pipeline shards every input file into ``config.workers`` byte ranges
(see ``io.readers.compute_byte_range_shards``) and submits every
(file, shard) pair as one job to a single ``ProcessPoolExecutor`` sized at
``config.workers``. This keeps all cores busy throughout the run
regardless of how many input files there are, without needing to solve a
separate bin-packing problem across files of different sizes.

Results are reduced incrementally as each shard finishes (not all at
once at the end), so peak memory is roughly "N in-flight shards" rather
than "all shards ever produced".
"""
from __future__ import annotations

import csv
import os
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import List, Tuple

from cdr_billing.aggregation.aggregator import Aggregator, CountryLookup
from cdr_billing.config import PipelineConfig
from cdr_billing.dedup.dedup import DedupStats
from cdr_billing.errors import ConfigError
from cdr_billing.io.readers import compute_byte_range_shards
from cdr_billing.logging_conf import get_logger
from cdr_billing.models import ShardStats
from cdr_billing.pipeline.worker import ShardJob, process_shard

logger = get_logger(__name__)

_EXT = {"parquet": "parquet", "csv": "csv"}


@dataclass
class PipelineResult:
    stats: ShardStats = field(default_factory=ShardStats)
    dedup_stats: DedupStats = field(default_factory=DedupStats)
    elapsed_sec: float = 0.0
    shard_count: int = 0
    output_paths: List[str] = field(default_factory=list)
    aggregate_csv_path: str = ""
    malformed_sample_path: str = ""
    duplicate_sample_path: str = ""
    unrated_sample_path: str = ""

    @property
    def rows_per_sec(self) -> float:
        return self.stats.lines_read / self.elapsed_sec if self.elapsed_sec > 0 else 0.0

    def summary(self) -> dict:
        return {
            "lines_read": self.stats.lines_read,
            "parsed_ok": self.stats.parsed_ok,
            "malformed": self.stats.malformed,
            "duplicates": self.stats.duplicates,
            "unrated": self.stats.unrated,
            "cost_unknown": self.stats.cost_unknown,
            "rated_ok": self.stats.rated_ok,
            "elapsed_sec": round(self.elapsed_sec, 3),
            "rows_per_sec": round(self.rows_per_sec, 1),
            "shard_count": self.shard_count,
            "malformed_by_reason": self.stats.malformed_by_reason,
        }


def _write_samples_csv(path: str, samples: List[dict]) -> str:
    if not samples:
        return ""
    fieldnames = list(samples[0].keys())
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(samples)
    return path


def _validate_inputs(input_files: List[Tuple[str, str]], config: PipelineConfig) -> None:
    if not input_files:
        raise ConfigError("no input files provided")
    for path, vendor in input_files:
        if not os.path.exists(path):
            raise ConfigError(f"input file not found: {path}")
        if vendor not in ("medio", "sonus"):
            raise ConfigError(f"unknown vendor {vendor!r} for {path}")
    for label, path in (
        ("rate deck", config.rate_deck_path),
        ("routing table", config.routing_table_path),
        ("country prefix table", config.country_prefix_path),
    ):
        if not os.path.exists(path):
            raise ConfigError(f"{label} not found: {path}")


def run_pipeline(input_files: List[Tuple[str, str]], config: PipelineConfig) -> PipelineResult:
    """Run the full parse -> dedup -> rate -> route -> aggregate pipeline.

    Args:
        input_files: list of (file_path, vendor) pairs, e.g.
            ``[("data/medio_part000.cdr", "medio"), ("data/sonus_part000.csv", "sonus")]``.
        config: validated ``PipelineConfig``.
    """
    config.validate()
    _validate_inputs(input_files, config)

    rated_dir = os.path.join(config.output_dir, "rated")
    os.makedirs(rated_dir, exist_ok=True)
    os.makedirs(config.output_dir, exist_ok=True)

    ext = _EXT[config.output_format]
    jobs: List[ShardJob] = []
    for path, vendor in input_files:
        byte_shards = compute_byte_range_shards(path, config.workers)
        for start, end in byte_shards:
            idx = len(jobs)
            jobs.append(
                ShardJob(
                    global_shard_index=idx,
                    file_path=path,
                    vendor=vendor,
                    start_byte=start,
                    end_byte=end,
                    output_path=os.path.join(rated_dir, f"part-{idx:05d}.{ext}"),
                    output_format=config.output_format,
                    rate_deck_path=config.rate_deck_path,
                    routing_table_path=config.routing_table_path,
                    country_prefix_path=config.country_prefix_path,
                    dedup_strategy=config.dedup_strategy,
                    bloom_expected_items=config.bloom_expected_items,
                    bloom_false_positive_rate=config.bloom_false_positive_rate,
                    default_currency=config.default_currency,
                    sample_limit=config.quarantine_sample_limit,
                )
            )

    logger.info("submitting %d shard jobs across %d workers", len(jobs), config.workers)

    country_lookup = CountryLookup.load_csv(config.country_prefix_path)
    global_aggregator = Aggregator(country_lookup)
    global_stats = ShardStats()
    global_dedup_stats = DedupStats()
    malformed_samples: List[dict] = []
    duplicate_samples: List[dict] = []
    unrated_samples: List[dict] = []
    output_paths: List[str] = []

    t0 = time.perf_counter()

    if config.workers == 1:
        # Avoid process-pool overhead entirely for the single-worker case
        # (also makes debugging/tracebacks trivial -- runs in-process).
        for job in jobs:
            result = process_shard(job)
            _reduce_one(
                result, global_stats, global_dedup_stats, global_aggregator,
                malformed_samples, duplicate_samples, unrated_samples, output_paths,
                config.quarantine_sample_limit,
            )
    else:
        with ProcessPoolExecutor(max_workers=config.workers) as pool:
            futures = [pool.submit(process_shard, job) for job in jobs]
            for future in as_completed(futures):
                result = future.result()
                _reduce_one(
                    result, global_stats, global_dedup_stats, global_aggregator,
                    malformed_samples, duplicate_samples, unrated_samples, output_paths,
                    config.quarantine_sample_limit,
                )

    elapsed = time.perf_counter() - t0

    aggregate_csv_path = os.path.join(config.output_dir, "aggregate_report.csv")
    global_aggregator.write_csv(aggregate_csv_path)

    malformed_path = _write_samples_csv(
        os.path.join(config.output_dir, "malformed_sample.csv"), malformed_samples
    )
    duplicate_path = _write_samples_csv(
        os.path.join(config.output_dir, "duplicates_sample.csv"), duplicate_samples
    )
    unrated_path = _write_samples_csv(
        os.path.join(config.output_dir, "unrated_sample.csv"), unrated_samples
    )

    return PipelineResult(
        stats=global_stats,
        dedup_stats=global_dedup_stats,
        elapsed_sec=elapsed,
        shard_count=len(jobs),
        output_paths=output_paths,
        aggregate_csv_path=aggregate_csv_path,
        malformed_sample_path=malformed_path,
        duplicate_sample_path=duplicate_path,
        unrated_sample_path=unrated_path,
    )


def _reduce_one(
    result,
    global_stats: ShardStats,
    global_dedup_stats: DedupStats,
    global_aggregator: Aggregator,
    malformed_samples: List[dict],
    duplicate_samples: List[dict],
    unrated_samples: List[dict],
    output_paths: List[str],
    sample_cap: int,
) -> None:
    global_stats.merge(result.stats)
    global_dedup_stats.merge(result.dedup_stats)
    global_aggregator.merge(result.aggregator)
    output_paths.append(result.output_path)
    if len(malformed_samples) < sample_cap:
        malformed_samples.extend(result.malformed_samples[: sample_cap - len(malformed_samples)])
    if len(duplicate_samples) < sample_cap:
        duplicate_samples.extend(result.duplicate_samples[: sample_cap - len(duplicate_samples)])
    if len(unrated_samples) < sample_cap:
        unrated_samples.extend(result.unrated_samples[: sample_cap - len(unrated_samples)])
