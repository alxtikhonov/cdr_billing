"""Per-shard worker function run inside a ``ProcessPoolExecutor``.

Each worker is entirely "shared nothing": it loads its own copy of the
rate deck, routing table, country lookup and deduplicator rather than
sharing them with other workers over IPC. For reference tables of the
size used here (thousands of rows, not millions) the reload cost per
worker is milliseconds and is paid once per shard, not once per row --
trading a small constant amount of duplicated memory/CPU for zero
cross-process locking or serialization on the hot path.

**Dedup is local to each shard.** A worker only ever sees its own byte
range of its own input file, so ``Deduplicator`` here catches duplicates
that land within the same shard, which in practice is the overwhelming
majority of real switch retransmits (they tend to arrive close together
in the same export). It does **not** catch a duplicate whose two copies
happen to land in different shards. See ``pipeline.duckdb_ops`` for an
exact, global cross-shard dedup pass, and README "Known limitations" for
the full trade-off discussion.
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import List, NamedTuple, Optional

from cdr_billing.aggregation.aggregator import Aggregator, CountryLookup
from cdr_billing.dedup.dedup import DedupStats, create_deduplicator
from cdr_billing.errors import MalformedCDRError, NoRouteFoundError
from cdr_billing.io.readers import contains_replacement_char, iter_lines_in_range
from cdr_billing.io.writers import create_shard_writer, rated_cdr_to_row
from cdr_billing.models import MalformedReason, QuarantineReason, ShardStats
from cdr_billing.parsers.registry import get_parser
from cdr_billing.rating.engine import RatingEngine
from cdr_billing.rating.rate_table import RateTable
from cdr_billing.routing.router import RoutingTable


class ShardJob(NamedTuple):
    global_shard_index: int
    file_path: str
    vendor: str
    start_byte: int
    end_byte: int
    output_path: str
    output_format: str
    rate_deck_path: str
    routing_table_path: str
    country_prefix_path: str
    dedup_strategy: str
    bloom_expected_items: int
    bloom_false_positive_rate: float
    default_currency: str
    sample_limit: int


@dataclass
class ShardResult:
    stats: ShardStats
    aggregator: Aggregator
    dedup_stats: DedupStats
    malformed_samples: List[dict]
    duplicate_samples: List[dict]
    unrated_samples: List[dict]
    output_path: str


def _truncate(line: str, max_len: int = 300) -> str:
    return line if len(line) <= max_len else line[:max_len] + "...<truncated>"


def process_shard(job: ShardJob) -> ShardResult:
    t0 = time.perf_counter()

    parser = get_parser(job.vendor)
    rate_table = RateTable.load_csv(job.rate_deck_path)
    routing_table = RoutingTable.load_csv(job.routing_table_path)
    country_lookup = CountryLookup.load_csv(job.country_prefix_path)
    engine = RatingEngine(rate_table, default_currency=job.default_currency)
    dedup = create_deduplicator(
        job.dedup_strategy, job.bloom_expected_items, job.bloom_false_positive_rate
    )
    aggregator = Aggregator(country_lookup)

    stats = ShardStats(file_path=job.file_path, shard_index=job.global_shard_index)
    malformed_samples: List[dict] = []
    duplicate_samples: List[dict] = []
    unrated_samples: List[dict] = []

    os.makedirs(os.path.dirname(job.output_path) or ".", exist_ok=True)
    writer = create_shard_writer(job.output_format, job.output_path)

    local_line_no = 0
    try:
        for raw_line in iter_lines_in_range(job.file_path, job.start_byte, job.end_byte):
            local_line_no += 1
            line = raw_line.rstrip("\n").rstrip("\r")
            if not line:
                continue
            if parser.is_header(line):
                continue

            stats.lines_read += 1
            source_line = job.global_shard_index * 1_000_000_000 + local_line_no

            if contains_replacement_char(line):
                stats.malformed += 1
                reason = MalformedReason.ENCODING_ERROR.value
                stats.malformed_by_reason[reason] = stats.malformed_by_reason.get(reason, 0) + 1
                if len(malformed_samples) < job.sample_limit:
                    malformed_samples.append(
                        {
                            "source_file": job.file_path,
                            "source_line": source_line,
                            "reason": reason,
                            "detail": "invalid UTF-8 byte sequence",
                            "raw_line": _truncate(line),
                        }
                    )
                continue

            try:
                cdr = parser.parse_line(line, job.file_path, source_line)
            except MalformedCDRError as exc:
                stats.parsed_ok += 0
                stats.malformed += 1
                stats.malformed_by_reason[exc.reason] = (
                    stats.malformed_by_reason.get(exc.reason, 0) + 1
                )
                if len(malformed_samples) < job.sample_limit:
                    malformed_samples.append(
                        {
                            "source_file": job.file_path,
                            "source_line": source_line,
                            "reason": exc.reason,
                            "detail": exc.detail,
                            "raw_line": _truncate(exc.raw_line or line),
                        }
                    )
                continue

            stats.parsed_ok += 1

            if dedup.check_and_add(cdr.call_id):
                stats.duplicates += 1
                if len(duplicate_samples) < job.sample_limit:
                    duplicate_samples.append(
                        {
                            "source_file": job.file_path,
                            "source_line": source_line,
                            "call_id": cdr.call_id,
                        }
                    )
                continue

            try:
                rated = engine.rate(cdr)
            except NoRouteFoundError:
                stats.unrated += 1
                if len(unrated_samples) < job.sample_limit:
                    unrated_samples.append(
                        {
                            "source_file": job.file_path,
                            "source_line": source_line,
                            "call_id": cdr.call_id,
                            "destination_number": cdr.destination_number,
                            "term_carrier": cdr.term_carrier,
                            "reason": QuarantineReason.NO_RATE_FOUND.value,
                        }
                    )
                continue

            route_entry = routing_table.cost_for_peer(cdr.destination_number, cdr.term_carrier)
            if route_entry is not None:
                rated.term_peer = route_entry.peer
                rated.cost_micros_per_min = route_entry.cost_micros_per_min
                if rated.billed_seconds > 0:
                    rated.cost_micros = (
                        rated.billed_seconds * route_entry.cost_micros_per_min + 30
                    ) // 60
                    rated.margin_micros = rated.charge_micros - rated.cost_micros
            else:
                stats.cost_unknown += 1
                rated.term_peer = cdr.term_carrier
                rated.margin_micros = rated.charge_micros

            aggregator.add(rated)
            writer.write_row(rated_cdr_to_row(rated))
            stats.rated_ok += 1
    finally:
        writer.close()

    stats.elapsed_sec = time.perf_counter() - t0
    return ShardResult(
        stats=stats,
        aggregator=aggregator,
        dedup_stats=dedup.stats,
        malformed_samples=malformed_samples,
        duplicate_samples=duplicate_samples,
        unrated_samples=unrated_samples,
        output_path=job.output_path,
    )
