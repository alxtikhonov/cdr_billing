# CDR Billing — Medio & Sonus rating/billing pipeline

![CDR Billing — high-throughput telecom billing and rating engine](assets/cover.png)

[![CI](https://github.com/alxtikhonov/cdr_billing/actions/workflows/ci.yml/badge.svg)](https://github.com/alxtikhonov/cdr_billing/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.9%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

A high-throughput CDR (Call Detail Record) rating and billing pipeline for
wholesale VoIP traffic terminated through **Medio** and **Sonus**
softswitches/SBCs. It parses both vendors' CDR exports, quarantines malformed
lines, deduplicates calls, rates them against a longest-prefix-match rate deck
with realistic billing increments, computes least-cost-routing costs and margin
from the actual termination peer, aggregates billing buckets, and reconciles
rated output against a counterparty's records.

Built to run on plain **multiprocessing + Parquet**, with an optional **DuckDB**
engine for exact cross-shard dedup verification and SQL aggregation/
reconciliation over already-rated output.

Targets Python **3.9+** on purpose (see [Design Decisions & Trade-offs](#design-decisions--trade-offs)).

> **On the exact Medio/Sonus field layouts**: this project implements
> *plausible, clearly documented* CDR field layouts for both vendors
> (pipe-delimited for Medio, CSV for Sonus) modeled on common wholesale VoIP
> CDR conventions — not a licensed or vendor-published spec. Real deployments
> must adjust `parsers/medio.py` / `parsers/sonus.py` field indices to match
> their switch export. See [Known Limitations](#known-limitations).

## Table of contents

- [Problem Statement](#problem-statement)
- [Solution](#solution)
- [Sample Output](#sample-output)
- [Architecture](#architecture)
- [Key Features](#key-features)
- [Technology Stack](#technology-stack)
- [Quick Start](#quick-start)
- [Docker](#docker)
- [Configuration](#configuration)
- [CLI Reference](#cli-reference)
- [Synthetic Data Generator](#synthetic-data-generator)
- [Performance Benchmarks](#performance-benchmarks)
- [Testing](#testing)
- [Design Decisions & Trade-offs](#design-decisions--trade-offs)
- [Known Limitations](#known-limitations)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [Project Structure](#project-structure)
- [Documentation](#documentation)
- [License](#license)

## Problem Statement

Wholesale VoIP carriers terminate enormous volumes of calls through
softswitches that export CDRs in vendor-specific text formats. Billing teams
must turn those lines into money:

* parse heterogeneous recordings (different delimiters, timestamp formats,
  disposition codes) without silently losing records;
* survive the messy parts of real switch exports — malformed lines, truncated
  fields, invalid UTF-8, switch retransmits/duplicates;
* rate each call with the right destination prefix, carrier override, minimum
  duration, rounding increment and connect fee, using exact money arithmetic;
* compute termination cost and margin from the peer that actually carried the
  call, not just a forward-looking least-cost route;
* aggregate into billing buckets and reconcile totals against a counterparty's
  CDRs or invoice, flagging missing and out-of-tolerance calls;
* do all of this at tens to hundreds of millions of records without a cluster.

Spreadsheets and ad-hoc scripts do not scale, floats quietly lose precision
across millions of additions, and a SQL engine alone still has to solve the
row-at-a-time parsing and rating problem. That is the gap this repository
fills.

## Solution

A batch pipeline with a deliberately small core and explicit boundaries:

1. **Shard** each input file into newline-safe byte ranges (Hadoop/Spark-style
   input splits, implemented with the Python standard library).
2. **Map** each shard through a shared-nothing worker process: parse →
   quarantine malformed → deduplicate → rate → route/margin → aggregate →
   write rated Parquet/CSV. Every worker loads its own private copy of the
   rate deck, routing table and country table, so there are no locks or shared
   mutable state on the hot path.
3. **Reduce** per-shard results incrementally as shards complete into one
   `aggregate_report.csv`, one set of rated shards (Parquet by default), and
   bounded quarantine samples for malformed, duplicate and unrated records.
   Counters are always complete even when samples are capped.
4. **Post-process optionally with DuckDB** over the rated Parquet: exact
   cross-shard duplicate verification, SQL `GROUP BY` aggregation with a
   different grouping, and `FULL OUTER JOIN` reconciliation.
5. **Reconcile** with the counterparty using either the pure-Python
   tolerance-based `Reconciler` (variance classification + CSV detail) or the
   DuckDB path (matched/missing counts and charge totals).

All money is integer **micros** (1 unit = 1,000,000 micros); decimal rate
strings are parsed once at load with `Decimal` rounding half-up. See
[docs/financial-accuracy.md](docs/financial-accuracy.md).

## Sample Output

Real output from a 40,000-record run (20k Medio + 20k Sonus, 4 workers,
`--engine duckdb`), verbatim from the sample session in
[docs/examples.md](docs/examples.md):

![Sample cdr-billing run output](assets/screenshots/cli-run.png)

```json
{
  "lines_read": 40000,
  "parsed_ok": 39954,
  "malformed": 46,
  "duplicates": 18,
  "unrated": 0,
  "cost_unknown": 0,
  "rated_ok": 39936,
  "elapsed_sec": 2.04,
  "rows_per_sec": 19610.0,
  "shard_count": 16,
  "malformed_by_reason": {
    "BAD_DURATION": 12,
    "FIELD_COUNT_MISMATCH": 12,
    "ENCODING_ERROR": 5,
    "BAD_NUMBER": 13,
    "BAD_TIMESTAMP": 4
  }
}
duckdb cross-shard dedup verification:
{
  "unique_call_ids": 39934,
  "cross_shard_duplicate_rows": 2,
  "duplicate_charge_total": 0.076
}
```

`aggregate_report.csv` buckets look like this (header + first rows):

```csv
bucket_date,orig_carrier,term_carrier,country,total_calls,answered_calls,asr_pct,total_billed_minutes,aloc_sec,total_charge,total_cost,total_margin
2026-12-16,CARR-001,CARR-002,BR,1,1,100.0,1.0,60.0,0.024,0.015513,0.008487
2026-12-16,CARR-001,CARR-002,BY,1,1,100.0,5.0,300.0,0.26,0.16607,0.09393
2026-12-16,CARR-001,CARR-002,DE,4,4,100.0,7.0,105.0,0.056,0.035434,0.020566
```

Note the 2 cross-shard duplicate rows (worth $0.076) that in-shard dedup could
not see with 16 shards; the DuckDB check reports them. It does not delete them
from rated output.

A real reconciliation example (49,923 rated records vs a perturbed 49,660-row
counterparty view) is committed under
[`examples/reconciliation/`](examples/reconciliation/): 49,410 matched
(48,882 within tolerance, 528 with variance), 513 missing in theirs, 250
missing in ours, charge delta $6.921488, with the pure-Python and DuckDB
implementations agreeing on all shared totals. Full walkthrough:
[docs/examples.md](docs/examples.md).

## Architecture

![CDR Billing pipeline architecture](assets/architecture.svg)

At a glance:

1. Every uncompressed input file is split into up to `WORKERS` newline-safe
   byte ranges (`io.readers.compute_byte_range_shards`); `.gz` files always
   run as one sequential shard.
2. Each shard runs independently in a `ProcessPoolExecutor` worker through
   parse → malformed quarantine → dedup → rate → route/margin → aggregate →
   write, with a private copy of the reference tables and zero shared mutable
   state between workers.
3. Results are reduced incrementally as shards complete into one
   `aggregate_report.csv`, one set of rated Parquet/CSV shard files, and
   bounded samples of every quarantined category.
4. An optional DuckDB pass runs exact cross-shard dedup verification and can
   re-aggregate or reconcile rated Parquet at SQL speed without re-parsing
   anything.

The SVG above is generated/maintained as the current static diagram; a
Mermaid version, the per-record decision flow, the engine comparison table and
the post-processing API detail are in
[docs/architecture.md](docs/architecture.md).

## Key Features

| Capability | Where | Notes |
|---|---|---|
| Synthetic CDR generator | `generator/synthetic.py` | Weighted carrier/prefix traffic, ~80% ASR, log-normal durations, independently configurable malformed/duplicate injection, reproducible via seed. See [docs/generator.md](docs/generator.md) |
| Carrier / peer model | `generator/reference_data.py`, `routing/router.py` | 20 synthetic carrier codes shared by origination and termination |
| Source / destination numbers | `parsers/*`, `models.py` | E.164-style digits, validated on parse |
| Duration / billing increments | `rating/engine.py` | Minimum-duration floor + round-up increment (e.g. 6/6, 60/60) |
| Termination rates | `rating/rate_table.py` | CSV-loaded prefix trie, longest-prefix-match, carrier-specific overrides, effective-dated versions chosen by the call's UTC start date; Decimal → integer micros at load |
| Routing | `routing/router.py` | Priority- and cost-ranked LCR candidates with prefix-depth fallback |
| Peering / margin | `routing/router.py`, `pipeline/worker.py` | Actual termination-peer cost lookup feeds cost and margin; missing cost is counted (`cost_unknown`) |
| Rating and money math | `rating/engine.py`, `models.py` | Integer-micros arithmetic, connect fees, unanswered calls rated at zero charge |
| Financial accuracy | `docs/financial-accuracy.md` | Decimal load-time parsing, half-up rounding, explicit currency handling and limits |
| Aggregation | `aggregation/aggregator.py`, `pipeline/duckdb_ops.py` | Streaming mergeable buckets by date/carrier/carrier/country; optional DuckDB `GROUP BY` |
| Reconciliation | `reconciliation/reconciler.py`, `pipeline/duckdb_ops.py`, `examples/` | Tolerance-based pure-Python matching + variance CSV, or DuckDB `FULL OUTER JOIN`; worked example |
| Duplicate detection | `dedup/dedup.py`, `pipeline/duckdb_ops.py` | Exact hash set, from-scratch Bloom filter, or off; DuckDB exact cross-shard verification |
| Malformed CDR handling | `parsers/*`, `pipeline/worker.py` | Field count, timestamp, duration, number and invalid UTF-8 detection; every record counted, examples quarantined with a reason |
| Benchmarks | `benchmarks/` | Real measured pipeline/DuckDB results, volume chart, reproducible scripts |
| Docs and examples | `docs/`, `examples/` | Architecture, generator, benchmarks, financial accuracy, reconciliation walkthrough |

## Technology Stack

| Layer | Choice | Role |
|---|---|---|
| Language | Python 3.9+ (CI matrix 3.9–3.12) | Pipeline, parsers, rating, CLI |
| Parallelism | Standard-library `multiprocessing` / `ProcessPoolExecutor` | Shared-nothing byte-range workers |
| Columnar I/O | PyArrow ≥ 12 (`pyarrow.parquet`) | Required dependency; rated output in Parquet |
| SQL post-processing | DuckDB ≥ 0.9 (optional extra) | Cross-shard dedup verification, aggregation, reconciliation |
| Configuration | `python-dotenv` + environment variables | Same code path locally, in CI and in Docker |
| Money parsing | `decimal.Decimal` at load boundaries, integer micros in the hot path | Exact, auditable amounts |
| Testing / lint | pytest, pytest-cov, ruff (`E`, `F`, `I`) | Unit + integration tests, coverage, lint |
| Automation | GitHub Actions, Docker | Multi-version test matrix, image build + CLI smoke test |

## Quick Start

```bash
git clone https://github.com/alxtikhonov/cdr_billing.git && cd cdr_billing
python3 -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[duckdb,dev]"

# 1. Generate synthetic traffic (200k Medio + 200k Sonus records,
#    ~0.1% malformed, ~0.05% duplicate, 2 files each for demonstration)
cdr-billing generate --vendor medio --count 200000 --output-dir ./data --parts 2 --seed 42
cdr-billing generate --vendor sonus --count 200000 --output-dir ./data --parts 2 --seed 43

# 2. Run the full pipeline (uses the committed reference/*.csv by default)
cdr-billing run \
  --medio "./data/medio_part*.cdr" \
  --sonus "./data/sonus_part*.csv" \
  --workers 4 \
  --output-dir ./output \
  --engine duckdb

# 3. Inspect the output
head output/aggregate_report.csv
ls output/rated/
head output/malformed_sample.csv
```

`cdr-billing run --engine duckdb` prints the normal run summary followed by an
exact cross-shard duplicate check; omit `--engine duckdb` (or don't install
the `duckdb` extra) to run the pure-Python path only. The CLI flag overrides
the `ENGINE` environment variable.

A smaller, fully captured session (including DuckDB aggregation and a
reconciliation walkthrough) is in [docs/examples.md](docs/examples.md).

## Docker

```bash
cp .env.example .env   # optional, defaults work as-is
docker compose run --rm generate   # writes synthetic data into ./data
docker compose run --rm run        # runs the pipeline, writes into ./output
docker compose run --rm cdr-billing aggregate --input-glob /app/output/rated/*.parquet
```

This is a batch pipeline, not a long-running service, so these are
`docker compose run` targets rather than something you `up`. See
`docker-compose.yml` / `Dockerfile` (built on `python:3.9-slim` deliberately —
see [Design Decisions & Trade-offs](#design-decisions--trade-offs)).

> Docker was not available in the environment where the original project and
> this documentation refresh were run, so the image build was not executed
> locally. The CI workflow (`.github/workflows/ci.yml`) builds the image and
> runs `cdr-billing --help` on every push; the dependency/entry-point path
> (`pip install -e ".[duckdb,dev]"` + console script) is what was exercised
> locally.

## Configuration

Every setting has a working default (see `src/cdr_billing/config.py`);
`.env` is only needed to override. Copy `.env.example` to `.env` and adjust, or
pass CLI flags (which take precedence over the environment). Key variables:

| Variable | Default | Meaning |
|---|---|---|
| `WORKERS` | `os.cpu_count()` | Worker process count |
| `OUTPUT_FORMAT` | `parquet` | `parquet` or `csv` |
| `ENGINE` | `python` | `python` or `duckdb` (adds cross-shard dedup verification after the run; `--engine` overrides) |
| `DEDUP_STRATEGY` | `bloom` | `bloom`, `exact`, or `none` |
| `BLOOM_EXPECTED_ITEMS` / `BLOOM_FALSE_POSITIVE_RATE` | `10000000` / `0.0001` | Bloom filter sizing |
| `RATE_DECK_PATH` / `ROUTING_TABLE_PATH` / `COUNTRY_PREFIX_PATH` | `./reference/*.csv` | Reference data |
| `DEFAULT_CURRENCY` | `USD` | Used when a rate-deck row has no currency |
| `QUARANTINE_SAMPLE_LIMIT` | `1000` | Max sample rows kept per quarantine category (full counts always reported) |

The full list with comments is in [`.env.example`](.env.example).

## CLI Reference

```text
cdr-billing generate      # synthetic Medio/Sonus CDR files
cdr-billing run           # full parse → dedup → rate → route → aggregate pipeline
cdr-billing aggregate     # (re-)aggregate existing rated Parquet via DuckDB
cdr-billing dedup-verify  # exact cross-shard duplicate check via DuckDB
cdr-billing reconcile     # reconcile rated output against a counterparty Parquet dataset
```

Run `cdr-billing <subcommand> --help` for full flag lists. `run` accepts
repeatable `--medio` / `--sonus` file paths or globs, `--workers`,
`--output-dir`, `--output-format`, `--rate-deck`, `--routing-table`,
`--country-prefixes`, `--dedup-strategy`, `--engine`, and `--env-file`.

## Synthetic Data Generator

Synthetic Medio/Sonus traffic is a first-class part of the repository,
implemented in `src/cdr_billing/generator/synthetic.py` and exposed as
`cdr-billing generate`:

```bash
cdr-billing generate --vendor medio --count 200000 --output-dir ./data \
  --parts 2 --seed 42 --malformed-rate 0.001 --duplicate-rate 0.0005
```

It generates weighted destination traffic (including more-specific prefixes
that exercise longest-prefix-match), ~80% answered calls, log-normal durations,
and independently controlled malformed/duplicate injection (field-count,
timestamp, duration, number and genuinely invalid UTF-8 corruption; duplicates
are recent switch retransmits). Generation is seeded per `(seed, part)` and
parallelizes across parts. `python scripts/generate_reference_data.py`
regenerates the committed sample rate deck / routing table / country prefixes
from the same carrier and prefix universe.

Full flags, output naming, determinism rules and Python API are documented in
[docs/generator.md](docs/generator.md).

## Performance Benchmarks

Full methodology, tables, raw JSON links and caveats:
[docs/benchmarks.md](docs/benchmarks.md) and
[benchmarks/RESULTS.md](benchmarks/RESULTS.md). The chart below is generated
from committed measured results (`benchmarks/results/engine-comparison-20261216T084900Z.json`):

![Throughput vs data volume](assets/benchmarks-volume.svg)

Summary of measured runs on two very different machines:

| Measurement | Original 1-vCPU Linux sandbox (2026-08-21) | 12-thread Windows 11 host (2026-12-16) |
|---|---|---|
| Full pipeline, 500k records, 1 worker | 19,142 rows/s | 12,320 rows/s |
| Full pipeline, 500k records, best worker count | 19,142 rows/s (1 worker; more workers were slower) | 44,149 rows/s (8 workers; 12 workers plateaued at 43,905) |
| Parse-only stage (150k Medio rows, 1 worker) | 62,233 rows/s | 36,138 rows/s |
| DuckDB `GROUP BY` over rated Parquet | 7,854,607 rows/s (separate run, 998,553 rows) | 11,103,884 rows/s (median, 998,559 rows) |
| DuckDB cross-shard dedup verification | 2,847,033 rows/s | 3,823,472 rows/s |
| 100M records | ~87 min linear extrapolation from the measured single-core rate; ~7 min on a hypothetical 16-core box at 80% efficiency (**projected, not measured**) | ~37.8 min linear extrapolation from the measured 8-worker rate (**not measured at 100M**) |

The DuckDB rows/sec figures come from SQL over already-rated Parquet; they
exclude parsing, rating and routing and are **not** end-to-end numbers. They
show that the Python per-record loop, not SQL aggregation, is the throughput
ceiling. DuckDB post-processing took ~0.06–0.26 s at up to 1M records in the
new volume run, while the 8-worker pipeline took 15.6 s at 1M.

Reproduce on your own hardware:

```bash
# Pipeline tables (worker scaling, dedup, format, stage breakdown)
python benchmarks/run_benchmark.py --record-count 500000 \
  --workers 1 2 4 8 12 --work-dir /tmp/cdr_billing_benchmark

# Volume scaling + DuckDB comparison (requires the duckdb extra)
python benchmarks/run_engine_comparison.py \
  --record-counts 100000 250000 500000 1000000 --workers 1 4 8 --repeats 3

# Regenerate the chart from the new JSON
python benchmarks/render_volume_chart.py \
  --input-json benchmarks/results/engine-comparison-<timestamp>.json \
  --output assets/benchmarks-volume.svg
```

## Testing

```bash
pip install -e ".[duckdb,dev]"
pytest -q                                              # 138 tests, unit + integration
pytest --cov=cdr_billing --cov-report=term-missing     # last measured: 94% line coverage
ruff check src tests                                   # lint (E/F/I rules; see pyproject.toml)
```

Test layout:

- `tests/unit/` — one file per module: parsers, rate table (including Decimal
  conversion), rating engine, router, dedup (including a statistical Bloom
  false-positive bound test), aggregator, reconciler, byte-range sharding,
  writers, generator, DuckDB ops, reference-table generation, config, models.
- `tests/integration/` — full pipeline end-to-end (stat consistency,
  malformed/duplicate rate tolerance, single- vs. multi-worker dedup
  trade-off, aggregate/shard charge totals matching exactly, CSV vs. Parquet,
  missing-input error handling) and CLI entry points (including `--engine duckdb`).

CI (`.github/workflows/ci.yml`) runs ruff, the full test suite with coverage on
Python 3.9–3.12, and a Docker image build + smoke test on every push. The
138-test / 94% coverage figure was last measured locally on Windows with
Python 3.12.10, PyArrow 26.0.1 and DuckDB 2.0.1; CI is the cross-version
verification.

## Design Decisions & Trade-offs

Deliberate design choices and what they cost:

- **Python 3.9 as the floor, not 3.12.** No PEP 604 `X | None` unions, no
  `match`, no `dataclass(slots=True)` (3.10+). `NormalizedCDR` and `RatedCDR`
  combine `@dataclass` with a hand-written `__slots__` tuple, which works back
  to 3.9. Cost: slightly more verbose type hints (`Optional[X]` instead of
  `X | None`); benefit: installs and runs unmodified on any 3.9+ interpreter,
  which matters for billing infrastructure that lags Python upgrades. CI covers
  the 3.9–3.12 matrix.
- **Integer micros for money, Decimal only at the input boundary.** Floats
  drift across hundreds of millions of additions; `Decimal` is slower in a
  per-row hot path. Rate/cost decimal strings are parsed once at load with
  `Decimal` and quantized half-up to micros; everything after that is exact
  integer arithmetic (`(billed_seconds * rate_micros_per_min + 30) // 60` is
  round-half-up). Cost: an explicit conversion/formatting boundary on inputs
  and reports. See [docs/financial-accuracy.md](docs/financial-accuracy.md).
- **Prefix trie for rating/routing, not a compiled sorted-range table.** A
  dict-of-dict trie gives longest-prefix-match in ~15 lookups (one per digit)
  and is trivial to build incrementally from CSV. A flattened numeric-range
  table could be faster still, but the stage breakdown shows parsing and
  per-row object construction dominate, not trie lookup.
- **`csv` module for Sonus parsing, not `str.split(",")`.** Correctly handles
  quoted fields containing commas at a measurable throughput cost. Chosen for
  correctness; a hand-rolled splitter is the natural optimization if your
  export never quotes fields.
- **Shared-nothing multiprocessing workers**, each loading a private copy of
  the (small) reference tables, instead of shared memory/manager structures.
  Zero cross-process locking on the hot path at the cost of per-worker reload
  and duplicated memory proportional to worker count — fine at the thousands
  of reference rows here. Measured effect: on the 12-thread/6-core Windows host
  throughput rose to 8 workers and plateaued at 12; on the original 1-core
  sandbox extra workers only added overhead. Both are documented in
  [docs/benchmarks.md](docs/benchmarks.md).
- **In-shard (local) duplicate detection by default, not global.** A worker
  only sees its own byte range, so it catches duplicates that land in the same
  shard — the vast majority of switch retransmits. Catching cross-shard
  duplicates requires one worker per file (shard count 1, exhaustive by
  construction) or the DuckDB `dedup_verify()` pass, which reports the exact
  global duplicates and their charge. The measured 8-worker runs found 1 and 4
  cross-shard duplicate rows at 250k and 500k records. Report-only behavior is
  intentional: billed output is not silently rewritten.
- **Bloom dedup trades CPU for memory, not the other way around.** At 300k keys
  Bloom was slower than (or within noise of) an exact `set`; its win is memory
  at high cardinality. `DEDUP_STRATEGY` is configurable so deployments can tune
  this. Bloom can drop a unique call on a false positive (default 0.0001);
  choose `exact` or single-worker runs for financial-grade exactness.
- **Parquet by default, CSV as a fallback**, behind a common `ShardWriter`
  interface. Parquet keeps a schema, compresses well and is what DuckDB reads.
  The CSV path exists for quick inspection; measured write throughput was
  mixed (Parquet faster in one environment, CSV in another), so Parquet is
  chosen for schema and downstream interop, not an unconditional write-speed
  claim.
- **Naive (timezone-unaware) UTC datetimes throughout.** Every parsed timestamp
  is assumed UTC; there is no per-switch timezone configuration. Deliberate
  scope cut (ruff's `DTZ` family is disabled for this reason), documented in
  Known Limitations and on the roadmap.
- **DuckDB is additive, not a replacement engine.** Parsing, in-shard dedup,
  rating and routing always run through the same Python code; DuckDB only
  accelerates SQL-shaped stages (cross-shard dedup verification, aggregation,
  reconciliation) once Parquet exists. This keeps the core dependency-light
  while getting measured 60–800× per-row speedups on those SQL stages relative
  to the end-to-end pipeline. **Not apples-to-apples**: DuckDB does not parse,
  rate or route.

## Known Limitations

- **CDR field layouts are illustrative, not vendor-published specs.** See the
  note at the top. Adjust field indices in `parsers/medio.py` /
  `parsers/sonus.py` to match a real export.
- **Naive UTC only.** No timezone handling, DST awareness or per-switch clock
  configuration; a multi-region deployment needs timezone-aware timestamps.
- **Local (in-shard) dedup is not globally exact.** Use `workers=1` per file
  for exhaustive in-shard dedup, or run the DuckDB `dedup_verify()` pass for an
  exact global report. `dedup_verify()` does **not** remove duplicate rows from
  rated Parquet.
- **Bloom dedup is probabilistic.** A tunable fraction of unique records can be
  dropped as duplicates (default false-positive target 0.0001). Use
  `DEDUP_STRATEGY=exact` when that error is unacceptable.
- **`.gz` inputs cannot be sharded.** Gzip has no random access to a line
  boundary, so a `.gz` file is processed as one sequential shard by one worker.
  Store large inputs uncompressed or pre-split them.
- **`source_line` is shard-relative, not the literal file line number.** It is
  `shard_index * 1_000_000_000 + local_line_number` — globally unique and
  sortable, but not the line `sed -n` would show. Fine for programmatic
  lookup, not exact file-line auditing.
- **Country lookup table is illustrative (23 entries).** `CountryLookup` is a
  simple swappable longest-prefix lookup; point it at a maintained E.164 table
  for production.
- **Single-machine only.** No distributed backend (Spark/Ray/Dask); `WORKERS`
  is bounded by cores on one host. The shared-nothing design would generalize,
  but is not implemented here.
- **No crash recovery / resumable runs.** If the process dies mid-run,
  already-written shard output remains but there is no checkpoint/resume;
  re-runs start from scratch.
- **No schema versioning for Parquet output.** `RATED_CDR_SCHEMA` in
  `io/writers.py` is the source of truth; changing it has no migration path
  for previously written files.
- **Reference tables are fully loaded into every worker.** Fine at thousands
  of rows; a rate deck with tens of millions of prefixes needs a different
  loading strategy (memory-mapped or shared once via shared memory).
- **Currency conversion is not implemented.** Currencies are carried on rated
  rows; there is no FX conversion, and the aggregator bucket key does not
  include currency, so mixing currencies in one rate deck would sum
  incompatible units. All sample reference data is USD.
- **Effective-dated rates use the naive UTC call start date.** Rate lookup
  picks the newest `effective_from` on or before `start_time.date()`; a call
  is rated wholly at the rate active at its start (no mid-call proration). See
  [Financial accuracy](docs/financial-accuracy.md).
- **DuckDB reconciliation has no variance classification** (matched/missing
  counts and totals only); use the pure-Python `Reconciler` when per-call
  tolerance details are needed. `reconcile_duckdb()` assumes unique `call_id`
  values on each side and joins on `call_id`, `billed_seconds`,
  `charge_micros`.
- **DuckDB `aggregate_duckdb()` groups by date, origination carrier and
  termination carrier only** — unlike the Python aggregator it has no country
  column and no `aloc_sec`.
- **Reference rates are illustrative**, not a real rate card; the committed
  reference deck is a small synthetic sample.
- **Benchmark numbers are environment-specific.** The original measurements
  were on a 1-vCPU sandbox; the newer ones are on a 6-core/12-thread Windows
  laptop-class CPU. They are single runs (pipeline) or medians of 3 (DuckDB)
  with synthetic traffic, not a production guarantee. The original separate
  DuckDB timing JSON was not committed (the numbers live in
  `benchmarks/RESULTS.md`); the new volume/DuckDB run commits raw JSON and is
  executed by `benchmarks/run_engine_comparison.py`.
- **Docker image build was not executed locally** in the original environment
  or during this documentation refresh (no Docker daemon available); CI builds
  and smoke-tests the image on every push. See [Docker](#docker).
- **No authentication, multi-tenancy, or persistent database.** This is a batch
  CLI pipeline over flat files, not a service: no API server, user/tenant
  model, or long-lived database beyond the Parquet/CSV files it writes.

## Roadmap

- Multi-currency support: currency per rate/bucket and FX normalization so
  mixed-currency decks cannot sum incompatible amounts.
- Timezone-aware parsing and per-switch clock configuration (naive UTC is a
  known limitation).
- Exact global dedup **correction** workflow: remove/quarantine cross-shard
  duplicate rows from rated output, not just report them.
- Configurable vendor field maps (schema files instead of hard-coded indices)
  so new switch exports need no code fork.
- Resumable/idempotent runs: skip shards whose output already exists after a
  crash.
- Further benchmark coverage on multi-core/cloud hardware, larger volumes, and
  automated chart/JSON refresh in CI.
- Hot-path performance: explore vectorized or compiled rating/routing while
  preserving exact integer-micros semantics.
- Multi-host/distributed execution and parallel handling of large `.gz` files.
- Richer reconciliation: within-tolerance vs. out-of-tolerance classification
  in the DuckDB path, invoice-format importers, and duplicate-`call_id`
  diagnostics.

## Contributing

Issues and pull requests are welcome. Development setup, tests, lint rules,
generator/parser coupling, benchmark regeneration and artifact rules are in
[CONTRIBUTING.md](CONTRIBUTING.md). Notable changes are tracked in
[CHANGELOG.md](CHANGELOG.md).

## Project Structure

```text
cdr_billing/
├── src/cdr_billing/
│   ├── models.py, config.py, errors.py, logging_conf.py, cli.py
│   ├── parsers/           # medio.py, sonus.py, base.py, registry.py
│   ├── generator/         # synthetic.py, reference_data.py, reference_tables.py
│   ├── rating/            # rate_table.py, engine.py
│   ├── routing/           # router.py
│   ├── dedup/             # dedup.py (exact set + Bloom)
│   ├── aggregation/       # aggregator.py
│   ├── reconciliation/    # reconciler.py
│   ├── io/                # readers.py (byte-range sharding), writers.py
│   └── pipeline/          # worker.py, pipeline.py, duckdb_ops.py
├── tests/
│   ├── unit/              # one file per module
│   └── integration/       # end-to-end pipeline + CLI tests
├── reference/             # sample rate_deck.csv, routing_table.csv, country_prefixes.csv
├── benchmarks/
│   ├── run_benchmark.py             # worker scaling, dedup, format, stage breakdown
│   ├── run_engine_comparison.py     # volume scaling + DuckDB post-processing
│   ├── render_volume_chart.py       # JSON -> assets/benchmarks-volume.svg
│   ├── RESULTS.md
│   └── results/*.json               # raw measured data backing benchmark docs
├── assets/
│   ├── cover.png, architecture.svg  # repository cover + pipeline diagram
│   ├── screenshots/cli-run.png      # rendered sample run output
│   └── benchmarks-volume.svg        # generated performance-vs-volume chart
├── docs/
│   ├── architecture.md              # diagrams + engine/reconciliation deep dive
│   ├── benchmarks.md                # methodology, results, caveats
│   ├── examples.md                  # captured sample session + reconciliation example
│   ├── financial-accuracy.md        # money representation, rounding, currency
│   └── generator.md                 # synthetic generator flags/API/determinism
├── examples/
│   ├── generate_reconciliation_example.py
│   └── reconciliation/              # generated report JSON + variance CSV
├── scripts/generate_reference_data.py
├── .github/workflows/ci.yml
├── Dockerfile, docker-compose.yml, .dockerignore
├── .env.example
├── pyproject.toml, requirements.txt, requirements-dev.txt
├── README.md, CHANGELOG.md, CONTRIBUTING.md, LICENSE
```

## Documentation

| Document | What it covers |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Pipeline diagrams, per-record flow, engine comparison, post-processing operations |
| [docs/benchmarks.md](docs/benchmarks.md) | How to reproduce benchmarks, both measured environments, volume/DuckDB comparison, caveats |
| [benchmarks/RESULTS.md](benchmarks/RESULTS.md) | Original 1-vCPU benchmark narrative + new 12-CPU Windows run |
| [docs/examples.md](docs/examples.md) | Captured CLI session, DuckDB commands, worked reconciliation example, generator examples |
| [docs/financial-accuracy.md](docs/financial-accuracy.md) | Integer micros, Decimal load-time parsing, rounding rules, cost/margin, currency limits |
| [docs/generator.md](docs/generator.md) | Synthetic generator patterns, malformed/duplicate injection, CLI/API, determinism, reference tables |
| [examples/reconciliation/](examples/reconciliation/) | Generated reconciliation report JSON and variance CSV |
| [CHANGELOG.md](CHANGELOG.md) / [CONTRIBUTING.md](CONTRIBUTING.md) | Change history and contribution workflow |

## License

[MIT](LICENSE).
