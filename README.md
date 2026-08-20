<!-- Update OWNER/REPO below after pushing this to GitHub for the CI badge to resolve. -->
# CDR Billing — Medio & Sonus rating/billing pipeline

[![CI](https://github.com/OWNER/REPO/actions/workflows/ci.yml/badge.svg)](https://github.com/OWNER/REPO/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.9%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

A reference-quality, from-scratch CDR (Call Detail Record) rating and
billing pipeline for wholesale VoIP traffic terminated through **Medio**
and **Sonus** softswitches/SBCs. Parses both vendors' CDR export formats,
deduplicates, rates against a longest-prefix-match rate deck, applies
least-cost routing/peering logic for margin analysis, aggregates into
billing summaries, and reconciles against a counterparty's records —
built to run on plain multiprocessing + Parquet, with an optional DuckDB
engine for fast SQL-side aggregation and exact cross-shard dedup
verification.

Targets Python **3.9+** on purpose (see [Trade-offs](#trade-offs)).

> **On the exact Medio/Sonus field layouts**: this project implements
> *plausible, clearly-documented* CDR field layouts for both vendors
> (pipe-delimited for Medio, CSV for Sonus) modeled on common wholesale
> VoIP CDR conventions — not a licensed or vendor-published spec. Real
> deployments will need to adjust `parsers/medio.py` / `parsers/sonus.py`
> field indices to match their exact switch export configuration. See
> [Known limitations](#known-limitations).

## Table of contents

- [Features](#features)
- [Architecture](#architecture)
- [Quick start](#quick-start)
- [Docker](#docker)
- [Configuration](#configuration)
- [CLI reference](#cli-reference)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [Trade-offs](#trade-offs)
- [Known limitations](#known-limitations)
- [Project structure](#project-structure)
- [License](#license)

## Features

| Requirement | Where | Notes |
|---|---|---|
| Synthetic CDR generator | `generator/synthetic.py` | Weighted carrier/prefix traffic, ~80% ASR, log-normal durations, independently configurable malformed/duplicate injection rates, reproducible via seed |
| Carrier / peer | `generator/reference_data.py`, `routing/router.py` | 20 synthetic carrier codes shared between origination and termination |
| Source / destination | `parsers/*`, `models.py` | E.164-style digit normalization, validated on parse |
| Duration | `rating/engine.py` | Min-duration floor + increment rounding (e.g. 6/6, 60/60) |
| Termination rates | `rating/rate_table.py` | CSV-loaded, prefix-trie longest-prefix-match, carrier-specific overrides |
| Routing | `routing/router.py` | Priority-tiered, cost-ranked LCR candidate selection with prefix-depth fallback |
| Peering | `routing/router.py`, `pipeline/worker.py` | Per-call termination-peer cost lookup feeds margin calculation |
| Rating | `rating/engine.py` | Integer-micros money math, connect fees, unanswered calls rated at zero charge |
| Aggregation | `aggregation/aggregator.py`, `pipeline/duckdb_ops.py` | Streaming, mergeable buckets by date/carrier/country; optional DuckDB `GROUP BY` |
| Reconciliation | `reconciliation/reconciler.py`, `pipeline/duckdb_ops.py` | Tolerance-based matching against a counterparty dataset; pure-Python or DuckDB `FULL OUTER JOIN` |
| Duplicate detection | `dedup/dedup.py` | Exact hash-set and from-scratch Bloom filter, pluggable; DuckDB exact cross-shard verification |
| Malformed CDR handling | `parsers/*`, `pipeline/worker.py` | Field-count, timestamp, duration, number, and invalid-UTF-8 detection; every record quarantined with a reason, nothing silently dropped |
| Throughput benchmark | `benchmarks/run_benchmark.py`, `benchmarks/RESULTS.md` | Real measured numbers, not simulated — see [Benchmarks](#benchmarks) |

## Architecture

```mermaid
flowchart LR
    subgraph Inputs
        M["Medio CDR files"]
        S["Sonus CDR files"]
    end
    SH["Byte-range shard\neach file, newline-safe"]
    subgraph Pool["Worker pool (shared-nothing)"]
        W["parse → dedup → rate\n→ route → aggregate → write"]
    end
    REDUCE["Reduce: merge stats,\ndedup counts, aggregates"]
    RATED[["rated/*.parquet"]]
    AGG[["aggregate_report.csv"]]
    QUAR[["malformed / duplicate /\nunrated sample CSVs"]]
    DDB["Optional DuckDB pass:\ndedup_verify / aggregate / reconcile"]

    M --> SH --> W
    S --> SH
    W --> RATED
    W --> QUAR
    W --> REDUCE --> AGG
    RATED --> DDB
```

Full deep-dive (per-record decision flow, engine comparison table, data
model) is in **[docs/architecture.md](docs/architecture.md)**.

At a glance:

1. Every input file is split into `WORKERS` newline-safe byte ranges.
2. Each shard runs, independently and in its own process, through parse
   → malformed-quarantine → dedup → rate → route/margin → aggregate →
   write, with zero shared mutable state between workers.
3. Results are reduced incrementally as shards complete into one
   `aggregate_report.csv`, one set of rated Parquet/CSV shards, and
   bounded samples of every quarantined-record category.
4. An optional DuckDB pass runs exact cross-shard dedup verification and
   can re-aggregate/reconcile arbitrarily large rated Parquet output at
   SQL speed, without re-parsing anything.

## Quick start

```bash
git clone <this-repo> && cd voip-cdr-billing
python3 -m venv .venv && source .venv/bin/activate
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

# 3. Look at what came out
column -s, -t < output/aggregate_report.csv | head
ls output/rated/
head output/malformed_sample.csv
```

`cdr-billing run --engine duckdb` prints a normal run summary followed by
an exact cross-shard duplicate check; drop `--engine duckdb` (or don't
install the `duckdb` extra) to run the pure-Python path only.

## Docker

```bash
cp .env.example .env   # optional, defaults work as-is
docker compose run --rm generate   # writes synthetic data into ./data
docker compose run --rm run        # runs the pipeline, writes into ./output
docker compose run --rm cdr-billing aggregate --input-glob /app/output/rated/*.parquet
```

This is a batch pipeline, not a long-running service, so these are
`docker compose run` targets rather than something you `up`. See
`docker-compose.yml` / `Dockerfile` (built on `python:3.9-slim`
deliberately — see [Trade-offs](#trade-offs)).

> Docker itself was not available in the sandbox this project was built
> in, so the image build could not be executed end-to-end here. What
> *was* verified is the exact dependency/entry-point path the image
> relies on (`pip install -e ".[duckdb]"` into a clean virtualenv,
> then the `cdr-billing` console script) — see commit history. The CI
> workflow (`.github/workflows/ci.yml`) builds and smoke-tests the image
> on every push, so this gets real, continuous verification once pushed.

## Configuration

Every setting has a working default (see `src/cdr_billing/config.py`);
`.env` is only needed to override. Copy `.env.example` to `.env` and
adjust, or pass CLI flags (which take precedence). Key variables:

| Variable | Default | Meaning |
|---|---|---|
| `WORKERS` | `os.cpu_count()` | Worker process count |
| `OUTPUT_FORMAT` | `parquet` | `parquet` or `csv` |
| `ENGINE` | `python` | `python` or `duckdb` (adds cross-shard dedup verification) |
| `DEDUP_STRATEGY` | `bloom` | `bloom`, `exact`, or `none` |
| `BLOOM_EXPECTED_ITEMS` / `BLOOM_FALSE_POSITIVE_RATE` | `10000000` / `0.0001` | Bloom filter sizing |
| `RATE_DECK_PATH` / `ROUTING_TABLE_PATH` / `COUNTRY_PREFIX_PATH` | `./reference/*.csv` | Reference data |
| `QUARANTINE_SAMPLE_LIMIT` | `1000` | Max sample rows kept per quarantine category (full counts always reported) |

Full list with comments in [`.env.example`](.env.example).

## CLI reference

```
cdr-billing generate      # synthetic Medio/Sonus CDR files
cdr-billing run           # full parse → dedup → rate → route → aggregate pipeline
cdr-billing aggregate     # (re-)aggregate existing rated Parquet via DuckDB
cdr-billing dedup-verify  # exact cross-shard duplicate check via DuckDB
cdr-billing reconcile     # reconcile rated output against a counterparty dataset
```

Run `cdr-billing <subcommand> --help` for full flag lists.

## Testing

```bash
pip install -e ".[duckdb,dev]"
pytest                                  # 136 tests, unit + integration
pytest --cov=cdr_billing --cov-report=term-missing   # 94% coverage, last measured
ruff check src tests                    # lint (E/F/I rules; see pyproject.toml)
```

Test layout:

- `tests/unit/` — one file per module: parsers, rate table, rating
  engine, router, dedup (including a statistical Bloom false-positive
  bound test), aggregator, reconciler, byte-range sharding, writers,
  generator, DuckDB ops, reference-table generation, config, models.
- `tests/integration/` — full pipeline end-to-end (stat consistency,
  malformed/duplicate rate tolerance, single- vs. multi-worker dedup
  trade-off, aggregate/shard charge totals matching exactly, CSV vs.
  Parquet, missing-input error handling) and CLI entry points.

CI (`.github/workflows/ci.yml`) runs lint, the full test matrix across
Python 3.9–3.12, and a Docker image build + smoke test on every push.

## Benchmarks

Full results, methodology, and honest caveats: **[benchmarks/RESULTS.md](benchmarks/RESULTS.md)**.
Summary of what was actually measured (single-core sandbox — see the doc
for why that matters and what it does/doesn't tell you):

| What | Result |
|---|---|
| Full pipeline, 1 worker | 19,142 rows/sec |
| Parse-only stage | 62,233 rows/sec |
| DuckDB `GROUP BY` over rated Parquet | 7,854,607 rows/sec |
| DuckDB cross-shard dedup verification | 2,847,033 rows/sec |
| 100M records, measured single-core extrapolation | ~87 minutes |
| 100M records, *projected* on a 16-core box (not measured) | ~7 minutes |

Reproduce on your own hardware:

```bash
python benchmarks/run_benchmark.py --record-count 2000000 --workers 1 2 4 8 16 --update-results-md
```

## Trade-offs

Deliberate design decisions, and what they cost:

- **Python 3.9 as the floor, not 3.12.** No PEP 604 `X | None` unions, no
  walrus-heavy style, no `dataclass(slots=True)` (that's 3.10+) — instead,
  `NormalizedCDR`/`RatedCDR` combine `@dataclass` with a hand-written
  `__slots__` tuple, which works identically back to 3.9. Cost: slightly
  more verbose type hints (`Optional[X]` instead of `X | None`); benefit:
  the package installs and runs unmodified on any 3.9+ interpreter,
  which matters for organizations that haven't upgraded their billing
  infrastructure's Python version in a while — not a hypothetical
  constraint in telecom. This isn't an assumption: the full test suite
  (136 tests) and a complete CLI smoke test (`generate` → `run --engine
  duckdb` → `aggregate`, multiprocessing included) were run against a
  real CPython 3.9.25 interpreter (via `uv python install 3.9`, since
  this project was built on a newer base OS with no 3.9 package
  available) — not just checked for 3.10+ syntax by eye.
- **Integer micros instead of float or Decimal for money.** Exact,
  fast, and every currency amount is just an `int`. Cost: every
  external boundary (CSV rate deck, JSON summaries, reports) has an
  explicit `/1_000_000` conversion step instead of native decimal
  formatting; worth it because floats silently drift across hundreds
  of millions of additions and `Decimal` is measurably slower in a
  per-row hot path.
- **Prefix trie for rating/routing, not a compiled sorted-range table.**
  A `dict`-of-`dict` trie gives correct longest-prefix-match in ~15
  lookups (one per digit) and is trivial to build incrementally from a
  CSV. Carrier-grade LCR engines often instead compile the rate deck
  into a sorted numeric-range table for `bisect`/`searchsorted`-based
  lookup, which is faster still but requires resolving overlapping
  prefixes into a flattened, non-overlapping interval set at compile
  time — real complexity for a benefit that, per the stage-breakdown
  benchmark, wasn't this pipeline's bottleneck (parsing and per-row
  object construction dominate, not trie lookup).
- **`csv` module for Sonus parsing, not `str.split(",")`.** Correctly
  handles quoted fields containing commas (e.g. free-text peer names) at
  a measurable throughput cost vs. a hand-rolled splitter that would
  break on that input. Chose correctness; a hand-rolled splitter with an
  explicit "no embedded delimiters" assumption is the natural
  optimization if your actual Sonus export never quotes fields.
- **Shared-nothing multiprocessing workers**, each loading its own copy
  of the (small) rate deck / routing table / country table, instead of
  a shared read-only structure via `multiprocessing.shared_memory` or a
  manager process. Zero cross-process locking or serialization on the
  hot path, at the cost of a small constant reload per worker (see
  `benchmarks/RESULTS.md` worker-scaling table for what that overhead
  looks like when it isn't offset by extra cores) and duplicated memory
  proportional to worker count — a non-issue at the thousands-of-rows
  reference-table sizes this project uses, and worth revisiting only if
  the rate deck itself grows into the millions of rows.
- **In-shard (local) duplicate detection by default, not global.** Every
  worker only ever sees its own byte range, so its deduplicator only
  catches duplicates landing in the *same* shard — which in practice is
  the overwhelming majority of real switch retransmits, since they tend
  to arrive close together in the same export. Catching 100% of
  duplicates, including ones that happen to straddle a shard boundary,
  requires either a single-worker run (shard count = 1, dedup is then
  exhaustive by construction) or the `duckdb` engine's
  `dedup_verify()` pass, which does an exact, global check with a single
  SQL window function over the already-rated Parquet output. The
  integration test suite verifies this trade-off directly: single-worker
  duplicate counts are always ≥ multi-worker counts on the same input.
- **Bloom filter dedup trades CPU for memory, not the other way around.**
  The benchmark results make this explicit rather than asserting it:
  at 300k keys, Bloom is *slower* than an exact `set` (more hash
  computations per check), and only wins on memory once cardinality is
  large enough that a set's per-entry overhead matters. `DEDUP_STRATEGY`
  is a config knob specifically so this can be tuned per deployment
  rather than guessed at.
- **Parquet by default, CSV as a fallback**, behind a common `ShardWriter`
  interface. Parquet keeps a real schema and compresses well; the CSV
  path exists for environments that can't install `pyarrow`, or for
  quick manual inspection without extra tooling.
- **Naive (timezone-unaware) UTC `datetime` throughout**, rather than
  timezone-aware objects. Every parsed timestamp is assumed UTC; there is
  no per-switch timezone configuration. This was a deliberate scope cut
  documented in [Known limitations](#known-limitations) below, not an
  oversight — ruff's `DTZ` (flake8-datetimez) rule family is explicitly
  disabled in `pyproject.toml` for exactly this reason, rather than
  fighting a linter about a decision that was made on purpose.
- **DuckDB is additive, not a replacement engine.** Parsing, dedup (local),
  rating, and routing always run through the same Python code regardless
  of `ENGINE`; DuckDB only accelerates the stages that are naturally
  SQL-shaped (aggregation, exact cross-shard dedup, reconciliation) once
  data already exists as Parquet. This keeps the core pipeline
  dependency-light (DuckDB is an optional extra) while still getting a
  100-400x speedup (measured, see benchmarks) on the stages where a
  vectorized SQL engine genuinely outperforms row-at-a-time Python.

## Known limitations

- **CDR field layouts are illustrative, not vendor-published specs.**
  See the note at the top of this README. `parsers/medio.py` and
  `parsers/sonus.py` document the assumed layout in their module
  docstrings; adjust field indices to match a real export.
- **Naive UTC only.** No timezone handling, no DST awareness, no
  per-switch clock configuration. A real multi-region deployment needs
  timezone-aware timestamps.
- **Local (in-shard) dedup by default is not globally exact.** See
  [Trade-offs](#trade-offs) above; run with `workers=1` or use the
  `duckdb` engine's `dedup-verify` for an exact global count/correction.
- **`.gz` inputs cannot be sharded.** Gzip doesn't support seeking to an
  arbitrary compressed byte offset and reliably landing on a line
  boundary in the decompressed stream, so a `.gz` file is always
  processed as a single shard by one worker (`io.readers.compute_byte_range_shards`).
  Workaround: store/generate large inputs uncompressed, or pre-split a
  large `.gz` into several smaller ones.
- **`source_line` is shard-relative, not the file's literal line number.**
  It's encoded as `shard_index * 1_000_000_000 + local_line_number` —
  globally unique and sortable, but not what `sed -n '47289p'` would
  show you. Fine for locating/debugging a specific record programmatically;
  not a substitute for exact file-line auditing.
- **Country lookup table is illustrative (23 entries), not an exhaustive
  E.164 country-code table.** `aggregation.CountryLookup` is a simple,
  swappable longest-prefix lookup — point it at a maintained E.164 table
  for production use.
- **Single-machine only.** No distributed processing across multiple
  hosts (no Spark/Ray/Dask backend); `WORKERS` is bounded by cores on one
  machine. The shared-nothing worker design would generalize to a
  distributed model, but that's not implemented here.
- **No crash recovery / resumable runs.** If the process is killed
  mid-run, already-written shard output remains on disk but there's no
  checkpoint/resume mechanism — a re-run starts from scratch. Idempotent,
  resumable ingestion (e.g. skip shards whose output already exists) is a
  natural extension, not implemented.
- **No schema versioning for Parquet output.** `RATED_CDR_SCHEMA` in
  `io/writers.py` is the single source of truth; changing it changes the
  output schema with no migration path for previously-written files.
- **Reference tables are fully loaded into every worker's memory.** Fine
  at the thousands-of-rows scale used here; a rate deck with tens of
  millions of prefixes would need a different loading strategy
  (memory-mapped, or loaded once and shared via `multiprocessing.shared_memory`).
- **Benchmark numbers were measured on a 1-vCPU sandbox.** The 100M-record
  figures are explicitly split into "measured extrapolation" and
  "projected, not measured" in `benchmarks/RESULTS.md` — read that
  distinction before quoting either number.
- **Docker image build was not executed** in the environment this was
  built in (no Docker daemon available); the underlying dependency
  install path was verified instead, and CI builds+smoke-tests the image
  on every push. See the [Docker](#docker) section.
- **No authentication, multi-tenancy, or persistent database.** This is a
  batch CLI pipeline over flat files, not a service — there's no API
  server, no user/tenant model, and no long-lived database beyond the
  Parquet/CSV files it writes.

## Project structure

```
voip-cdr-billing/
├── src/cdr_billing/
│   ├── models.py, config.py, errors.py, logging_conf.py, cli.py
│   ├── parsers/          # medio.py, sonus.py, base.py, registry.py
│   ├── generator/         # synthetic.py, reference_data.py, reference_tables.py
│   ├── rating/            # rate_table.py, engine.py
│   ├── routing/           # router.py
│   ├── dedup/              # dedup.py (exact + Bloom)
│   ├── aggregation/        # aggregator.py
│   ├── reconciliation/     # reconciler.py
│   ├── io/                 # readers.py (byte-range sharding), writers.py
│   └── pipeline/           # worker.py, pipeline.py, duckdb_ops.py
├── tests/
│   ├── unit/                # one file per module
│   └── integration/         # end-to-end pipeline + CLI tests
├── reference/               # sample rate_deck.csv, routing_table.csv, country_prefixes.csv
├── benchmarks/
│   ├── run_benchmark.py
│   ├── RESULTS.md
│   └── results/*.json       # raw measured data backing RESULTS.md
├── docs/architecture.md      # deep-dive diagrams
├── scripts/generate_reference_data.py
├── .github/workflows/ci.yml
├── Dockerfile, docker-compose.yml, .dockerignore
├── .env.example
├── pyproject.toml, requirements.txt, requirements-dev.txt
└── LICENSE
```

## License

[MIT](LICENSE).
