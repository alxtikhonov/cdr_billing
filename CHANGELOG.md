# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
intends to follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Effective-dated rate selection: `RateTable.match()` now picks the newest
  `effective_from` on or before the call's UTC start date; future versions are
  ignored, and lookup falls back to a shorter prefix or the wildcard carrier
  when the more specific entry is not active yet.
- Portfolio documentation refresh:
  - repository cover image (`assets/cover.png`) at the top of the README;
  - static pipeline architecture diagram (`assets/architecture.svg`) matching
    the actual shard → worker → reduce → optional DuckDB flow, alongside the
    existing Mermaid diagrams in `docs/architecture.md`;
  - README sections for Problem Statement, Solution, Sample Output,
    Architecture, Key Features, Technology Stack, Quick Start, Performance
    Benchmarks, Testing, Design Decisions & Trade-offs, Known Limitations,
    Roadmap and License.
- New documentation:
  - `docs/benchmarks.md` — reproduction commands, both measured environments,
    throughput-vs-volume and multiprocessing/DuckDB comparison;
  - `docs/examples.md` — real captured CLI session, DuckDB commands and the
    worked reconciliation walkthrough;
  - `docs/financial-accuracy.md` — integer-micros representation, Decimal
    load-time parsing, rounding rules, cost/margin semantics and currency
    limits;
  - `docs/generator.md` — synthetic CDR generator behavior, flags, determinism,
    malformed/duplicate injection and reference-table regeneration.
- Benchmarks:
  - `benchmarks/run_engine_comparison.py` — measures pipeline throughput across
    input volumes (100k/250k/500k/1M records, workers 1/4/8) and times DuckDB
    `aggregate_duckdb()` / `dedup_verify()` over the resulting rated Parquet;
  - `benchmarks/render_volume_chart.py` — renders
    `assets/benchmarks-volume.svg` from the measured JSON;
  - committed raw results `benchmarks/results/20261216T084348Z.json` and
    `benchmarks/results/engine-comparison-20261216T084900Z.json`, measured on
    a 12-logical-CPU Windows 11 host (Python 3.12.10, PyArrow 26.0.1,
    DuckDB 2.0.1).
- Worked reconciliation example:
  - `examples/generate_reconciliation_example.py` generates deterministic
    synthetic traffic, runs the pipeline, builds a perturbed counterparty
    view, reconciles with both the pure-Python `Reconciler` and DuckDB, and
    cross-checks shared totals;
  - `examples/reconciliation/reconciliation_report.json` and
    `examples/reconciliation/variance_details.csv` contain the real generated
    results (49,923 rated records; 49,410 matched; 528 variance rows).
- Project docs: `CHANGELOG.md` and `CONTRIBUTING.md`.

### Changed

- `cdr-billing run --engine` now falls back to the `ENGINE` environment
  variable (and then `python`) instead of always defaulting to `python`;
  the help text documents the precedence.
- `benchmarks/RESULTS.md` appends a second measured run (12 logical CPUs,
  Windows 11), adds the volume/DuckDB results and corrects the original stage
  breakdown heading to 150,000 Medio rows (the measured row count).
- README benchmark summary now distinguishes the original 1-vCPU sandbox run
  from the newer 12-thread run and separates measured results from linear
  extrapolations.

### Fixed

- Rate-deck and routing-table decimal amounts (`rate_per_min`,
  `connect_fee`, `cost_per_min`) are now parsed with `decimal.Decimal` and
  quantized half-up to integer micros instead of going through a binary
  `float`, removing potential off-by-one-micro conversion errors at load time
  (e.g. `0.009350` → 9350 micros is now exact by construction).
- `test_gzip_file_is_single_shard` now writes LF newlines and strips `\r\n`,
  so the suite passes on Windows as well as Linux/macOS.
- Added `test_load_csv_parses_decimal_amounts_exactly` and a CLI test covering
  `--engine duckdb` after the engine-flag change.

## [0.1.0]

Initial public version of the CDR billing pipeline:

- Medio (pipe-delimited) and Sonus (CSV) CDR parsers with malformed-line
  quarantine and reason codes.
- Byte-range file sharding and shared-nothing multiprocessing workers.
- Exact and Bloom-filter deduplication plus a no-op strategy.
- Prefix-trie longest-prefix-match rating with carrier-specific overrides,
  minimum duration, round-up increments and connect fees in integer micros.
- LCR candidate routing and per-call termination cost / margin calculation.
- Streaming aggregation into date × carrier × carrier × country buckets.
- Tolerance-based pure-Python reconciliation with variance CSV output.
- Optional DuckDB post-processing: exact cross-shard dedup verification, SQL
  aggregation and `FULL OUTER JOIN` reconciliation.
- Synthetic Medio/Sonus CDR generator and programmatically generated sample
  reference tables.
- CLI (`generate`, `run`, `aggregate`, `dedup-verify`, `reconcile`), Docker
  assets, GitHub Actions CI, unit/integration tests, lint configuration and
  initial throughput benchmarks.
