# Benchmarks: how to reproduce and how to read them

All numbers in this repository's benchmark documents come from running the
scripts in `benchmarks/` on a real machine. No number is simulated. This page
collects the measurements, the exact commands, and the caveats that matter when
comparing them.

Two environments have been measured:

| Run | Date | Machine | Raw data |
|---|---|---|---|
| A (original) | 2026-08-21 | Linux sandbox, **1 CPU**, Python 3.12.3 | `benchmarks/results/20260821T122419Z.json`, narrative in [`benchmarks/RESULTS.md`](../benchmarks/RESULTS.md) |
| B (pipeline) | 2026-12-16 | Windows 11, AMD Ryzen AI 7 445 (6 cores / **12 logical CPUs**), Python 3.12.10 | `benchmarks/results/20261216T084348Z.json` |
| C (volume + DuckDB) | 2026-12-16 | Same Windows host, Python 3.12.10, PyArrow 26.0.1, DuckDB 2.0.1 | `benchmarks/results/engine-comparison-20261216T084900Z.json` |

Values come from the committed JSON files (rounded in tables as in the JSON).
Run C was measured with the optional DuckDB dependency installed
(`pip install -e ".[duckdb,dev]"`).

## Reproducing

```bash
pip install -e ".[duckdb,dev]"

# Run B: worker scaling, dedup strategy, output format, stage breakdown.
# On Windows pass a writable --work-dir (default is /tmp/...).
python benchmarks/run_benchmark.py --record-count 500000 \
  --workers 1 2 4 8 12 --work-dir /tmp/cdr_billing_benchmark

# Run C: volume scaling + DuckDB post-processing timing over rated Parquet
python benchmarks/run_engine_comparison.py \
  --record-counts 100000 250000 500000 1000000 --workers 1 4 8 --repeats 3

# Regenerate the chart from the new engine-comparison JSON
python benchmarks/render_volume_chart.py \
  --input-json benchmarks/results/engine-comparison-<timestamp>.json \
  --output assets/benchmarks-volume.svg
```

Both scripts write a timestamped JSON file to `benchmarks/results/`. Add
`--update-results-md` to `run_benchmark.py` only if you want to replace the
curated `benchmarks/RESULTS.md` with the generated summary tables; it discards
the surrounding interpretation text, so most contributors should not use it.

## Run A (original, 1 vCPU sandbox)

From `benchmarks/RESULTS.md`; raw JSON is `20260821T122419Z.json` for the
pipeline tables. Dataset: 500,000 synthetic records (250k Medio + 250k Sonus),
~0.1% malformed, ~0.05% duplicate.

| Workers | Elapsed (s) | Rows/sec |
|---|---|---|
| 1 | 26.121 | 19,142 |
| 2 | 28.035 | 17,835 |
| 4 | 29.898 | 16,724 |

| Dedup (300k, 1 worker) | Elapsed (s) | Rows/sec |
|---|---|---|
| none | 12.380 | 24,233 |
| exact | 12.107 | 24,780 |
| bloom | 15.599 | 19,232 |

| Output (300k, 1 worker) | Elapsed (s) | Rows/sec |
|---|---|---|
| parquet | 15.546 | 19,298 |
| csv | 16.025 | 18,721 |

Stage breakdown (150,000 Medio rows, 1 worker): parse only 2.410 s
(62,233 rows/sec); + dedup/rate/route/aggregate without write 6.122 s
(24,502 rows/sec); + Parquet write 7.595 s (19,751 rows/sec).

DuckDB post-processing measured **separately** over 998,553 already-rated
rows: `aggregate_duckdb()` 0.127 s (7,854,607 rows/sec); `dedup_verify()`
0.351 s (2,847,033 rows/sec). These two figures come from the original
`benchmarks/RESULTS.md` prose; the raw timing JSON for that separate run was
not committed. Run C below re-measures DuckDB post-processing and commits the
raw JSON.

Single-core commentary from the original run: adding workers *hurts* on one
core because every worker reloads the reference tables and the OS time-slices
them; Bloom dedup is slower than an exact set at 300k keys because its payoff
is memory, not CPU; and worker scaling is expected to invert on multi-core
hardware — Run B confirms that expectation.

## Run B (12 logical CPUs, Windows 11)

Same dataset size (500,000 records) and scripts as Run A; hardware is a
6-core/12-thread AMD Ryzen AI 7 445 laptop-class CPU on Windows 11 with
Python 3.12.10. Note that Run A and Run B use different operating systems,
Python builds and filesystems, so compare **trends**, not exact row rates.

### Worker scaling (500,000 records)

| Workers | Rows read | Elapsed (s) | Rows/sec |
|---|---|---|---|
| 1 | 500,000 | 40.585 | 12,319.9 |
| 2 | 500,000 | 28.071 | 17,812.3 |
| 4 | 500,000 | 17.814 | 28,067.7 |
| 8 | 500,000 | 11.325 | 44,148.5 |
| 12 | 500,000 | 11.388 | 43,904.5 |

Throughput rises with real cores (8 workers ≈ 3.6× the single-worker rate) and
plateaus at 12 workers on this 6-core/12-thread machine. The plateau is
consistent with memory-bandwidth / SMT contention and per-worker reference
reload; it is not evidence against the shared-nothing design.

### Dedup strategy cost (300,000 records, 1 worker)

| Strategy | Elapsed (s) | Rows/sec |
|---|---|---|
| none | 18.998 | 15,791.1 |
| exact | 18.939 | 15,840.7 |
| bloom | 19.078 | 15,724.7 |

At this scale the three strategies are within noise of each other on this
host; Bloom's benefit remains memory, not speed (see `dedup/dedup.py`).

### Output format cost (300,000 records, 1 worker)

| Format | Elapsed (s) | Rows/sec |
|---|---|---|
| parquet | 27.834 | 10,778.0 |
| csv | 22.491 | 13,338.5 |

On this Windows run CSV was faster for the 300k-row single-worker case, unlike
Run A. This is a single run per format and includes OS/filesystem caching
effects; Parquet remains the default for schema, compression and downstream
DuckDB query speed, not because it is universally faster to write in every
environment. Treat the format table as directional evidence, not a law.

### Stage breakdown (150,000 Medio rows, 1 worker)

| Stage | Elapsed (s) | Rows/sec |
|---|---|---|
| parse only | 4.151 | 36,138.3 |
| + dedup/rate/route/aggregate (no write) | 10.843 | 13,833.3 |
| + Parquet write (full pipeline) | 17.409 | 8,616.2 |

Parsing is ~3× faster than the full pipeline; the rating/routing/dedup and
object-construction stages dominate again, not SQL-style aggregation.

The script's linear extrapolation from the best Run B rate (44,148 rows/s)
gives ~3.8 minutes for 10M records and ~37.8 minutes for 100M records on
identical hardware. These are extrapolations from a 500k-row run, not
measurements at those volumes. (The original 1-vCPU extrapolation remains
~87 minutes for 100M rows at 19,142 rows/sec, and ~7 minutes on a hypothetical
16-core box at 80% parallel efficiency — explicitly labeled "projected, not
measured" in `benchmarks/RESULTS.md`.)

## Run C: throughput vs data volume (pipeline and DuckDB)

Generated with `benchmarks/run_engine_comparison.py`; bloom dedup; points are
single timed pipeline runs and median of 3 DuckDB runs after one warm-up.
Chart: [`assets/benchmarks-volume.svg`](../assets/benchmarks-volume.svg).
Dataset sizes are total records (half Medio, half Sonus, ~0.1% malformed,
~0.05% duplicate).

### Full pipeline (end-to-end Python + multiprocessing)

| Records | 1 worker (s) | 1 worker rows/s | 4 workers (s) | 4 workers rows/s | 8 workers (s) | 8 workers rows/s |
|---|---|---|---|---|---|---|
| 100,000 | 8.992 | 11,121.2 | 3.580 | 27,930.3 | 2.839 | 35,224.6 |
| 250,000 | 23.016 | 10,862.1 | 8.787 | 28,452.7 | 5.479 | 45,629.0 |
| 500,000 | 35.116 | 14,238.4 | 13.246 | 37,748.0 | 9.490 | 52,685.7 |
| 1,000,000 | 72.363 | 13,819.3 | 25.647 | 38,990.9 | 15.635 | 63,957.5 |

Rows/sec counts input lines read (malformed/duplicate included), matching
`run_benchmark.py`. Rated rows are slightly lower (e.g., 998,559 at 1M) and
can differ by a few rows between worker counts because in-shard dedup and
Bloom false positives depend on shard boundaries.

### DuckDB post-processing over the same rated Parquet (measured on the 8-worker output, 16 shards)

| Rated rows | `aggregate_duckdb()` median (s) | Aggregate rows/s | `dedup_verify()` median (s) | Dedup rows/s | Cross-shard duplicate rows found | Duplicate charge |
|---|---|---|---|---|---|---|
| 99,860 | 0.076454 | 1,306,138.0 | 0.102535 | 973,907.5 | 0 | $0.000000 |
| 249,612 | 0.070389 | 3,546,199.2 | 0.098267 | 2,540,140.6 | 1 | $0.018000 |
| 499,284 | 0.061838 | 8,074,012.3 | 0.121189 | 4,119,885.7 | 4 | $0.058000 |
| 998,559 | 0.089929 | 11,103,884.4 | 0.261166 | 3,823,472.1 | 0 | $0.000000 |

`aggregate_duckdb()` returned 1,140 grouped rows in every run (three grouping
columns, not country). DuckDB timings at these sizes are tens to hundreds of
milliseconds, so small changes in OS page cache and process scheduling matter;
the non-monotonic aggregate timings reflect that noise. The 250k and 500k runs
show the documented shard-local dedup trade-off in action: with 8 workers,
`dedup_verify()` found 1 and 4 cross-shard duplicate rows (worth $0.018 and
$0.058) that in-shard dedup could not see. Note that `dedup_verify()` reports
the duplicates and their charge; it does not remove them from rated Parquet.

### Multiprocessing vs DuckDB: what the comparison means

* **Not an apples-to-apples replacement.** The pipeline converts each text
  line into a rated CDR object (parse → dedup → rate → route → aggregate →
  write). DuckDB functions only read already-rated Parquet: a `GROUP BY` for
  aggregation or a `ROW_NUMBER()` window for exact cross-shard dedup
  verification. There is no DuckDB parser/rating engine in this repository.
* **Where the time goes.** At 1M records, the 8-worker pipeline runs at
  ~64k input rows/sec (15.6 s), while DuckDB aggregation sustains ~11.1M
  rows/sec (0.09 s) and dedup verification ~3.8M rows/sec (0.26 s). The SQL
  post-processing is ~60–174× faster *per row* than the end-to-end 8-worker
  pipeline, and far more relative to the 1-worker pipeline — but it is
  performing a much smaller subset of the work. This confirms the original
  finding that the bottleneck is the Python per-record parse/rate/route loop,
  not aggregation or dedup bookkeeping over structured columns.
* **Operational use.** Because DuckDB post-processing is sub-second at these
  volumes, running `--engine duckdb` adds little relative to a multi-second
  pipeline run and gives an exact cross-shard duplicate report. Use
  `aggregate` when you need a different SQL grouping without re-parsing, and
  `reconcile` for a full-outer-join comparison against a counterparty Parquet
  dataset.
* **Original vs new DuckDB numbers.** Run A's separate DuckDB measurement
  (7.85M rows/sec aggregate, 2.85M rows/sec dedup verify over 998,553 rows)
  and Run C's (11.1M and 3.8M rows/sec over 998,559 rows) are the same order
  of magnitude on different hardware; both point the same way.

## Caveats when quoting these numbers

* These are single-machine batch benchmarks with synthetic traffic; they do
  not include real carrier CDR quirks, network filesystems, or contention from
  other services.
* Pipeline tables are single timed runs (no warm-up/repeat loop) and were
  taken while the host was otherwise idle. DuckDB tables are medians of 3
  runs after a warm-up.
* Bloom false positives and shard-local dedup mean two runs with different
  worker counts do not necessarily rate exactly the same number of rows.
* `--record-count` extrapolations are linear projections, not measurements at
  10M/100M rows; the original 16-core projection is explicitly hypothetical.
* Different hosts, Python builds, filesystems and CPU oversubscription change
  absolute throughput; use the scripts above on your target hardware before
  sizing a deployment.
