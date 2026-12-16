# Architecture

This document is the deep-dive companion to the README's "Architecture"
overview. It covers the full pipeline shape, the per-record decision
flow inside a worker, and how the two processing engines (`python` and
`duckdb`) relate to each other.

![CDR Billing pipeline architecture](../assets/architecture.svg)

The diagram above is the same pipeline as a static SVG (`assets/architecture.svg`);
the Mermaid version below is kept for readers who prefer text-based diagrams.

## Pipeline shape

```mermaid
flowchart LR
    subgraph Inputs
        M["Medio CDR files\n(pipe-delimited)"]
        S["Sonus CDR files\n(CSV)"]
    end

    SH["compute_byte_range_shards()\none call per input file,\nnewline-safe, N shards"]

    subgraph Pool["ProcessPoolExecutor (workers=N), shared-nothing"]
        W1["Worker 1\nparse → dedup → rate → route → aggregate → write"]
        W2["Worker 2\n(same steps)"]
        W3["Worker N\n(same steps)"]
    end

    RD[("rate_deck.csv")]
    RT[("routing_table.csv")]
    CT[("country_prefixes.csv")]

    REDUCE["Reduce\nmerge ShardStats + DedupStats + Aggregator\nas each shard completes"]

    subgraph Outputs
        RATED[["rated/*.parquet (or .csv)"]]
        AGG[["aggregate_report.csv"]]
        QUAR[["malformed_sample.csv\nduplicates_sample.csv\nunrated_sample.csv"]]
    end

    DDB["Optional DuckDB pass\ndedup_verify() / aggregate_duckdb()\n/ reconcile_duckdb()"]

    M --> SH
    S --> SH
    SH --> W1 & W2 & W3
    RD -.loaded once per worker.-> W1 & W2 & W3
    RT -.loaded once per worker.-> W1 & W2 & W3
    CT -.loaded once per worker.-> W1 & W2 & W3

    W1 & W2 & W3 --> RATED
    W1 & W2 & W3 --> QUAR
    W1 & W2 & W3 --> REDUCE
    REDUCE --> AGG
    RATED --> DDB
```

Key properties:

* **One shard job per (input file, byte range).** Every uncompressed input
  file is independently split into up to `config.workers` newline-safe byte
  ranges (`io.readers.compute_byte_range_shards`), so total shard count is
  at most `len(input_files) * workers`; a `.gz` input always produces one
  sequential shard. The `ProcessPoolExecutor` only ever runs `workers` jobs
  concurrently -- all cores stay busy regardless of how many files there are.
* **Shared-nothing workers.** Each worker independently loads its own copy
  of the rate deck, routing table and country table (`pipeline.worker`).
  There is no cross-process locking, no shared mutable state, and no IPC
  on the hot path -- the only cross-worker communication is the final
  `ShardResult` returned once per shard, not once per row.
* **Streaming reduce.** Results are merged into the global `Aggregator` /
  `ShardStats` / `DedupStats` as each shard completes
  (`concurrent.futures.as_completed`), not after all shards finish, so
  peak memory is bounded by in-flight shards rather than total output
  size.

## Per-record decision flow (inside one worker)

```mermaid
flowchart TD
    L["Raw line"] --> ENC{"Valid UTF-8?"}
    ENC -->|"no (U+FFFD present)"| MQ["Malformed: ENCODING_ERROR"]
    ENC -->|yes| P{"Parser.parse_line()"}
    P -->|"MalformedCDRError"| MQ2["Malformed: FIELD_COUNT_MISMATCH /\nBAD_TIMESTAMP / BAD_DURATION / BAD_NUMBER"]
    P -->|"NormalizedCDR"| D{"Deduplicator\n.check_and_add(call_id)"}
    D -->|"seen before (this shard)"| DUP["Duplicate: dropped, logged"]
    D -->|new| R{"RatingEngine.rate()\nprefix-trie longest-match"}
    R -->|"NoRouteFoundError"| UQ["Unrated: NO_RATE_FOUND"]
    R -->|"RatedCDR (charge computed)"| C{"RoutingTable\n.cost_for_peer()"}
    C -->|"peer found"| M1["cost + margin computed\nfrom actual termination peer"]
    C -->|"not found"| M2["cost_unknown++\nmargin = charge (cost treated as 0)"]
    M1 --> AGG["Aggregator.add()\nbucket: date × orig_carrier × term_carrier × country"]
    M2 --> AGG
    AGG --> WR["ShardWriter.write_row()\nbuffered, batched to Parquet/CSV"]
```

Every branch that removes a record from billing (malformed, duplicate,
unrated) is counted in `ShardStats` and a bounded sample is written to a
quarantine CSV -- nothing is silently dropped from the summary, even
though only a capped sample of *examples* is persisted per category
(`QUARANTINE_SAMPLE_LIMIT`).

## Two engines, one shared hot path

The `python` and `duckdb` "engines" are not two separate implementations
of rating -- parsing, dedup, rating and routing always run the same
Python code in `pipeline.worker.process_shard`, once per record. The
choice only affects what happens *after* rated Parquet shards exist:

| Stage | `python` engine | `duckdb` engine |
|---|---|---|
| Parse / dedup (in-shard) / rate / route | `pipeline.worker` (always) | same |
| Per-worker partial aggregation | `Aggregator` (in-process dict) | same, plus... |
| Cross-shard exact dedup check | not run automatically | `duckdb_ops.dedup_verify()` (run after the pipeline when `--engine duckdb` / `ENGINE=duckdb`) |
| Final aggregation | `Aggregator.merge()` + `write_csv()` | Python result is still written; `duckdb_ops.aggregate_duckdb()` can additionally aggregate the same Parquet via SQL (grouping by date, origination carrier, termination carrier -- no country column) |
| Reconciliation | `reconciliation.Reconciler` (pure Python, hash join, tolerance classification + variance CSV) | `duckdb_ops.reconcile_duckdb()` (SQL `FULL OUTER JOIN`, counts and totals only) |

See `benchmarks/RESULTS.md` for measured throughput of each stage --
DuckDB's SQL operations run 100-400x faster than the per-record Python
loop *because they operate on already-structured columnar data*; they
are not a substitute for the parsing/rating stage, which is inherently
row-at-a-time.

The `ENGINE` configuration value and the `--engine` CLI flag select the
same behavior: `python` (default) runs only the pipeline, while `duckdb`
runs the pipeline and then `dedup_verify()` over the rated Parquet. The
`aggregate`, `dedup-verify` and `reconcile` CLI subcommands invoke the
DuckDB helpers directly (they also require Parquet input).

## Post-processing operations (optional DuckDB)

| Function | Input | Output | Notes |
|---|---|---|---|
| `pipeline.duckdb_ops.dedup_verify(parquet_glob)` | Rated Parquet shards | `unique_call_ids`, `cross_shard_duplicate_rows`, `duplicate_charge_total` | `ROW_NUMBER() OVER (PARTITION BY call_id ORDER BY source_file, source_line)`; reports the extra rows and their charge, does **not** delete them from the rated files |
| `pipeline.duckdb_ops.aggregate_duckdb(parquet_glob, output_csv=None)` | Rated Parquet shards | Rows keyed by `bucket_date`, `orig_carrier`, `term_carrier` | Counts, answered calls, ASR %, billed minutes, charge/cost/margin totals. Unlike the Python `Aggregator`, it does not group by country and does not emit `aloc_sec` |
| `pipeline.duckdb_ops.reconcile_duckdb(ours_glob, theirs_glob)` | Two Parquet sets with `call_id`, `billed_seconds`, `charge_micros` | `matched`, `missing_in_theirs`, `missing_in_ours`, charge totals, `charge_delta` | `FULL OUTER JOIN USING (call_id)`; no per-call variance classification |
| `reconciliation.Reconciler` (pure Python) | Iterables of `ReconciliationRecord` | `ReconciliationResult` summary + variance details/CSV | Tolerance-based classification (`duration_tolerance_sec`, `charge_tolerance_micros`); no DuckDB dependency |

Both dedup paths only *detect* duplicates: the pipeline's in-shard
deduplicator drops them from rated output, while `dedup_verify()` quantifies
cross-shard duplicates after the fact so a billing correction can be applied
deliberately.

## Data model

```mermaid
flowchart LR
    NC["NormalizedCDR\ncall_id, vendor, carriers,\nnumbers, timestamps,\nduration, disposition"] --> RC["RatedCDR\n+ matched_prefix, rate,\nbilled_seconds, charge_micros,\nterm_peer, cost_micros, margin_micros"]
```

Both are `@dataclass` with a hand-written `__slots__` tuple (see
`models.py` module docstring) -- a deliberate memory optimization for
the 100M+-row scale this project targets, not premature optimization for
its own sake: a `__slots__` instance is measurably smaller and faster to
attribute-access than an equivalent `__dict__`-backed instance, and at
tens/hundreds of millions of live objects during a run that difference is
real GBs of RAM, not noise.
