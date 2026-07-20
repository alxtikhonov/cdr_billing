# Architecture

This document is the deep-dive companion to the README's "Architecture"
overview. It covers the full pipeline shape, the per-record decision
flow inside a worker, and how the two processing engines (`python` and
`duckdb`) relate to each other.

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

* **One shard job per (input file, byte range).** Every input file is
  independently split into `config.workers` newline-safe byte ranges
  (`io.readers.compute_byte_range_shards`), so total shard count is
  `len(input_files) * workers`, but the `ProcessPoolExecutor` only ever
  runs `workers` of them concurrently -- all cores stay busy regardless of
  how many files there are.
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
| Cross-shard exact dedup check | not run automatically | `duckdb_ops.dedup_verify()` |
| Final aggregation | `Aggregator.merge()` + `write_csv()` | optionally re-run via `duckdb_ops.aggregate_duckdb()` for different groupings without re-parsing |
| Reconciliation | `reconciliation.Reconciler` (pure Python, hash join) | `duckdb_ops.reconcile_duckdb()` (SQL `FULL OUTER JOIN`) |

See `benchmarks/RESULTS.md` for measured throughput of each stage --
DuckDB's SQL operations run 100-400x faster than the per-record Python
loop *because they operate on already-structured columnar data*; they
are not a substitute for the parsing/rating stage, which is inherently
row-at-a-time.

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
