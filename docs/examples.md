# Examples and sample output

Every output block on this page was captured from a real run of the code in
this repository (synthetic data, Windows 11 / Python 3.12.10, 12 logical CPUs).
Timings and dates vary by run; record counts for fixed seeds are deterministic.
The rendered terminal capture is also saved as
[`assets/screenshots/cli-run.png`](../assets/screenshots/cli-run.png), with the
raw stdout in
[`assets/screenshots/sample-run-output.txt`](../assets/screenshots/sample-run-output.txt).

## 1. Sample CLI session (40,000 records)

```bash
# Generate 20k Medio + 20k Sonus records in two files each
cdr-billing generate --vendor medio --count 20000 --output-dir ./data --parts 2 --seed 42
cdr-billing generate --vendor sonus --count 20000 --output-dir ./data --parts 2 --seed 43

# Run the full pipeline; --engine duckdb also runs the exact cross-shard
# duplicate report after the Python pipeline finishes
cdr-billing run \
  --medio "./data/medio_part*.cdr" \
  --sonus "./data/sonus_part*.csv" \
  --workers 4 \
  --output-dir ./output \
  --engine duckdb
```

Actual stdout from that run:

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

Reading that output:

* 40,000 lines were read (Sonus header lines are skipped before counting).
* 46 were malformed and are broken down by reason in the summary; examples are
  in `output/malformed_sample.csv`.
* 18 in-shard duplicates were dropped by the workers. With 4 workers there are
  16 shards, so 2 more duplicate rows landed in different shards and were
  caught by the DuckDB `dedup_verify()` pass (`unique_call_ids` 39,934 vs
  `rated_ok` 39,936; duplicate charge $0.076). This is the documented
  shard-local dedup trade-off; the DuckDB pass reports the extra rows but does
  not delete them from the rated files.
* `--engine` falls back to the `ENGINE` environment variable and then to
  `python`. The `python` engine skips the DuckDB verification step.

Files written under `./output`:

```
rated/part-00000.parquet ...          # one file per shard job (here 16 shards)
aggregate_report.csv                  # buckets: date x orig x term x country
malformed_sample.csv                  # capped samples with reason + raw line
duplicates_sample.csv
unrated_sample.csv                    # only written if there are unrated rows
```

First rows of `aggregate_report.csv` from the same run:

```csv
bucket_date,orig_carrier,term_carrier,country,total_calls,answered_calls,asr_pct,total_billed_minutes,aloc_sec,total_charge,total_cost,total_margin
2026-12-16,CARR-001,CARR-002,BR,1,1,100.0,1.0,60.0,0.024,0.015513,0.008487
2026-12-16,CARR-001,CARR-002,BY,1,1,100.0,5.0,300.0,0.26,0.16607,0.09393
2026-12-16,CARR-001,CARR-002,DE,4,4,100.0,7.0,105.0,0.056,0.035434,0.020566
```

## 2. DuckDB post-processing commands

```bash
# Re-aggregate rated Parquet with SQL GROUP BY (date, orig, term) and save CSV
cdr-billing aggregate \
  --input-glob "./output/rated/*.parquet" \
  --output-csv ./output/aggregate_duckdb.csv
# -> "1140 aggregate rows written to .../aggregate_duckdb.csv"

# Exact cross-shard duplicate check (reports count and duplicate charge)
cdr-billing dedup-verify --input-glob "./output/rated/*.parquet"

# Reconcile our rated Parquet against a counterparty Parquet dataset
cdr-billing reconcile \
  --ours-glob "./output/rated/*.parquet" \
  --theirs-glob "./counterparty/*.parquet"
```

`aggregate_duckdb` groups by date/origination/termination only (no country)
and reports calls, answered calls, ASR, billed minutes and charge/cost/margin
totals. The Python `aggregate_report.csv` additionally has the `country` and
`aloc_sec` columns. All DuckDB commands require the optional extra:
`pip install -e ".[duckdb]"`.

## 3. Worked reconciliation example

The committed example under [`examples/reconciliation/`](../examples/reconciliation/)
is generated from real execution by [`examples/generate_reconciliation_example.py`](../examples/generate_reconciliation_example.py):

```bash
python examples/generate_reconciliation_example.py
```

What it does:

1. Generates 25,000 deterministically-seeded Medio + 25,000 Sonus records
   with fixed base timestamp `2026-01-15T00:00:00` and the project's generator
   defaults (0.1% malformed, 0.05% duplicate) — 50,000 lines total.
2. Runs the pipeline against the committed `reference/*.csv` with one worker
   and exact dedup. Result: 50,000 lines read, 55 malformed, 22 duplicates,
   0 unrated, **49,923 rated records**.
3. Builds a synthetic counterparty view of those rated records via
   `reconciler.perturb_for_counterparty(seed=2028, drop_rate=0.01,
   extra_rate=0.005, variance_rate=0.02, variance_pct=0.05)`: 1% dropped,
   0.5% extra records, 2% perturbed by up to ±5%. Counterparty record count:
   **49,660**.
4. Reconciles them with the pure-Python `Reconciler` (tolerances: 1 second,
   1,000 micros = $0.001) and with DuckDB `reconcile_duckdb()` (SQL
   `FULL OUTER JOIN` over the same rated Parquet), and writes both reports.

Actual pure-Python result (also in
[`reconciliation_report.json`](../examples/reconciliation/reconciliation_report.json)):

```json
{
  "matched_exact": 48882,
  "matched_with_variance": 528,
  "missing_in_theirs": 513,
  "missing_in_ours": 250,
  "total_our_charge": 1323.03735,
  "total_their_charge": 1316.115862,
  "charge_delta": 6.921488
}
```

DuckDB result from the same run:

```json
{
  "matched": 49410,
  "missing_in_theirs": 513,
  "missing_in_ours": 250,
  "total_our_charge": 1323.03735,
  "total_their_charge": 1316.115862,
  "charge_delta": 6.921488
}
```

The two implementations agree on matched count (49,410 = 48,882 + 528),
missing counts and charge totals (`cross_check` is all `true` in the JSON).
The pure-Python side additionally classifies the 528 out-of-tolerance calls:
their per-call differences are in
[`variance_details.csv`](../examples/reconciliation/variance_details.csv)
(528 data rows; columns `call_id`, `our_duration_sec`, `their_duration_sec`,
`duration_diff_sec`, `our_charge`, `their_charge`, `charge_diff`). First rows:

```csv
call_id,our_duration_sec,their_duration_sec,duration_diff_sec,our_charge,their_charge,charge_diff
MED000000000004,120,125,5,0.07,0.07286,0.00286
MED000000000036,60,62,2,0.065,0.06714,0.00214
MED000000000039,60,62,2,0.024,0.024939,0.000939
```

Interpretation notes:

* `matched_exact` means "within configured tolerance", not bit-identical;
  528 of 49,410 matched calls exceeded the tolerance and are flagged.
* `missing_in_theirs` = 513 calls we rated that the counterparty does not
  have; `missing_in_ours` = 250 counterparty records we do not have.
* `charge_delta` = our total charge − their total charge = $6.921488, driven by
  the dropped calls (our side includes them, theirs does not), the extra calls
  (their side includes them) and the 528 perturbed calls.
* The counterparty Parquet in this example is synthesized, not a real
  carrier invoice. The example demonstrates the mechanics; `reconcile` can also
  accept a counterparty Parquet produced from a real invoice/CDR export with
  columns `call_id`, `billed_seconds`, `charge_micros`.

## 4. Synthetic generator usage

The generator is documented in full in [`docs/generator.md`](generator.md).
Quick examples:

```bash
# Reproducible 100k-record Medio file, no corruption
cdr-billing generate --vendor medio --count 100000 --parts 1 --seed 7 \
  --malformed-rate 0 --duplicate-rate 0 --output-dir ./data

# 10k records with 2% malformed, 1% duplicates, 24-hour window, gzip output
cdr-billing generate --vendor sonus --count 10000 --output-dir ./data \
  --malformed-rate 0.02 --duplicate-rate 0.01 --window-hours 24 --gzip

# Regenerate the committed reference tables after changing generator/reference_data.py
python scripts/generate_reference_data.py
```

Byte-identical output requires the Python API with a fixed `base_time`
(`generate_part(..., base_time=datetime(...))`) because the CLI defaults
`base_time` to the current UTC time; record counts and malformed/duplicate
totals remain reproducible by seed regardless.
