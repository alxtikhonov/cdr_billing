# Synthetic CDR generator

The repository ships a deterministic-by-seed synthetic traffic generator so the
pipeline, benchmarks, tests and documentation examples never depend on
real (or licensed) CDR exports. The generator lives in
[`src/cdr_billing/generator/synthetic.py`](../src/cdr_billing/generator/synthetic.py);
the sample rate deck, routing table and country prefix table it is designed to
match are in [`reference/`](../reference/) and are produced by
[`scripts/generate_reference_data.py`](../scripts/generate_reference_data.py).

## What it generates

For each requested record (`--count` counts attempted lines, including
malformed and duplicate lines), the generator emits a Medio pipe-delimited line
or a Sonus CSV line (with header) using the **same field layouts the parsers
expect**:

| Aspect | Behavior |
|---|---|
| Vendor formats | `medio` (pipe-delimited `.cdr`, no header) and `sonus` (CSV `.csv` with header). See `parsers/medio.py` and `parsers/sonus.py` for field layouts. |
| Carriers | 20 synthetic carriers `CARR-001` … `CARR-020`. Origination and termination carriers are chosen independently (and never equal). |
| Destinations | 23 destination prefixes with relative traffic weights (`generator/reference_data.py`), including more-specific overrides (`1212`, `1800`, `44207`) that exercise longest-prefix-match rating. |
| Number format | Destination = prefix + 6–8 random digits; source = `1` + 10 random digits (NANP-style origination). |
| Dispositions | Weighted ~80% `ANSWERED`, plus `NO_ANSWER`, `BUSY`, `FAILED`, `CONGESTION`. |
| Talk duration | Answered: log-normal `lognormvariate(4.0, 1.0)`, clipped to 1–7200 seconds; answer delay 1–6 s. Unanswered: duration 0, release 1–30 s after start. |
| Timestamps | Start times uniformly spread over `window_hours` (default 48) ending at `base_time`. The CLI uses wall-clock UTC-naive `datetime.utcnow()` as `base_time`; the library accepts a fixed `base_time` for fully deterministic files. |
| Call IDs | `MED{part_index:03d}{seq:09d}` for Medio, `SON...` for Sonus — unique within a generated dataset, even across parts. |
| Format mapping | Medio disposition codes, release causes and Sonus termination causes / SIP response codes are derived by inverting the parsers' own maps, so generator and parser expectations cannot drift apart. |

## Malformed and duplicate injection

Two independent, configurable probabilities drive data-quality noise:

* `--malformed-rate` (default `0.001`, i.e. ~0.1%). Each malformed line gets one
  corruption category chosen uniformly:
  * `field_count` — drop 1–3 trailing fields;
  * `bad_timestamp` — replace start time with `NOT-A-TIMESTAMP`;
  * `bad_duration` — replace duration with `abc`, `-42`, or empty;
  * `bad_number` — replace destination with `NOT-A-NUMBER-!!`;
  * `encoding` — splice genuinely invalid UTF-8 bytes (`0xFF 0xFE`) into the
    line; the pipeline decodes with `errors="replace"` and quarantines it as
    `ENCODING_ERROR`.
* `--duplicate-rate` (default `0.0005`, i.e. ~0.05%). A duplicate line is an
  exact byte-for-byte re-emission of one of the most recent `recent_window`
  (default 500) valid lines, simulating a switch retransmit.

A line can be a duplicate, malformed or valid (in that priority order), never
more than one. `GenerationStats` returned by `generate_part()` reports
`total_lines`, `valid_lines`, `malformed_lines`, `duplicate_lines` and
`malformed_by_category`.

## Determinism and reproducibility

* The per-part RNG is seeded with `f"{seed}:{part_index}"`, so a given
  `(seed, part_index, count, rates, window_hours, base_time)` produces
  byte-identical files. With the CLI, `base_time` defaults to now, so record
  content/counts are reproducible but timestamp values (and thus file bytes)
  differ between runs; use the Python API with a fixed `base_time` when you
  need byte-identical test data (the reconciliation example does this).
* `total_count` is split evenly across `parts`; the first `remainder` parts get
  one extra record. Call IDs embed `part_index`, so concatenating parts never
  creates accidental collisions.
* `--parts` runs one OS process per part via `ProcessPoolExecutor` (except
  `parts == 1`, which runs in-process), making very large datasets practical
  to generate on multi-core machines.

## CLI usage

```bash
# 200,000 Medio records in 2 files: data/medio_part000.cdr, data/medio_part001.cdr
cdr-billing generate --vendor medio --count 200000 --output-dir ./data --parts 2 --seed 42

# 200,000 Sonus records in 2 files: data/sonus_part000.csv, data/sonus_part001.csv
cdr-billing generate --vendor sonus --count 200000 --output-dir ./data --parts 2 --seed 43

# Fully specified noise rates
cdr-billing generate --vendor medio --count 10000 --output-dir ./data \
  --parts 1 --seed 7 --malformed-rate 0.02 --duplicate-rate 0.01 \
  --window-hours 24 --gzip
```

| Flag | Default | Meaning |
|---|---|---|
| `--vendor` | required | `medio` or `sonus` |
| `--count` | required | Attempted total records, including malformed/duplicate lines |
| `--output-dir` | `./data` | Directory created if missing |
| `--parts` | `1` | Number of output files / generator processes |
| `--seed` | `42` | Base seed; part index is mixed in |
| `--malformed-rate` | `0.001` | Per-line malformed probability |
| `--duplicate-rate` | `0.0005` | Per-line duplicate probability |
| `--window-hours` | `48` | Spread of start timestamps ending at base time |
| `--gzip` | off | Write `.cdr.gz` / `.csv.gz` |

Output names are `{vendor}_part{i:03d}.cdr` (Medio) or `.csv` (Sonus); with
`--gzip` the suffix becomes `.cdr.gz` / `.csv.gz`. Note that `.gz` inputs are
always processed as one sequential shard by the pipeline (see README Known
Limitations), so prefer uncompressed files for parallel processing of large
datasets.

The generator is also runnable as a module after installing the package:

```bash
python -m cdr_billing.generator.synthetic --vendor medio --count 1000 --output-dir ./data
```

## Python API

```python
from datetime import datetime
from cdr_billing.generator.synthetic import generate_part, generate_parallel

# Single deterministic file (fixed base timestamp)
stats = generate_part(
    vendor="medio",
    count=10_000,
    output_path="data/medio_part000.cdr",
    seed=42,
    part_index=0,
    malformed_rate=0.001,
    duplicate_rate=0.0005,
    base_time=datetime(2026, 1, 15, 0, 0, 0),
)
print(stats.malformed_lines, stats.duplicate_lines)

# Multi-process generation of multiple standalone files (CLI uses this path)
paths = generate_parallel("sonus", 100_000, "data", parts=4, seed=43)
```

## Reference tables

The committed sample reference data is generated programmatically to stay in
sync with the generator's carrier/prefix universe:

```bash
python scripts/generate_reference_data.py
# rate_deck: 26 rows -> reference/rate_deck.csv
# routing_table: 460 rows -> reference/routing_table.csv  (23 prefixes x 20 carriers)
# country_prefixes: 23 rows -> reference/country_prefixes.csv
```

`generator/reference_tables.py` holds the shared logic (the script and tests
both call it). The rate deck is **illustrative**, not a real carrier rate card:
23 base country prefixes with wildcard rates plus three carrier-specific
overrides. See the README note on Medio/Sonus field layouts and Known
Limitations before treating any generated traffic or rate as production
representative.

## Tests

`tests/unit/test_generator.py` covers reproducibility, generator output being
fully parseable for both vendors, approximate malformed/duplicate rates, gzip
output and distinct call IDs across parallel parts.
`tests/unit/test_reference_tables.py` checks generated reference rows cover
every destination prefix and carrier and load into the rating, routing and
country lookups. The benchmark scripts and
`examples/generate_reconciliation_example.py` use the same generator code path.
