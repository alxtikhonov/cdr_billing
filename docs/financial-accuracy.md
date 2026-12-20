# Financial accuracy: money, rounding and currency

This document explains exactly how the pipeline represents and rounds money,
based on the implementation (not aspirational behavior). The short version:
**every monetary amount is an integer number of micros (1 currency unit =
1,000,000 micros), and all rating/margin/aggregation arithmetic is integer
arithmetic.** Decimal strings are only parsed at the input boundary, and
decimal formatting happens only when producing reports.

## Representation

| Where | Field(s) | Type | Notes |
|---|---|---|---|
| Rate deck | `rate_per_min`, `connect_fee` | CSV decimal strings → `rate_micros_per_min`, `connect_fee_micros` | Parsed with `decimal.Decimal` in `rating/rate_table.py` |
| Routing table | `cost_per_min` | CSV decimal string → `cost_micros_per_min` | Same Decimal → integer-micro conversion in `routing/router.py` |
| Rated output | `charge_micros`, `cost_micros`, `margin_micros` | integer (`int64` in Parquet) | `charge = connect_fee + minute_charge`; `margin = charge − cost` |
| Aggregate buckets | `total_charge_micros`, `total_cost_micros`, `total_margin_micros` | integer sums | Added in `Aggregator.add()` / `merge()` |
| Reports | `total_charge`, `total_cost`, `total_margin` | decimal string via `round(micros / 1_000_000, 6)` | Display/reporting only |
| Reconciliation | `ReconciliationRecord.charge_micros` | integer | Differences and totals compared in integer micros |

Because a micro is the smallest stored unit, and because rate decks typically
carry at most six decimal places, USD rates such as `0.009350` are represented
exactly as `9350` micros. No `float` is involved in the per-call charge, cost,
margin, or bucket totals.

## Parsing decimal rates (load time)

`_to_micros()` in `rating/rate_table.py` and `routing/router.py` now does:

```python
amount = Decimal(amount_str.strip())
micros = (amount * 1_000_000).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
return int(micros)
```

Consequences:

* Values with six or fewer decimal places convert exactly (`0.009350` →
  `9350` micros, `0.002` → `2000` micros). This is why the code uses `Decimal`
  instead of `round(float(value) * 1_000_000)`; the earlier float version could
  land on a binary representation just below a half-micro boundary.
* Values with more than six decimal places are rounded **half-up** to the
  nearest whole micro at load time (`0.0000005` → `1` micro, `0.0000004` →
  `0`). The committed `reference/rate_deck.csv` and `reference/routing_table.csv`
  all have six or fewer decimal places.
* All rates are quantized per minute at load, not per call. A per-call charge
  is computed from the integer `rate_micros_per_min` and integer `billed_seconds`.

## Billable duration and rounding

From `RatingEngine.rate()` (`rating/engine.py`):

1. Only calls whose disposition is `ANSWERED` are billable. Every other
   disposition is still prefix-matched for reporting, but is rated at
   `billed_seconds = 0`, `connect_fee_micros = 0`, `charge_micros = 0`.
2. For answered calls:
   * `raw_seconds = max(duration_sec, entry.min_duration_sec)` — the minimum
     duration floor is applied first.
   * `increment = max(1, entry.increment_sec)`.
   * `billed_seconds = ((raw_seconds + increment - 1) // increment) * increment`
     — rounded **up** to the next whole increment.
   * `connect_fee_micros` is added once per answered call.
3. Money arithmetic (integer, non-negative amounts):

```python
minute_charge_micros = (billed_seconds * rate_micros_per_min + 30) // 60
charge_micros = connect_fee_micros + minute_charge_micros
```

The `+ 30) // 60` is integer **round-half-up** to the nearest micro for a
minute-rate charge. Examples from the unit tests and reference deck:

| Call | Rate card | Billed seconds | Charge |
|---|---|---|---|
| 125 s answered, 60/0 increment/min | 0.02 USD/min, no connect fee | 180 | 60,000 micros ($0.060000) |
| 2 s answered, 6/6, connect fee 0.005 | 0.01 USD/min | 6 | 5,000 + 1,000 = 6,000 micros |
| 7 s answered, 6/6 | 0.01 USD/min | 12 | 2,000 micros |
| 6 s answered, 6/6, connect fee 0.005 | 0.01 USD/min | 6 | 5,000 + 1,000 = 6,000 micros |
| Unanswered (any duration) | any | 0 | 0 |

Rounding is performed **per call** before aggregation. Bucket totals are then
the exact integer sum of the per-call rounded charges. This can differ from
"sum first, then round once" by sub-micro amounts, and it matches how invoices
are normally built (sum of rated call charges). Reporting divides by
1,000,000 and rounds to six decimals, so no precision is lost in the CSV
output for micro-precision amounts.

## Cost and margin

`pipeline/worker.py` and the stage benchmark use the actual termination peer
carried in the CDR:

```python
cost_micros = (billed_seconds * cost_micros_per_min + 30) // 60   # if billed_seconds > 0
margin_micros = charge_micros - cost_micros
```

If no routing-table entry matches the actual peer for the destination, the
call is still rated, but `cost_unknown` is incremented, `term_peer` falls back
to the CDR's `term_carrier`, `cost_micros` stays 0, and `margin_micros` is set
to `charge_micros`. That margin is therefore an upper bound and is auditable
through the `cost_unknown` counter; it is not a claim of zero termination cost.

## Currency handling

* Each rate-deck row has a `currency` column (the committed reference deck is
  all `USD`). `RatingEngine` copies `entry.currency` into `RatedCDR.currency`,
  falling back to `config.default_currency` (`DEFAULT_CURRENCY`, default
  `USD`) if the row's currency is empty.
* **There is no FX conversion and no currency conversion in the pipeline.**
  Charges, costs, margins and aggregates are plain integer micros of whatever
  currency the row declares. The aggregator bucket key is
  `(date, orig_carrier, term_carrier, country)` and does **not** include
  currency, so mixing rate-deck currencies in one run would sum incompatible
  units into the same bucket. Production deployments should normalize rates
  into one currency before loading the deck (or add currency to the grouping
  key as a future enhancement).
* `CURRENCY` is not used for accounting decisions beyond being carried on the
  rated row; reconciliation comparisons assume both sides are in the same
  currency.

## Reconciliation tolerances

`Reconciler` (pure Python, `reconciliation/reconciler.py`) compares integer
micros and integer seconds:

* Defaults: `duration_tolerance_sec=1`, `charge_tolerance_micros=1000`
  ($0.001 at 1,000,000 micros per unit).
* A pair of records with the same `call_id` counts as `matched_exact` when
  **both** differences are within tolerance. "Exact" here means
  "within configured tolerance", not bit-for-bit identical; this is explicit
  in the code and in the unit test `test_within_tolerance_counts_as_exact`.
* Differences beyond tolerance are counted in `matched_with_variance` and
  written to `variance_details` (with `duration_diff_sec`, `charge_diff` as
  rounded decimal values for display).
* `total_our_charge` includes our records that are matched plus those missing
  in the counterparty; `total_their_charge` includes the mirror. The difference
  is `charge_delta` (ours − theirs).

The DuckDB `reconcile_duckdb()` is a SQL `FULL OUTER JOIN` by `call_id` that
reports matched/missing counts and integer totals converted to six-decimal
report values. It does not classify within-tolerance vs. out-of-tolerance
matches; use the pure-Python `Reconciler` when variance classification is
needed. See the worked example in `docs/examples.md`.

## Known precision boundaries

* **Rate quantization happens at load time** per minute; rates with more than
  six decimal places are rounded half-up to micros once, then used for every
  call.
* **Per-call rounding before aggregation** is intentional and matches
  invoice-style line-item totaling.
* **Effective-dated rates use the call's UTC start date.** `RateEntry.effective_from`
  is inclusive: for a prefix and carrier the newest version on or before
  `start_time.date()` wins. Carrier-specific entries still beat the wildcard at
  the same prefix, and a prefix whose only versions are still in the future
  falls through to a shorter matching prefix. The whole call is rated at the
  rate active at its start — there is no mid-call proration.
* **No currency conversion** as described above.
* **Bloom dedup is not financially exact by default.** A Bloom false positive
  (tunable via `BLOOM_FALSE_POSITIVE_RATE`, default 0.0001) drops a genuinely
  unique CDR without billing it. For financial-grade exactness at scale, use
  `DEDUP_STRATEGY=exact`, run with one worker, or reconcile with the DuckDB
  `dedup_verify()` pass (which reports exact cross-shard duplicates but does
  not automatically remove them). See README Known Limitations.
