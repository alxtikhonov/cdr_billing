#!/usr/bin/env python3
"""Generate the worked reconciliation example under ``examples/reconciliation/``.

The example is generated from real execution, not hand-written:

1. Generate deterministic synthetic Medio + Sonus CDRs with the project's own
   generator (fixed base timestamp, same code path as ``cdr-billing generate``).
2. Run the pipeline against the committed ``reference/*.csv`` rate deck,
   routing table and country table (single worker so in-shard dedup is exact
   for the whole file).
3. Build a synthetic "counterparty view" of the rated records with realistic
   discrepancies (missing calls, extra calls, perturbed durations/charges) via
   ``reconciliation.reconciler.perturb_for_counterparty``.
4. Reconcile with **both** implementations: the pure-Python ``Reconciler``
   (tolerance-based) and DuckDB ``reconcile_duckdb()`` (FULL OUTER JOIN over
   Parquet), and write their reports plus the pure-Python variance CSV.

Requires the optional duckdb extra (``pip install -e ".[duckdb,dev]"``).
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from typing import List

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from cdr_billing.config import PipelineConfig  # noqa: E402
from cdr_billing.generator.synthetic import generate_part  # noqa: E402
from cdr_billing.pipeline.pipeline import run_pipeline  # noqa: E402
from cdr_billing.reconciliation.reconciler import (  # noqa: E402
    Reconciler,
    ReconciliationRecord,
    perturb_for_counterparty,
)


def _load_rated_records(output_paths: List[str]) -> List[ReconciliationRecord]:
    import pyarrow.parquet as pq

    records: List[ReconciliationRecord] = []
    for path in output_paths:
        table = pq.read_table(
            path, columns=["call_id", "billed_seconds", "charge_micros"]
        )
        data = table.to_pydict()
        for call_id, seconds, charge in zip(
            data["call_id"], data["billed_seconds"], data["charge_micros"]
        ):
            records.append(ReconciliationRecord(call_id, int(seconds), int(charge)))
    return records


def _write_counterparty_parquet(records: List[ReconciliationRecord], path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "call_id": [r.call_id for r in records],
            "billed_seconds": [r.duration_sec for r in records],
            "charge_micros": [r.charge_micros for r in records],
        }
    )
    pq.write_table(table, str(path))


def build_example(
    records_per_vendor: int,
    seed: int,
    output_dir: Path,
    work_dir: Path,
) -> dict:
    data_dir = work_dir / "data"
    pipeline_out = work_dir / "pipeline_output"
    counterparty_dir = work_dir / "counterparty"
    data_dir.mkdir(parents=True, exist_ok=True)
    counterparty_dir.mkdir(parents=True, exist_ok=True)

    base_time = datetime(2026, 1, 15, 0, 0, 0)
    generation = {}
    for vendor, vendor_seed, suffix in (
        ("medio", seed, ".cdr"),
        ("sonus", seed + 1, ".csv"),
    ):
        path = data_dir / f"{vendor}_part000{suffix}"
        stats = generate_part(
            vendor,
            records_per_vendor,
            str(path),
            seed=vendor_seed,
            part_index=0,
            malformed_rate=0.001,
            duplicate_rate=0.0005,
            base_time=base_time,
        )
        generation[vendor] = {
            "total_lines": stats.total_lines,
            "valid_lines": stats.valid_lines,
            "malformed_lines": stats.malformed_lines,
            "duplicate_lines": stats.duplicate_lines,
            "path": path.name,
        }

    inputs = [
        (str(data_dir / "medio_part000.cdr"), "medio"),
        (str(data_dir / "sonus_part000.csv"), "sonus"),
    ]
    config = PipelineConfig(
        workers=1,  # one byte range per file -> in-shard dedup is file-wide
        output_dir=str(pipeline_out),
        output_format="parquet",
        dedup_strategy="exact",
        rate_deck_path=str(REPO_ROOT / "reference" / "rate_deck.csv"),
        routing_table_path=str(REPO_ROOT / "reference" / "routing_table.csv"),
        country_prefix_path=str(REPO_ROOT / "reference" / "country_prefixes.csv"),
    )
    pipeline_result = run_pipeline(inputs, config)
    ours = _load_rated_records(pipeline_result.output_paths)

    theirs = perturb_for_counterparty(
        ours,
        seed=seed + 2,
        drop_rate=0.01,
        extra_rate=0.005,
        variance_rate=0.02,
        variance_pct=0.05,
    )
    counterparty_path = counterparty_dir / "counterparty.parquet"
    _write_counterparty_parquet(theirs, counterparty_path)

    duration_tolerance_sec = 1
    charge_tolerance_micros = 1000
    reconciler = Reconciler(
        duration_tolerance_sec=duration_tolerance_sec,
        charge_tolerance_micros=charge_tolerance_micros,
    )
    python_result = reconciler.reconcile(ours, theirs)

    try:
        from cdr_billing.pipeline.duckdb_ops import reconcile_duckdb
    except ImportError as exc:  # pragma: no cover - only without duckdb installed
        raise SystemExit(
            "the reconciliation example needs the optional duckdb dependency: "
            "pip install -e '.[duckdb,dev]'"
        ) from exc

    ours_glob = (pipeline_out / "rated" / "*.parquet").as_posix()
    duckdb_result = reconcile_duckdb(ours_glob, counterparty_path.as_posix())

    cross_check = {
        "matched_equal": python_result.total_matched == duckdb_result["matched"],
        "missing_in_theirs_equal": (
            len(python_result.missing_in_theirs) == duckdb_result["missing_in_theirs"]
        ),
        "missing_in_ours_equal": (
            len(python_result.missing_in_ours) == duckdb_result["missing_in_ours"]
        ),
        "total_our_charge_equal": (
            abs(
                python_result.total_our_charge_micros / 1_000_000
                - duckdb_result["total_our_charge"]
            )
            < 1e-9
        ),
        "total_their_charge_equal": (
            abs(
                python_result.total_their_charge_micros / 1_000_000
                - duckdb_result["total_their_charge"]
            )
            < 1e-9
        ),
    }

    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "generator": {
            "records_per_vendor": records_per_vendor,
            "seed": seed,
            "base_time": base_time.isoformat(),
            "malformed_rate": 0.001,
            "duplicate_rate": 0.0005,
            "generation": generation,
        },
        "pipeline": {
            "workers": config.workers,
            "dedup_strategy": config.dedup_strategy,
            "lines_read": pipeline_result.stats.lines_read,
            "malformed": pipeline_result.stats.malformed,
            "duplicates": pipeline_result.stats.duplicates,
            "unrated": pipeline_result.stats.unrated,
            "rated_ok": pipeline_result.stats.rated_ok,
        },
        "counterparty": {
            "records": len(theirs),
            "perturbation": {
                "seed": seed + 2,
                "drop_rate": 0.01,
                "extra_rate": 0.005,
                "variance_rate": 0.02,
                "variance_pct": 0.05,
            },
        },
        "python_reconciler": {
            "tolerances": {
                "duration_tolerance_sec": duration_tolerance_sec,
                "charge_tolerance_micros": charge_tolerance_micros,
            },
            "summary": python_result.summary(),
            "matched_total": python_result.total_matched,
            "missing_in_theirs": len(python_result.missing_in_theirs),
            "missing_in_ours": len(python_result.missing_in_ours),
            "variance_rows": len(python_result.variance_details),
            "note": (
                "matched_exact means within tolerance, not necessarily identical; "
                "see Reconciler docstring."
            ),
        },
        "duckdb_reconcile": duckdb_result,
        "cross_check": cross_check,
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_dir / "reconciliation_report.json"
    with open(report_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
        fh.write("\n")
    variance_path = output_dir / "variance_details.csv"
    python_result.write_variance_csv(str(variance_path))
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--records-per-vendor", type=int, default=25_000)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument(
        "--output-dir", default=str(REPO_ROOT / "examples" / "reconciliation")
    )
    parser.add_argument(
        "--work-dir",
        default=None,
        help="keep intermediate data here instead of a temporary directory",
    )
    parser.add_argument("--keep-work-dir", action="store_true")
    args = parser.parse_args()

    if args.work_dir:
        work_dir = Path(args.work_dir)
        work_dir.mkdir(parents=True, exist_ok=True)
        cleanup = False
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="cdr_reconciliation_example_"))
        cleanup = not args.keep_work_dir

    try:
        report = build_example(
            records_per_vendor=args.records_per_vendor,
            seed=args.seed,
            output_dir=Path(args.output_dir),
            work_dir=work_dir,
        )
    finally:
        if cleanup:
            shutil.rmtree(work_dir, ignore_errors=True)

    print(json.dumps(report["python_reconciler"]["summary"], indent=2))
    print(json.dumps(report["duckdb_reconcile"], indent=2))
    print(f"cross_check: {json.dumps(report['cross_check'])}")
    print(f"Wrote {Path(args.output_dir) / 'reconciliation_report.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
