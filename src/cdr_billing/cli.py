"""``cdr-billing`` command-line interface.

Subcommands:

* ``generate``       -- synthetic Medio/Sonus CDR files
* ``run``             -- the full parse -> dedup -> rate -> route -> aggregate pipeline
* ``aggregate``       -- (re-)aggregate existing rated Parquet output via DuckDB
* ``dedup-verify``    -- exact cross-shard duplicate check via DuckDB
* ``reconcile``       -- reconcile rated output against a counterparty dataset
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
from pathlib import Path
from typing import List, Optional, Tuple

from cdr_billing import __version__
from cdr_billing.config import PipelineConfig
from cdr_billing.errors import CDRBillingError
from cdr_billing.logging_conf import configure_logging, get_logger

logger = get_logger(__name__)


def _validate_generate_args(args: argparse.Namespace) -> Optional[str]:
    if args.count < 0:
        return "--count must be >= 0"
    if args.parts < 1:
        return "--parts must be >= 1"
    if not 0 <= args.malformed_rate <= 1:
        return "--malformed-rate must be between 0 and 1"
    if not 0 <= args.duplicate_rate <= 1:
        return "--duplicate-rate must be between 0 and 1"
    if args.window_hours < 1:
        return "--window-hours must be >= 1"
    return None


def _cmd_generate(args: argparse.Namespace) -> int:
    from cdr_billing.generator.synthetic import generate_parallel

    error = _validate_generate_args(args)
    if error:
        print(f"error: {error}", file=sys.stderr)
        return 2

    paths = generate_parallel(
        vendor=args.vendor,
        total_count=args.count,
        output_dir=args.output_dir,
        parts=args.parts,
        seed=args.seed,
        malformed_rate=args.malformed_rate,
        duplicate_rate=args.duplicate_rate,
        window_hours=args.window_hours,
        gzip_output=args.gzip,
    )
    for path in paths:
        print(path)
    return 0


def _parse_input_args(
    medio: Optional[List[str]], sonus: Optional[List[str]]
) -> List[Tuple[str, str]]:
    inputs: List[Tuple[str, str]] = []
    for pattern in medio or []:
        matches = sorted(glob.glob(pattern)) or [pattern]
        inputs.extend((p, "medio") for p in matches)
    for pattern in sonus or []:
        matches = sorted(glob.glob(pattern)) or [pattern]
        inputs.extend((p, "sonus") for p in matches)
    return inputs


def _cmd_run(args: argparse.Namespace) -> int:
    from cdr_billing.pipeline.pipeline import run_pipeline

    config = PipelineConfig.from_env(args.env_file)
    if args.workers is not None:
        config.workers = args.workers
    if args.output_dir is not None:
        config.output_dir = args.output_dir
    if args.output_format is not None:
        config.output_format = args.output_format
    if args.rate_deck is not None:
        config.rate_deck_path = args.rate_deck
    if args.routing_table is not None:
        config.routing_table_path = args.routing_table
    if args.country_prefixes is not None:
        config.country_prefix_path = args.country_prefixes
    if args.dedup_strategy is not None:
        config.dedup_strategy = args.dedup_strategy
    if args.engine is not None:
        config.engine = args.engine

    inputs = _parse_input_args(args.medio, args.sonus)
    if not inputs:
        print("error: no inputs given, pass --medio/--sonus (file paths or globs)", file=sys.stderr)
        return 2

    logger.info(
        "starting pipeline run: %d input file(s), %d worker(s)", len(inputs), config.workers
    )
    result = run_pipeline(inputs, config)
    print(json.dumps(result.summary(), indent=2))

    if config.engine == "duckdb":
        from cdr_billing.pipeline.duckdb_ops import dedup_verify

        rated_glob = f"{config.output_dir}/rated/*.{config.output_format}"
        if config.output_format == "parquet":
            report = dedup_verify(rated_glob)
            print("duckdb cross-shard dedup verification:")
            print(json.dumps(report, indent=2))
        else:
            print(
                "duckdb post-processing requires --output-format parquet; skipped",
                file=sys.stderr,
            )

    return 0


def _cmd_aggregate(args: argparse.Namespace) -> int:
    from cdr_billing.pipeline.duckdb_ops import aggregate_duckdb

    rows = aggregate_duckdb(args.input_glob, output_csv=args.output_csv)
    suffix = f" written to {args.output_csv}" if args.output_csv else ""
    print(f"{len(rows)} aggregate rows" + suffix)
    if not args.output_csv:
        for row in rows[:20]:
            print(json.dumps(row, default=str))
    return 0


def _print_or_write_report(report: dict, output: Optional[str]) -> None:
    encoded = json.dumps(report, indent=2)
    if output is None:
        print(encoded)
        return
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(encoded + "\n", encoding="utf-8")
    print(f"report written to {path}")


def _cmd_dedup_verify(args: argparse.Namespace) -> int:
    from cdr_billing.pipeline.duckdb_ops import dedup_verify

    _print_or_write_report(dedup_verify(args.input_glob), args.output)
    return 0


def _cmd_reconcile(args: argparse.Namespace) -> int:
    from cdr_billing.pipeline.duckdb_ops import reconcile_duckdb

    _print_or_write_report(reconcile_duckdb(args.ours_glob, args.theirs_glob), args.output)
    return 0


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cdr-billing", description="CDR rating/billing pipeline")
    parser.add_argument("--log-level", default="INFO")
    parser.add_argument("--version", action="version", version=f"cdr-billing {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p_gen = sub.add_parser("generate", help="generate synthetic Medio/Sonus CDR files")
    p_gen.add_argument("--vendor", choices=["medio", "sonus"], required=True)
    p_gen.add_argument("--count", type=int, required=True)
    p_gen.add_argument("--output-dir", default="./data")
    p_gen.add_argument("--parts", type=int, default=1)
    p_gen.add_argument("--seed", type=int, default=42)
    p_gen.add_argument("--malformed-rate", type=float, default=0.001)
    p_gen.add_argument("--duplicate-rate", type=float, default=0.0005)
    p_gen.add_argument("--window-hours", type=int, default=48)
    p_gen.add_argument("--gzip", action="store_true")
    p_gen.set_defaults(func=_cmd_generate)

    p_run = sub.add_parser("run", help="run the full billing pipeline")
    p_run.add_argument("--medio", action="append", help="Medio CDR file or glob (repeatable)")
    p_run.add_argument("--sonus", action="append", help="Sonus CDR file or glob (repeatable)")
    p_run.add_argument("--workers", type=int, default=None)
    p_run.add_argument("--output-dir", default=None)
    p_run.add_argument("--output-format", choices=["parquet", "csv"], default=None)
    p_run.add_argument("--rate-deck", default=None)
    p_run.add_argument("--routing-table", default=None)
    p_run.add_argument("--country-prefixes", default=None)
    p_run.add_argument("--dedup-strategy", choices=["bloom", "exact", "none"], default=None)
    p_run.add_argument(
        "--engine",
        choices=["python", "duckdb"],
        default=None,
        help="python (default) or duckdb; duckdb adds an exact cross-shard dedup "
        "verification pass over rated Parquet. Falls back to the ENGINE env var, "
        "then 'python'.",
    )
    p_run.add_argument("--env-file", default=None)
    p_run.set_defaults(func=_cmd_run)

    p_agg = sub.add_parser("aggregate", help="(re-)aggregate rated Parquet output via DuckDB")
    p_agg.add_argument("--input-glob", required=True)
    p_agg.add_argument("--output-csv", default=None)
    p_agg.set_defaults(func=_cmd_aggregate)

    p_dv = sub.add_parser("dedup-verify", help="exact cross-shard duplicate check via DuckDB")
    p_dv.add_argument("--input-glob", required=True)
    p_dv.add_argument("--output", default=None, help="write the JSON report to this path")
    p_dv.set_defaults(func=_cmd_dedup_verify)

    p_rec = sub.add_parser(
        "reconcile", help="reconcile rated output against a counterparty dataset"
    )
    p_rec.add_argument("--ours-glob", required=True)
    p_rec.add_argument("--theirs-glob", required=True)
    p_rec.add_argument("--output", default=None, help="write the JSON report to this path")
    p_rec.set_defaults(func=_cmd_reconcile)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)
    configure_logging(args.log_level)
    try:
        return args.func(args)
    except CDRBillingError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except BrokenPipeError:
        # e.g. `cdr-billing aggregate ... | head` -- not an error condition
        sys.stderr.close()
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
