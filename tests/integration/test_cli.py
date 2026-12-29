import json
import os

import pytest

from cdr_billing.cli import main


def test_version_flag(capsys):
    with pytest.raises(SystemExit) as excinfo:
        main(["--version"])
    assert excinfo.value.code == 0
    assert capsys.readouterr().out.strip() == "cdr-billing 0.1.0"


def test_generate_cli(tmp_path, capsys):
    out_dir = tmp_path / "data"
    rc = main(
        [
            "generate", "--vendor", "medio", "--count", "500",
            "--output-dir", str(out_dir), "--seed", "3",
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    printed_path = captured.out.strip()
    assert os.path.exists(printed_path)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"count": -1}, "--count must be >= 0"),
        ({"parts": 0}, "--parts must be >= 1"),
        ({"malformed_rate": 1.5}, "--malformed-rate must be between 0 and 1"),
        ({"duplicate_rate": -0.1}, "--duplicate-rate must be between 0 and 1"),
        ({"window_hours": 0}, "--window-hours must be >= 1"),
    ],
)
def test_generate_cli_rejects_invalid_arguments(tmp_path, capsys, overrides, message):
    args = {
        "count": 10,
        "parts": 1,
        "malformed_rate": 0.001,
        "duplicate_rate": 0.0005,
        "window_hours": 48,
    }
    args.update(overrides)
    out_dir = tmp_path / "data"
    rc = main(
        [
            "generate",
            "--vendor", "medio",
            "--count", str(args["count"]),
            "--output-dir", str(out_dir),
            "--parts", str(args["parts"]),
            "--malformed-rate", str(args["malformed_rate"]),
            "--duplicate-rate", str(args["duplicate_rate"]),
            "--window-hours", str(args["window_hours"]),
        ]
    )
    assert rc == 2
    assert message in capsys.readouterr().err
    assert not out_dir.exists()


def test_run_cli_requires_inputs(tmp_path, capsys):
    rc = main(["run", "--output-dir", str(tmp_path / "out")])
    assert rc == 2
    captured = capsys.readouterr()
    assert "no inputs given" in captured.err


def test_run_cli_end_to_end(tmp_path, capsys, reference_paths):
    data_dir = tmp_path / "data"
    main(["generate", "--vendor", "medio", "--count", "1000", "--output-dir", str(data_dir),
          "--seed", "5", "--malformed-rate", "0", "--duplicate-rate", "0"])
    capsys.readouterr()

    out_dir = tmp_path / "out"
    rc = main(
        [
            "run",
            "--medio", str(data_dir / "medio_part000.cdr"),
            "--workers", "1",
            "--output-dir", str(out_dir),
            "--rate-deck", reference_paths["rate_deck"],
            "--routing-table", reference_paths["routing_table"],
            "--country-prefixes", reference_paths["country_prefixes"],
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    summary = json.loads(captured.out)
    assert summary["rated_ok"] == 1000
    assert os.path.exists(out_dir / "aggregate_report.csv")


def test_aggregate_cli(tmp_path, capsys, reference_paths):
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    main(["generate", "--vendor", "medio", "--count", "300", "--output-dir", str(data_dir),
          "--seed", "6", "--malformed-rate", "0", "--duplicate-rate", "0"])
    capsys.readouterr()
    main(
        [
            "run", "--medio", str(data_dir / "medio_part000.cdr"), "--workers", "1",
            "--output-dir", str(out_dir),
            "--rate-deck", reference_paths["rate_deck"],
            "--routing-table", reference_paths["routing_table"],
            "--country-prefixes", reference_paths["country_prefixes"],
        ]
    )
    capsys.readouterr()

    pytest.importorskip("duckdb")
    out_csv = tmp_path / "agg.csv"
    rc = main(
        ["aggregate", "--input-glob", str(out_dir / "rated" / "*.parquet"),
         "--output-csv", str(out_csv)]
    )
    assert rc == 0
    assert out_csv.exists()


def test_dedup_verify_cli(tmp_path, capsys, reference_paths):
    pytest.importorskip("duckdb")
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    main(["generate", "--vendor", "medio", "--count", "300", "--output-dir", str(data_dir),
          "--seed", "7", "--malformed-rate", "0", "--duplicate-rate", "0"])
    capsys.readouterr()
    main(
        [
            "run", "--medio", str(data_dir / "medio_part000.cdr"), "--workers", "1",
            "--output-dir", str(out_dir),
            "--rate-deck", reference_paths["rate_deck"],
            "--routing-table", reference_paths["routing_table"],
            "--country-prefixes", reference_paths["country_prefixes"],
        ]
    )
    capsys.readouterr()

    rc = main(["dedup-verify", "--input-glob", str(out_dir / "rated" / "*.parquet")])
    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["cross_shard_duplicate_rows"] == 0


def test_dedup_verify_cli_writes_output_file(tmp_path, capsys, reference_paths):
    pytest.importorskip("duckdb")
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    main(["generate", "--vendor", "medio", "--count", "300", "--output-dir", str(data_dir),
          "--seed", "9", "--malformed-rate", "0", "--duplicate-rate", "0"])
    capsys.readouterr()
    main(
        [
            "run", "--medio", str(data_dir / "medio_part000.cdr"), "--workers", "1",
            "--output-dir", str(out_dir),
            "--rate-deck", reference_paths["rate_deck"],
            "--routing-table", reference_paths["routing_table"],
            "--country-prefixes", reference_paths["country_prefixes"],
        ]
    )
    capsys.readouterr()

    report_path = tmp_path / "reports" / "dedup.json"
    rc = main(
        ["dedup-verify", "--input-glob", str(out_dir / "rated" / "*.parquet"),
         "--output", str(report_path)]
    )
    assert rc == 0
    assert report_path.exists()
    report = json.loads(report_path.read_text())
    assert report["cross_shard_duplicate_rows"] == 0


def test_run_cli_engine_flag_triggers_duckdb_dedup_verification(
    tmp_path, capsys, reference_paths
):
    pytest.importorskip("duckdb")
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    main(["generate", "--vendor", "medio", "--count", "300", "--output-dir", str(data_dir),
          "--seed", "8", "--malformed-rate", "0", "--duplicate-rate", "0"])
    capsys.readouterr()
    rc = main(
        [
            "run", "--medio", str(data_dir / "medio_part000.cdr"), "--workers", "1",
            "--output-dir", str(out_dir), "--engine", "duckdb",
            "--rate-deck", reference_paths["rate_deck"],
            "--routing-table", reference_paths["routing_table"],
            "--country-prefixes", reference_paths["country_prefixes"],
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "duckdb cross-shard dedup verification:" in captured.out
    assert '"cross_shard_duplicate_rows": 0' in captured.out
