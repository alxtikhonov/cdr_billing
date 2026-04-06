import csv
import glob
import os

import pytest

from cdr_billing.config import PipelineConfig
from cdr_billing.generator.synthetic import generate_part
from cdr_billing.pipeline.pipeline import run_pipeline


def _generate_inputs(tmp_path, n_medio=4000, n_sonus=4000, malformed_rate=0.02,
                      duplicate_rate=0.01, seed=1):
    data_dir = tmp_path / "data"
    data_dir.mkdir(exist_ok=True)
    medio_path = data_dir / "medio_part000.cdr"
    sonus_path = data_dir / "sonus_part000.csv"
    generate_part("medio", n_medio, str(medio_path), seed=seed,
                  malformed_rate=malformed_rate, duplicate_rate=duplicate_rate)
    generate_part("sonus", n_sonus, str(sonus_path), seed=seed + 1,
                  malformed_rate=malformed_rate, duplicate_rate=duplicate_rate)
    return [(str(medio_path), "medio"), (str(sonus_path), "sonus")]


def _make_config(tmp_path, reference_paths, workers=1, output_format="parquet",
                  dedup_strategy="bloom"):
    return PipelineConfig(
        workers=workers,
        output_dir=str(tmp_path / f"output_{workers}_{output_format}_{dedup_strategy}"),
        output_format=output_format,
        rate_deck_path=reference_paths["rate_deck"],
        routing_table_path=reference_paths["routing_table"],
        country_prefix_path=reference_paths["country_prefixes"],
        dedup_strategy=dedup_strategy,
    )


def test_pipeline_stats_are_internally_consistent(tmp_path, reference_paths):
    inputs = _generate_inputs(tmp_path)
    config = _make_config(tmp_path, reference_paths, workers=1)
    result = run_pipeline(inputs, config)

    s = result.stats
    assert s.lines_read == s.malformed + s.parsed_ok
    assert s.parsed_ok == s.duplicates + s.unrated + s.rated_ok
    assert s.lines_read == 8000
    assert result.rows_per_sec > 0


def test_malformed_and_duplicate_rates_within_tolerance(tmp_path, reference_paths):
    inputs = _generate_inputs(tmp_path, malformed_rate=0.03, duplicate_rate=0.015)
    config = _make_config(tmp_path, reference_paths, workers=1)
    result = run_pipeline(inputs, config)

    observed_malformed_rate = result.stats.malformed / result.stats.lines_read
    observed_dup_rate = result.stats.duplicates / result.stats.lines_read
    assert abs(observed_malformed_rate - 0.03) < 0.01
    # with workers=1 there's one shard per file, so in-shard dedup catches
    # every real duplicate -- this is the "ground truth" rate
    assert abs(observed_dup_rate - 0.015) < 0.01


def test_single_worker_catches_at_least_as_many_duplicates_as_multi_worker(
    tmp_path, reference_paths
):
    inputs = _generate_inputs(tmp_path, n_medio=20000, n_sonus=0, duplicate_rate=0.02)
    config1 = _make_config(tmp_path, reference_paths, workers=1)
    result1 = run_pipeline(inputs, config1)

    config4 = _make_config(tmp_path, reference_paths, workers=4)
    result4 = run_pipeline(inputs, config4)

    # same total lines / malformed regardless of shard count
    assert result1.stats.lines_read == result4.stats.lines_read
    assert result1.stats.malformed == result4.stats.malformed
    # local (in-shard) dedup can only catch fewer or equal duplicates as
    # shard count increases, never more -- this is the documented trade-off
    assert result1.stats.duplicates >= result4.stats.duplicates


def test_no_route_and_cost_unknown_are_zero_for_full_reference_data(tmp_path, reference_paths):
    inputs = _generate_inputs(tmp_path, malformed_rate=0, duplicate_rate=0)
    config = _make_config(tmp_path, reference_paths, workers=2)
    result = run_pipeline(inputs, config)
    assert result.stats.unrated == 0
    assert result.stats.cost_unknown == 0


def test_aggregate_report_totals_match_rated_output(tmp_path, reference_paths):
    import pyarrow.parquet as pq

    inputs = _generate_inputs(tmp_path, malformed_rate=0, duplicate_rate=0)
    config = _make_config(tmp_path, reference_paths, workers=2)
    result = run_pipeline(inputs, config)

    total_charge_from_shards = 0
    for path in result.output_paths:
        table = pq.read_table(path)
        total_charge_from_shards += sum(table.column("charge_micros").to_pylist())

    total_charge_from_aggregate = 0.0
    with open(result.aggregate_csv_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            total_charge_from_aggregate += float(row["total_charge"])

    assert round(total_charge_from_shards / 1_000_000, 4) == round(total_charge_from_aggregate, 4)


def test_csv_output_format(tmp_path, reference_paths):
    inputs = _generate_inputs(tmp_path, n_sonus=0, malformed_rate=0, duplicate_rate=0)
    config = _make_config(tmp_path, reference_paths, workers=1, output_format="csv")
    result = run_pipeline(inputs, config)
    assert result.output_paths
    total_data_rows = 0
    for path in result.output_paths:
        assert path.endswith(".csv")
        with open(path, newline="", encoding="utf-8") as fh:
            rows = list(csv.reader(fh))
        total_data_rows += len(rows) - 1  # minus header
    assert total_data_rows == result.stats.rated_ok > 0


def test_exact_dedup_strategy(tmp_path, reference_paths):
    inputs = _generate_inputs(tmp_path, n_medio=5000, n_sonus=0, duplicate_rate=0.01)
    config = _make_config(tmp_path, reference_paths, workers=1, dedup_strategy="exact")
    result = run_pipeline(inputs, config)
    assert result.stats.duplicates > 0


def test_missing_input_file_raises_config_error(tmp_path, reference_paths):
    from cdr_billing.errors import ConfigError

    config = _make_config(tmp_path, reference_paths, workers=1)
    with pytest.raises(ConfigError):
        run_pipeline([("/does/not/exist.cdr", "medio")], config)


def test_malformed_and_duplicate_samples_written(tmp_path, reference_paths):
    inputs = _generate_inputs(tmp_path, malformed_rate=0.05, duplicate_rate=0.02)
    config = _make_config(tmp_path, reference_paths, workers=1)
    result = run_pipeline(inputs, config)
    assert os.path.exists(result.malformed_sample_path)
    assert os.path.exists(result.duplicate_sample_path)
    with open(result.malformed_sample_path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) > 0
    assert {"source_file", "source_line", "reason", "detail", "raw_line"} <= set(rows[0].keys())


@pytest.mark.parametrize("workers", [1, 3])
def test_multi_file_multi_worker_sharding(tmp_path, reference_paths, workers):
    inputs = _generate_inputs(tmp_path, n_medio=3000, n_sonus=3000, malformed_rate=0,
                               duplicate_rate=0)
    config = _make_config(tmp_path, reference_paths, workers=workers)
    result = run_pipeline(inputs, config)
    assert result.stats.rated_ok == 6000
    assert result.shard_count == 2 * workers


def test_duckdb_dedup_verify_finds_cross_shard_duplicates_workers1_has_none(
    tmp_path, reference_paths
):
    duckdb = pytest.importorskip("duckdb")
    from cdr_billing.pipeline.duckdb_ops import dedup_verify

    inputs = _generate_inputs(tmp_path, n_medio=20000, n_sonus=0, duplicate_rate=0.02)
    config = _make_config(tmp_path, reference_paths, workers=1)
    result = run_pipeline(inputs, config)
    glob_pattern = os.path.join(config.output_dir, "rated", "*.parquet")
    report = dedup_verify(glob_pattern)
    # workers=1 -> single shard -> in-shard dedup is already exhaustive
    assert report["cross_shard_duplicate_rows"] == 0
