import pytest

from cdr_billing.config import PipelineConfig
from cdr_billing.errors import ConfigError


def test_default_config_is_valid():
    cfg = PipelineConfig()
    cfg.validate()  # should not raise


def test_from_env_reads_overrides(monkeypatch):
    monkeypatch.setenv("WORKERS", "4")
    monkeypatch.setenv("OUTPUT_FORMAT", "csv")
    monkeypatch.setenv("ENGINE", "duckdb")
    monkeypatch.setenv("DEDUP_STRATEGY", "exact")
    cfg = PipelineConfig.from_env()
    assert cfg.workers == 4
    assert cfg.output_format == "csv"
    assert cfg.engine == "duckdb"
    assert cfg.dedup_strategy == "exact"


@pytest.mark.parametrize(
    "field,value",
    [
        ("workers", 0),
        ("output_format", "xml"),
        ("engine", "spark"),
        ("dedup_strategy", "magic"),
        ("bloom_false_positive_rate", 0.0),
        ("bloom_false_positive_rate", 1.0),
    ],
)
def test_invalid_config_raises(field, value):
    cfg = PipelineConfig()
    setattr(cfg, field, value)
    with pytest.raises(ConfigError):
        cfg.validate()


def test_bad_int_env_raises(monkeypatch):
    monkeypatch.setenv("WORKERS", "not-a-number")
    with pytest.raises(ConfigError):
        PipelineConfig.from_env()
