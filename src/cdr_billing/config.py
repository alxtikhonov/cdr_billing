"""Pipeline configuration.

All tunables are read from environment variables (optionally loaded from a
``.env`` file via ``python-dotenv``) so that the exact same code path runs
locally, in CI and inside the Docker image -- only the environment differs.
See ``.env.example`` at the repo root for the full list of variables.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional

from cdr_billing.errors import ConfigError

try:
    from dotenv import load_dotenv

    _HAS_DOTENV = True
except ImportError:  # pragma: no cover - dotenv is a listed dependency
    _HAS_DOTENV = False


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"environment variable {name}={raw!r} is not a valid int") from exc


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"environment variable {name}={raw!r} is not a valid float") from exc


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


@dataclass
class PipelineConfig:
    workers: int = 1
    chunk_bytes: int = 16 * 1024 * 1024  # 16 MiB per shard, before newline alignment
    output_dir: str = "./output"
    output_format: str = "parquet"  # "parquet" | "csv"
    engine: str = "python"  # "python" | "duckdb"

    dedup_strategy: str = "bloom"  # "bloom" | "exact" | "none"
    bloom_expected_items: int = 10_000_000
    bloom_false_positive_rate: float = 0.0001

    rate_deck_path: str = "./reference/rate_deck.csv"
    routing_table_path: str = "./reference/routing_table.csv"
    country_prefix_path: str = "./reference/country_prefixes.csv"

    default_currency: str = "USD"
    default_increment_sec: int = 60
    default_min_duration_sec: int = 0

    log_level: str = "INFO"
    quarantine_sample_limit: int = 1000  # cap rows written to duplicate/malformed samples

    @classmethod
    def from_env(cls, env_file: Optional[str] = None) -> "PipelineConfig":
        if _HAS_DOTENV:
            load_dotenv(env_file) if env_file else load_dotenv()

        return cls(
            workers=_env_int("WORKERS", os.cpu_count() or 1),
            chunk_bytes=_env_int("CHUNK_BYTES", 16 * 1024 * 1024),
            output_dir=os.environ.get("OUTPUT_DIR", "./output"),
            output_format=os.environ.get("OUTPUT_FORMAT", "parquet"),
            engine=os.environ.get("ENGINE", "python"),
            dedup_strategy=os.environ.get("DEDUP_STRATEGY", "bloom"),
            bloom_expected_items=_env_int("BLOOM_EXPECTED_ITEMS", 10_000_000),
            bloom_false_positive_rate=_env_float("BLOOM_FALSE_POSITIVE_RATE", 0.0001),
            rate_deck_path=os.environ.get("RATE_DECK_PATH", "./reference/rate_deck.csv"),
            routing_table_path=os.environ.get(
                "ROUTING_TABLE_PATH", "./reference/routing_table.csv"
            ),
            country_prefix_path=os.environ.get(
                "COUNTRY_PREFIX_PATH", "./reference/country_prefixes.csv"
            ),
            default_currency=os.environ.get("DEFAULT_CURRENCY", "USD"),
            default_increment_sec=_env_int("DEFAULT_INCREMENT_SEC", 60),
            default_min_duration_sec=_env_int("DEFAULT_MIN_DURATION_SEC", 0),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
            quarantine_sample_limit=_env_int("QUARANTINE_SAMPLE_LIMIT", 1000),
        )

    def validate(self) -> None:
        if self.workers < 1:
            raise ConfigError("WORKERS must be >= 1")
        if self.output_format not in ("parquet", "csv"):
            raise ConfigError("OUTPUT_FORMAT must be 'parquet' or 'csv'")
        if self.engine not in ("python", "duckdb"):
            raise ConfigError("ENGINE must be 'python' or 'duckdb'")
        if self.dedup_strategy not in ("bloom", "exact", "none"):
            raise ConfigError("DEDUP_STRATEGY must be 'bloom', 'exact' or 'none'")
        if not (0 < self.bloom_false_positive_rate < 1):
            raise ConfigError("BLOOM_FALSE_POSITIVE_RATE must be in (0, 1)")
