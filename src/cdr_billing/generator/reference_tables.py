"""Programmatic generation of the sample rate deck / routing table /
country prefix table, consistent with ``generator.reference_data``.

Factored out of ``scripts/generate_reference_data.py`` so both the CLI
script (writes ``reference/*.csv`` for the committed sample dataset) and
the test suite (builds small, self-contained reference tables in a
tmp_path) share exactly the same logic.
"""
from __future__ import annotations

import csv
import os
import random
from typing import List

from cdr_billing.generator.reference_data import CARRIERS, DESTINATION_PREFIXES

# Illustrative base sell rate (USD/min) per prefix -- loosely correlated
# with real-world wholesale termination pricing tiers. Not a real rate
# card; see README "Known limitations".
BASE_RATE_PER_MIN = {
    "1": 0.006,
    "1212": 0.018,
    "1800": 0.012,
    "44": 0.011,
    "44207": 0.028,
    "49": 0.010,
    "33": 0.012,
    "34": 0.014,
    "39": 0.013,
    "48": 0.016,
    "380": 0.045,
    "375": 0.052,
    "7": 0.020,
    "86": 0.018,
    "91": 0.017,
    "234": 0.065,
    "254": 0.070,
    "55": 0.024,
    "52": 0.022,
    "61": 0.019,
    "81": 0.021,
    "82": 0.020,
    "971": 0.035,
}


def generate_rate_deck_rows(seed: int = 1) -> List[dict]:
    rows = []
    for prefix, _country, _weight in DESTINATION_PREFIXES:
        base_rate = BASE_RATE_PER_MIN[prefix]
        premium = len(prefix) >= 4
        rows.append(
            {
                "prefix": prefix,
                "carrier": "*",
                "rate_per_min": f"{base_rate:.6f}",
                "increment_sec": 6 if premium else 60,
                "min_duration_sec": 6 if premium else 0,
                "connect_fee": "0.002" if premium else "0.000",
                "currency": "USD",
                "effective_from": "2026-01-01",
            }
        )

    overrides = [
        ("44", "CARR-001", 0.85),
        ("49", "CARR-002", 0.80),
        ("1", "CARR-003", 0.90),
    ]
    for prefix, carrier, discount in overrides:
        base_rate = BASE_RATE_PER_MIN[prefix]
        rows.append(
            {
                "prefix": prefix,
                "carrier": carrier,
                "rate_per_min": f"{base_rate * discount:.6f}",
                "increment_sec": 60,
                "min_duration_sec": 0,
                "connect_fee": "0.000",
                "currency": "USD",
                "effective_from": "2026-01-01",
            }
        )
    return rows


def generate_routing_table_rows(seed: int = 2) -> List[dict]:
    rng = random.Random(seed)
    rows = []
    for prefix, _country, _weight in DESTINATION_PREFIXES:
        base_rate = BASE_RATE_PER_MIN[prefix]
        for carrier in CARRIERS:
            cost_factor = rng.uniform(0.35, 0.75)
            cost = base_rate * cost_factor
            priority = rng.choice([1, 1, 2, 2, 2, 3])
            enabled = rng.random() > 0.03
            rows.append(
                {
                    "prefix": prefix,
                    "peer": carrier,
                    "cost_per_min": f"{cost:.6f}",
                    "priority": priority,
                    "enabled": "true" if enabled else "false",
                }
            )
    return rows


def generate_country_prefix_rows() -> List[dict]:
    return [{"prefix": prefix, "country": country} for prefix, country, _w in DESTINATION_PREFIXES]


def write_csv(path: str, rows: List[dict], fieldnames: List[str]) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_all_reference_tables(output_dir: str) -> dict:
    """Write rate_deck.csv / routing_table.csv / country_prefixes.csv into
    ``output_dir`` and return their paths -- used by both the CLI script
    and the test suite."""
    paths = {
        "rate_deck": os.path.join(output_dir, "rate_deck.csv"),
        "routing_table": os.path.join(output_dir, "routing_table.csv"),
        "country_prefixes": os.path.join(output_dir, "country_prefixes.csv"),
    }
    write_csv(
        paths["rate_deck"],
        generate_rate_deck_rows(),
        ["prefix", "carrier", "rate_per_min", "increment_sec", "min_duration_sec",
         "connect_fee", "currency", "effective_from"],
    )
    write_csv(
        paths["routing_table"],
        generate_routing_table_rows(),
        ["prefix", "peer", "cost_per_min", "priority", "enabled"],
    )
    write_csv(
        paths["country_prefixes"],
        generate_country_prefix_rows(),
        ["prefix", "country"],
    )
    return paths
