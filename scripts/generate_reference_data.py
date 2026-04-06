#!/usr/bin/env python3
"""Generate the sample rate deck / routing table / country prefix table
under ``reference/``, consistent with ``cdr_billing.generator.reference_data``
so that synthetic traffic and the rating/routing configuration always
agree on which carriers and destination prefixes exist.

Re-run this any time ``reference_data.py`` changes::

    python scripts/generate_reference_data.py
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from cdr_billing.generator.reference_tables import write_all_reference_tables  # noqa: E402

OUT_DIR = os.path.join(os.path.dirname(__file__), "..", "reference")


def main() -> None:
    paths = write_all_reference_tables(OUT_DIR)
    for label, path in paths.items():
        with open(path, "r", encoding="utf-8") as fh:
            n = sum(1 for _ in fh) - 1
        print(f"{label}: {n} rows -> {path}")


if __name__ == "__main__":
    main()
