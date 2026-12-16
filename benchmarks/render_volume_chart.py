#!/usr/bin/env python3
"""Render ``assets/benchmarks-volume.svg`` from measured comparison results.

Reads the JSON written by ``benchmarks/run_engine_comparison.py`` and draws a
two-panel SVG chart using only the Python standard library:

* Left panel: end-to-end Python pipeline throughput vs input volume for each
  measured worker count.
* Right panel: DuckDB post-processing throughput vs the same input volume
  (aggregation and cross-shard dedup verification over the already-rated
  Parquet output -- a different, smaller amount of work than the full pipeline).

Usage::

    python benchmarks/render_volume_chart.py \
        --input-json benchmarks/results/engine-comparison-<timestamp>.json \
        --output assets/benchmarks-volume.svg
"""
from __future__ import annotations

import argparse
import json
import math
import os
from xml.sax.saxutils import escape

PIPELINE_COLORS = ["#38bdf8", "#a78bfa", "#34d399", "#f97316"]
DUCKDB_COLORS = ["#fbbf24", "#f472b6"]

BG = "#0b1f33"
PANEL_BG = "#0f2940"
GRID = "#1e3a52"
TEXT = "#e2e8f0"
MUTED = "#94a3b8"
AXIS = "#475569"


def _fmt_rate(value: float) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:.1f}M"
    if value >= 1_000:
        return f"{value / 1_000:.0f}k"
    return f"{value:.0f}"


def _fmt_volume(value: int) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:g}M"
    if value >= 1_000:
        return f"{value / 1_000:g}k"
    return str(value)


def _nice_max(value: float) -> float:
    if value <= 0:
        return 1.0
    exponent = math.floor(math.log10(value))
    fraction = value / (10 ** exponent)
    for step in (1.0, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0):
        if fraction <= step:
            return step * (10 ** exponent)
    return 10 ** (exponent + 1)


class Panel:
    def __init__(self, x, y, width, height, title, subtitle, x_values, y_max):
        self.x = x
        self.y = y
        self.width = width
        self.height = height
        self.title = title
        self.subtitle = subtitle
        self.x_values = x_values
        self.y_max = _nice_max(y_max * 1.08)
        self.parts = []

    def sx(self, value: float) -> float:
        lo, hi = self.x_values[0], self.x_values[-1]
        if hi == lo:
            return self.x + self.width / 2
        return self.x + (value - lo) / (hi - lo) * self.width

    def sy(self, value: float) -> float:
        return self.y + self.height - (value / self.y_max) * self.height

    def draw_base(self):
        p = self.parts
        p.append(
            f'<rect x="{self.x - 12}" y="{self.y - 58}" width="{self.width + 24}" '
            f'height="{self.height + 160}" rx="10" fill="{PANEL_BG}" stroke="{GRID}"/>'
        )
        p.append(
            f'<text x="{self.x}" y="{self.y - 32}" fill="{TEXT}" font-size="17" '
            f'font-weight="600">{escape(self.title)}</text>'
        )
        p.append(
            f'<text x="{self.x}" y="{self.y - 12}" fill="{MUTED}" font-size="11.5">'
            f'{escape(self.subtitle)}</text>'
        )
        # horizontal grid + y labels
        for i in range(5):
            value = self.y_max * i / 4
            yy = self.sy(value)
            p.append(
                f'<line x1="{self.x}" y1="{yy:.1f}" x2="{self.x + self.width}" '
                f'y2="{yy:.1f}" stroke="{GRID}" stroke-width="1"/>'
            )
            p.append(
                f'<text x="{self.x - 8}" y="{yy + 4:.1f}" fill="{MUTED}" font-size="11" '
                f'text-anchor="end">{_fmt_rate(value)}</text>'
            )
        p.append(
            f'<line x1="{self.x}" y1="{self.y + self.height}" '
            f'x2="{self.x + self.width}" y2="{self.y + self.height}" '
            f'stroke="{AXIS}" stroke-width="1.5"/>'
        )
        for value in self.x_values:
            xx = self.sx(value)
            p.append(
                f'<line x1="{xx:.1f}" y1="{self.y + self.height}" x2="{xx:.1f}" '
                f'y2="{self.y + self.height + 5}" stroke="{AXIS}" stroke-width="1.5"/>'
            )
            p.append(
                f'<text x="{xx:.1f}" y="{self.y + self.height + 20}" fill="{MUTED}" '
                f'font-size="11" text-anchor="middle">{_fmt_volume(value)}</text>'
            )
        p.append(
            f'<text x="{self.x + self.width / 2}" y="{self.y + self.height + 40}" '
            f'fill="{MUTED}" font-size="12" text-anchor="middle">'
            f'Input records (millions = M, thousands = k)</text>'
        )
        p.append(
            f'<text x="{self.x - 52}" y="{self.y + self.height / 2}" fill="{MUTED}" '
            f'font-size="12" text-anchor="middle" '
            f'transform="rotate(-90 {self.x - 52} {self.y + self.height / 2})">'
            f'Rows per second</text>'
        )

    def draw_series(self, points, color):
        p = self.parts
        coords = " ".join(f"{self.sx(x):.1f},{self.sy(y):.1f}" for x, y in points)
        p.append(
            f'<polyline points="{coords}" fill="none" stroke="{color}" '
            f'stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round"/>'
        )
        for x, y in points:
            p.append(
                f'<circle cx="{self.sx(x):.1f}" cy="{self.sy(y):.1f}" r="4" '
                f'fill="{BG}" stroke="{color}" stroke-width="2.5"/>'
            )
            p.append(
                f'<text x="{self.sx(x):.1f}" y="{self.sy(y) - 9:.1f}" fill="{color}" '
                f'font-size="10.5" text-anchor="middle">{_fmt_rate(y)}</text>'
            )

    def draw_legend(self, entries, columns=1):
        p = self.parts
        base_y = self.y + self.height + 72
        for i, (label, color) in enumerate(entries):
            col = i % columns
            row = i // columns
            lx = self.x + col * (self.width / columns)
            ly = base_y + row * 18
            p.append(
                f'<line x1="{lx}" y1="{ly - 4}" x2="{lx + 18}" y2="{ly - 4}" '
                f'stroke="{color}" stroke-width="3" stroke-linecap="round"/>'
            )
            p.append(
                f'<circle cx="{lx + 9}" cy="{ly - 4}" r="3" fill="{BG}" '
                f'stroke="{color}" stroke-width="2"/>'
            )
            p.append(
                f'<text x="{lx + 26}" y="{ly}" fill="{TEXT}" font-size="12">'
                f'{escape(label)}</text>'
            )


def render(data: dict) -> str:
    volumes = sorted(data["volumes"], key=lambda v: v["record_count"])
    x_values = [v["record_count"] for v in volumes]
    hw = data["hardware"]

    width, height = 1120, 690
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img" '
        f'aria-label="CDR Billing performance vs data volume">',
        f'<rect width="{width}" height="{height}" fill="{BG}"/>',
        f'<text x="56" y="44" fill="{TEXT}" font-size="24" font-weight="700">'
        f'CDR Billing &#8212; throughput vs data volume</text>',
        f'<text x="56" y="68" fill="{MUTED}" font-size="12.5">'
        f'Measured {escape(data["timestamp"])} on {escape(str(hw["cpu_count"]))} logical CPUs '
        f'({escape(hw["platform"])}), Python {escape(hw["python_version"])}, '
        f'DuckDB {escape(str(data.get("duckdb_version", "?")))}.</text>',
        f'<text x="56" y="86" fill="{MUTED}" font-size="12.5">'
        f'DuckDB points are the median of {data.get("duckdb_repeats", "?")} timed runs after a '
        f'warm-up; pipeline points are single timed runs.</text>',
    ]

    # Left panel: end-to-end pipeline throughput per worker count
    worker_counts = sorted({r["workers"] for v in volumes for r in v["pipeline"]})
    pipeline_max = max(
        r["rows_per_sec"] for v in volumes for r in v["pipeline"]
    )
    left = Panel(86, 160, 448, 320,
                 "Full Python pipeline (multiprocessing)",
                 "Parse, dedup, rate, route, aggregate and write Parquet",
                 x_values, pipeline_max)
    left.draw_base()
    for i, workers in enumerate(worker_counts):
        points = []
        for v in volumes:
            for r in v["pipeline"]:
                if r["workers"] == workers:
                    points.append((v["record_count"], r["rows_per_sec"]))
        if points:
            left.draw_series(points, PIPELINE_COLORS[i % len(PIPELINE_COLORS)])
    left.draw_legend(
        [(f"{w} worker process(es)", PIPELINE_COLORS[i % len(PIPELINE_COLORS)])
         for i, w in enumerate(worker_counts)],
        columns=2,
    )
    parts.extend(left.parts)

    # Right panel: DuckDB post-processing throughput
    duck_series = {}
    for v in volumes:
        d = v.get("duckdb")
        if not d or d.get("available") is False:
            continue
        duck_series.setdefault("aggregate", []).append(
            (v["record_count"], d["aggregate"]["rows_per_sec"])
        )
        duck_series.setdefault("dedup_verify", []).append(
            (v["record_count"], d["dedup_verify"]["rows_per_sec"])
        )
    duck_max = max(
        (y for points in duck_series.values() for _, y in points), default=1.0
    )
    right = Panel(646, 160, 448, 320,
                  "DuckDB post-processing (SQL over Parquet)",
                  "Already-rated Parquet only; excludes parsing and rating",
                  x_values, duck_max)
    right.draw_base()
    labels = {"aggregate": "aggregate_duckdb (GROUP BY)",
              "dedup_verify": "dedup_verify (window function)"}
    for i, key in enumerate(["aggregate", "dedup_verify"]):
        if duck_series.get(key):
            right.draw_series(duck_series[key], DUCKDB_COLORS[i])
    right.draw_legend(
        [(labels[k], DUCKDB_COLORS[i]) for i, k in enumerate(["aggregate", "dedup_verify"])
         if duck_series.get(k)],
        columns=1,
    )
    parts.extend(right.parts)

    parts.append(
        f'<text x="56" y="{height - 54}" fill="{MUTED}" font-size="11">'
        f'DuckDB reads Parquet written by the pipeline; its rows/sec is not directly comparable '
        f'to the end-to-end pipeline rows/sec (different work per row).</text>'
    )
    parts.append(
        f'<text x="56" y="{height - 36}" fill="{MUTED}" font-size="11">'
        f'Data: benchmarks/results/&#42;.json. Reproduce: '
        f'python benchmarks/run_engine_comparison.py, '
        f'then benchmarks/render_volume_chart.py.</text>'
    )
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input-json", required=True)
    parser.add_argument("--output", default=os.path.join(
        os.path.dirname(__file__), "..", "assets", "benchmarks-volume.svg"))
    args = parser.parse_args()

    with open(args.input_json, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    svg = render(data)
    out_dir = os.path.dirname(os.path.abspath(args.output))
    os.makedirs(out_dir, exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as fh:
        fh.write(svg)
    print(f"Wrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
