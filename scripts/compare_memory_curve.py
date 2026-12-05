#!/usr/bin/env python3
"""Plot the memory-curve benchmark: latency of a single match operation as
the number of inactive (cancelled) orders at the matched price level grows.

This is the workload that distinguishes the lazy-delete and the free-list
overlay implementations. Both pre-allocate the same way; the only difference
is whether cancelled orders are eagerly unlinked or left in place for the
matcher to walk past.

This script only plots saved CSVs; it does not run any benchmark. Produce the
inputs with each benchmark binary's --memory-curve mode (see scripts/README.md).

Reads (any that are missing are skipped):
  results/cpp_mem_curve_lazydelete.csv
  results/cpp_mem_curve_freelist.csv
  results/cpp_mem_curve_hashmap.csv
  results/rust_mem_curve.csv
  results/go_mem_curve.csv

Writes:
  results/memory_curve.png
"""

import csv
from pathlib import Path

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"

VARIANTS = [
    ("C++ checkpoint: lazy delete",              "cpp_mem_curve_lazydelete.csv", "#1f77b4", "o", "-"),
    ("C++ checkpoint: free list (vector index)", "cpp_mem_curve_freelist.csv",   "#9467bd", "s", "-"),
    ("C++ (current)",                            "cpp_mem_curve_hashmap.csv",    "#d62728", "D", "-"),
    ("Rust (current)",                           "rust_mem_curve.csv",           "#ff7f0e", "^", "--"),
    ("Go (current)",                             "go_mem_curve.csv",             "#2ca02c", "v", "--"),
]

NUMERIC = ("chaff_count", "p50_match_lat_ns", "p99_match_lat_ns",
           "max_match_lat_ns", "avg_match_lat_ns", "trials")


def parse(path: Path):
    rows = []
    with path.open() as f:
        for row in csv.DictReader(f):
            rows.append({k: float(row[k]) for k in NUMERIC})
    return rows


def fmt_k(x, _):
    if x >= 1_000_000:
        return f"{x/1e6:.0f}M"
    if x >= 1_000:
        return f"{x/1e3:.0f}K"
    return f"{x:.0f}"


def main():
    data = []
    for label, filename, color, marker, ls in VARIANTS:
        path = RESULTS / filename
        if not path.exists():
            print(f"WARN: {path} not found, skipping")
            continue
        data.append((label, parse(path), color, marker, ls))

    # Median only. Each point is the median of 30 trials, so a "P99" would
    # just be the slowest trial, and the mean is dominated by the odd trial
    # that was descheduled; neither says anything about the data structure.
    fig, ax = plt.subplots(figsize=(11, 6.5))

    for label, rows, color, marker, ls in data:
        xs = [max(1, r["chaff_count"]) for r in rows]  # log scale needs >0
        p50 = [r["p50_match_lat_ns"] / 1000.0 for r in rows]
        ax.plot(xs, p50, marker=marker, color=color, label=label,
                linestyle=ls, linewidth=2, markersize=8)

    ax.set_title(
        "Match latency vs cancelled orders at the matched level (iceberg + chaff)\n"
        "1 resting ask + N add-then-cancel pairs + 1 resting ask, then one bid "
        "fills both asks",
        fontsize=11,
    )
    ax.set_ylabel("Median submit-to-trade latency (µs)")
    ax.set_xlabel("N: orders added and cancelled between the two resting asks "
                  "(0 plotted at 1)")
    ax.grid(True, which="both", alpha=0.3)
    ax.legend(loc="upper left", fontsize=10)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(fmt_k))

    plt.tight_layout()
    out = RESULTS / "memory_curve.png"
    plt.savefig(out, dpi=150)
    print(f"Plot saved to {out}\n")

    # Print side-by-side table for all variants present
    if len(data) >= 1:
        per_variant = {label: {r["chaff_count"]: r for r in rows}
                       for label, rows, *_ in data}
        all_chaff = sorted({k for d in per_variant.values() for k in d.keys()})
        header = f"  {'chaff':>8}"
        for label in per_variant:
            short = label.replace("C++ ", "C++ ").replace(" idToLocation", "")
            short = short[:20]
            header += f"  {short:>20}"
        print(header)
        for chaff in all_chaff:
            row = f"  {int(chaff):>8}"
            for label, mp in per_variant.items():
                if chaff in mp:
                    p50 = mp[chaff]["p50_match_lat_ns"] / 1000
                    row += f"  {p50:>18.1f}µs"
                else:
                    row += f"  {'-':>20}"
            print(row)


if __name__ == "__main__":
    main()
