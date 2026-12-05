#!/usr/bin/env python3
"""Compare the four C++ design checkpoints on the saturation curve.

This script only plots saved CSVs; it does not run any benchmark. The four
inputs come from the checkpoint builds described in
order-matching-engine-cpp/backups/ROLLBACK.md, each run with --rate-curve.
All four use the same (pre-order-semantics) benchmark harness, so they are
comparable with each other — but only when recorded in the same session on
the same machine. They are not comparable with the current engines' curves,
which carry the later order semantics; those are plotted by latency_curve.py.

Reads:
  results/cpp_rate_curve_monotonic.csv
  results/cpp_rate_curve_pool_lazydelete.csv
  results/cpp_rate_curve_freelist.csv
  results/cpp_rate_curve_hashmap.csv

Writes:
  results/cpp_pool_vs_monotonic.png
"""

import csv
from pathlib import Path

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"

VARIANTS = [
    ("C++ monotonic (vec idx, lazy-delete)",        "cpp_rate_curve_monotonic.csv",        "#1f77b4", "o", "-"),
    ("C++ pool (vec idx, lazy-delete)",             "cpp_rate_curve_pool_lazydelete.csv",  "#9467bd", "s", "-"),
    ("C++ pool + free-list (vec idx, eager rm)",    "cpp_rate_curve_freelist.csv",         "#d62728", "D", "-"),
    ("C++ pool + free-list + hash map (eager rm)",  "cpp_rate_curve_hashmap.csv",          "#8c564b", "P", "-"),
]

NUMERIC = (
    "target_rate", "actual_throughput", "trades",
    "avg_lat_ns", "p50_lat_ns", "p99_lat_ns", "max_lat_ns", "sample_count",
)


def parse(path: Path):
    rows = []
    with path.open() as f:
        for row in csv.DictReader(f):
            rows.append({k: float(row[k]) for k in NUMERIC})
    return rows


def fmt_m(x, _):
    if x >= 1e6:
        return f"{x/1e6:.0f}M"
    if x >= 1e3:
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

    fig, axes = plt.subplots(3, 1, figsize=(12, 14))
    ax_tput, ax_p50, ax_p99 = axes

    for label, rows, color, marker, ls in data:
        targets = [r["target_rate"] for r in rows]
        actuals = [r["actual_throughput"] for r in rows]
        p50 = [r["p50_lat_ns"] / 1000 for r in rows]
        p99 = [r["p99_lat_ns"] / 1000 for r in rows]
        ax_tput.plot(targets, actuals, marker=marker, color=color,
                     label=label, linestyle=ls, linewidth=2, markersize=8)
        ax_p50.plot(actuals, p50, marker=marker, color=color,
                    label=label, linestyle=ls, linewidth=2, markersize=8)
        ax_p99.plot(actuals, p99, marker=marker, color=color,
                    label=label, linestyle=ls, linewidth=2, markersize=8)

    # y=x reference on throughput panel
    if data:
        all_targets = sorted({r["target_rate"] for _, rows, *_ in data for r in rows})
        ax_tput.plot(all_targets, all_targets, ":",
                     color="gray", alpha=0.6, label="y = x (perfect tracking)")

    ax_tput.set_title("Throughput saturation — actual vs target submission rate")
    ax_tput.set_xlabel("Target submission rate (orders/sec)")
    ax_tput.set_ylabel("Actual throughput (orders/sec)")

    ax_p50.set_title("P50 end-to-end latency vs achieved throughput")
    ax_p50.set_xlabel("Achieved throughput (orders/sec)")
    ax_p50.set_ylabel("P50 latency (µs)")

    ax_p99.set_title("P99 end-to-end latency vs achieved throughput")
    ax_p99.set_xlabel("Achieved throughput (orders/sec)")
    ax_p99.set_ylabel("P99 latency (µs)")

    for ax in axes:
        ax.grid(True, which="both", alpha=0.3)
        ax.legend(loc="best", fontsize=10)
        ax.xaxis.set_major_formatter(mticker.FuncFormatter(fmt_m))
        ax.set_xscale("log")

    ax_tput.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_m))
    ax_p50.set_yscale("log")
    ax_p99.set_yscale("log")

    fig.suptitle(
        "C++ matching engine — four design iterations\n"
        "monotonic → pool resource → + free-list overlay → + hash-map idToLocation",
        fontsize=13, fontweight="bold",
    )
    plt.tight_layout(rect=(0, 0, 1, 0.96))
    out = RESULTS / "cpp_pool_vs_monotonic.png"
    plt.savefig(out, dpi=150)
    print(f"Plot saved to {out}\n")

    # Per-rate side-by-side table for the C++ variants
    def by_key(needle):
        for label, rows, *_ in data:
            if needle in label:
                return {r["target_rate"]: r for r in rows}
        return {}
    mono = by_key("monotonic")
    pool = by_key("pool (vec")
    flst = by_key("free-list (vec")
    hmap = by_key("hash map")

    print("Per-rate C++ comparison (P99 latency, µs):")
    print(f"  {'target':>10}  {'monotonic':>10}  {'pool':>10}  {'free-list':>10}"
          f"  {'hashmap':>10}  {'hm vs mono':>10}")
    for rate in sorted(mono.keys()):
        m_p99 = mono.get(rate, {}).get("p99_lat_ns", 0) / 1000
        p_p99 = pool.get(rate, {}).get("p99_lat_ns", 0) / 1000
        f_p99 = flst.get(rate, {}).get("p99_lat_ns", 0) / 1000
        h_p99 = hmap.get(rate, {}).get("p99_lat_ns", 0) / 1000
        delta = (h_p99 - m_p99) / m_p99 * 100 if m_p99 else 0
        print(f"  {rate/1e6:>9.0f}M  {m_p99:>10.1f}  {p_p99:>10.1f}  "
              f"{f_p99:>10.1f}  {h_p99:>10.1f}  {delta:>+9.1f}%")


if __name__ == "__main__":
    main()
