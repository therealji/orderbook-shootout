#!/usr/bin/env python3
"""Run the --rate-curve benchmark on all three implementations and plot
latency vs. achieved throughput (saturation curve).

The benchmark in each port sweeps a list of target submission rates from
1M to 200M orders/sec. At each target rate, it:

1. Paces submissions across `hardware_concurrency()/2` threads using
   per-batch deadline scheduling (256-order bursts spaced to hit the
   target).
2. Records end-to-end latency (submit_order call -> trade callback) for
   every taker order whose match generates a trade.
3. Emits one CSV line per rate point:
   target_rate, actual_throughput, trades, avg_lat_ns, p50_lat_ns,
   p99_lat_ns, max_lat_ns, sample_count

This script collects those CSVs (one per language), plots three figures
in one PNG: actual throughput vs target (showing the saturation cliff),
P50 latency vs throughput, and P99 latency vs throughput.

A single pass is noisy: on a desktop machine saturated throughput can move by
tens of percent from one pass to the next. Use --passes N to run every port N
times (interleaved, so drift in machine load hits all ports alike). Each pass
is kept in results/rate_curve_passes/, and results/<port>_rate_curve.csv then
holds the per-target MEDIAN across passes.

Usage:
  pip install -r scripts/requirements.txt       # or: apt install python3-matplotlib
  python3 scripts/latency_curve.py              # one pass + plot
  python3 scripts/latency_curve.py --passes 5   # five passes, medians + plot
  python3 scripts/latency_curve.py --passes 5 --threads 8
  python3 scripts/latency_curve.py --plot-only  # re-plot saved CSVs
"""

import argparse
import csv
import os
import statistics
import subprocess
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
RESULTS.mkdir(exist_ok=True)
PASSES_DIR = RESULTS / "rate_curve_passes"

# Targets at or above this are past every port's saturation point; targets at
# or below LOW_LOAD_MAX are comfortably below it.
SATURATED_MIN = 40_000_000
LOW_LOAD_MAX = 10_000_000

PORTS = {
    "cpp": {
        "label": "C++",
        "binary": ROOT / "order-matching-engine-cpp" / "build" / "src" / "benchmark",
        "color": "#1f77b4",
        "marker": "o",
    },
    "rust": {
        "label": "Rust",
        "binary": ROOT
        / "order-matching-engine-rust"
        / "target"
        / "release"
        / "benchmark",
        "color": "#ff7f0e",
        "marker": "s",
    },
    "go": {
        "label": "Go",
        "binary": ROOT / "order-matching-engine-go" / "bin" / "benchmark",
        "color": "#2ca02c",
        "marker": "^",
    },
}

NUMERIC_COLS = (
    "target_rate",
    "actual_throughput",
    "trades",
    "avg_lat_ns",
    "p50_lat_ns",
    "p99_lat_ns",
    "max_lat_ns",
    "sample_count",
)


def run_rate_curve(name: str, binary: Path, csv_path: Path, threads=None) -> Path:
    if not binary.exists() or not os.access(binary, os.X_OK):
        print(f"ERROR: {name} binary not found at {binary}", file=sys.stderr)
        print("  Build it first (see the README in that port's directory).",
              file=sys.stderr)
        sys.exit(2)

    cmd = [str(binary), "--rate-curve"]
    if threads:
        cmd += ["--threads", str(threads)]
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=600,
    )
    if result.returncode != 0:
        print(f"ERROR: {name} benchmark failed.", file=sys.stderr)
        print(result.stderr[-2000:], file=sys.stderr)
        sys.exit(1)

    csv_path.write_text(result.stdout)
    return csv_path


def pass_files(name: str):
    return sorted(PASSES_DIR.glob(f"{name}_pass*.csv"))


def write_median_csv(name: str, passes) -> Path:
    """Collapse several passes into one CSV: per target rate, the median of
    each column across passes."""
    by_target = {}
    for rows in passes:
        for r in rows:
            by_target.setdefault(r["target_rate"], []).append(r)
    out = RESULTS / f"{name}_rate_curve.csv"
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(NUMERIC_COLS)
        for target in sorted(by_target):
            rows = by_target[target]
            w.writerow(
                [int(statistics.median(r[c] for r in rows)) for c in NUMERIC_COLS]
            )
    return out


def parse_csv(path: Path):
    rows = []
    with path.open() as f:
        reader = csv.DictReader(f)
        for row in reader:
            parsed = {}
            for col in NUMERIC_COLS:
                v = row.get(col, "0")
                try:
                    parsed[col] = float(v)
                except (TypeError, ValueError):
                    parsed[col] = 0.0
            rows.append(parsed)
    return rows


def plot(data, output: Path, passes=None):
    passes = passes or {}
    n_passes = max((len(v) for v in passes.values()), default=1)
    fig, axes = plt.subplots(3, 1, figsize=(12, 14))
    ax_tput, ax_p50, ax_p99 = axes

    # --- Subplot 1: actual throughput vs target rate ---
    for name, meta in PORTS.items():
        rows = data[name]
        targets = [r["target_rate"] for r in rows]
        actuals = [r["actual_throughput"] for r in rows]
        # Shade the min-max range across passes, when there is more than one.
        if len(passes.get(name, [])) > 1:
            spread = {}
            for prows in passes[name]:
                for r in prows:
                    spread.setdefault(r["target_rate"], []).append(
                        r["actual_throughput"]
                    )
            ax_tput.fill_between(
                targets,
                [min(spread[t]) for t in targets],
                [max(spread[t]) for t in targets],
                color=meta["color"],
                alpha=0.15,
                linewidth=0,
            )
        ax_tput.plot(
            targets,
            actuals,
            marker=meta["marker"],
            color=meta["color"],
            label=meta["label"],
            linewidth=2,
            markersize=7,
        )
    # y=x reference (perfect tracking)
    if any(data.values()):
        all_targets = sorted(
            {r["target_rate"] for rows in data.values() for r in rows}
        )
        ax_tput.plot(
            all_targets,
            all_targets,
            "--",
            color="gray",
            alpha=0.5,
            label="y = x (perfect tracking)",
        )
    ax_tput.set_xlabel("Target submission rate (orders/sec)")
    ax_tput.set_ylabel("Actual throughput (orders/sec)")
    ax_tput.set_title(
        "Throughput saturation — actual vs target submission rate\n"
        "(curve flattens when engine cannot keep up)"
        + (
            f"; line = median of {n_passes} passes, band = min–max"
            if n_passes > 1
            else ""
        )
    )

    # --- Subplot 2: P50 latency vs actual throughput ---
    for name, meta in PORTS.items():
        rows = data[name]
        xs = [r["actual_throughput"] for r in rows]
        p50 = [r["p50_lat_ns"] / 1000.0 for r in rows]  # ns -> µs
        ax_p50.plot(
            xs,
            p50,
            marker=meta["marker"],
            color=meta["color"],
            label=meta["label"],
            linewidth=2,
            markersize=7,
        )
    ax_p50.set_xlabel("Achieved throughput (orders/sec)")
    ax_p50.set_ylabel("P50 latency (µs)")
    ax_p50.set_title("P50 end-to-end latency vs achieved throughput")

    # --- Subplot 3: P99 latency vs actual throughput ---
    for name, meta in PORTS.items():
        rows = data[name]
        xs = [r["actual_throughput"] for r in rows]
        p99 = [r["p99_lat_ns"] / 1000.0 for r in rows]
        ax_p99.plot(
            xs,
            p99,
            marker=meta["marker"],
            color=meta["color"],
            label=meta["label"],
            linewidth=2,
            markersize=7,
        )
    ax_p99.set_xlabel("Achieved throughput (orders/sec)")
    ax_p99.set_ylabel("P99 latency (µs)")
    ax_p99.set_title("P99 end-to-end latency vs achieved throughput")

    # Common formatting
    def fmt_m(x, _):
        if x >= 1e6:
            return f"{x/1e6:.0f}M"
        if x >= 1e3:
            return f"{x/1e3:.0f}K"
        return f"{x:.0f}"

    for ax in axes:
        ax.grid(True, which="both", alpha=0.3)
        ax.legend(loc="best")
        ax.xaxis.set_major_formatter(mticker.FuncFormatter(fmt_m))
        ax.set_xscale("log")

    ax_tput.yaxis.set_major_formatter(mticker.FuncFormatter(fmt_m))
    ax_p50.set_yscale("log")
    ax_p99.set_yscale("log")

    fig.suptitle(
        "Order matching engine — latency vs saturation\n"
        "C++ / Rust / Go ports, end-to-end latency under rate-controlled load",
        fontsize=14,
        fontweight="bold",
    )
    plt.tight_layout(rect=(0, 0, 1, 0.96))
    plt.savefig(output, dpi=150)
    print(f"\nPlot saved to {output}")


def summarize(name: str, rows_by_pass):
    """Saturated throughput and latency, and low-load latency, for one port.
    Every (pass, target) point in the relevant range counts as one sample."""
    sat = [r for rows in rows_by_pass for r in rows
           if r["target_rate"] >= SATURATED_MIN]
    low = [r for rows in rows_by_pass for r in rows
           if r["target_rate"] <= LOW_LOAD_MAX]
    tput = [r["actual_throughput"] / 1e6 for r in sat]
    med = statistics.median
    return {
        "tput_med": med(tput), "tput_min": min(tput), "tput_max": max(tput),
        "sat_p50_ms": med(r["p50_lat_ns"] for r in sat) / 1e6,
        "sat_p99_ms": med(r["p99_lat_ns"] for r in sat) / 1e6,
        "low_p50_us": med(r["p50_lat_ns"] for r in low) / 1e3,
        "low_p99_ms": med(r["p99_lat_ns"] for r in low) / 1e6,
    }


def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument(
        "--plot-only",
        action="store_true",
        help="Skip benchmark runs; just re-plot from saved CSVs in results/",
    )
    ap.add_argument(
        "--passes",
        type=int,
        default=1,
        help="Run every port this many times (interleaved) and report medians",
    )
    ap.add_argument(
        "--threads",
        type=int,
        default=None,
        help="Producer threads (= worker shards) per port, passed through to "
        "each benchmark. Default: half the logical CPUs.",
    )
    for name, meta in PORTS.items():
        ap.add_argument(
            f"--{name}-bin",
            type=Path,
            default=meta["binary"],
            help=f"{meta['label']} benchmark binary (default: %(default)s)",
        )
    args = ap.parse_args()
    if args.passes < 1:
        ap.error("--passes must be at least 1")

    if not args.plot_only:
        PASSES_DIR.mkdir(exist_ok=True)
        for old in PASSES_DIR.glob("*_pass*.csv"):
            old.unlink()
        for k in range(1, args.passes + 1):
            for name in PORTS:
                binary = getattr(args, f"{name}_bin")
                print(f"[pass {k}/{args.passes}] {PORTS[name]['label']} ...",
                      flush=True)
                run_rate_curve(name, binary, PASSES_DIR / f"{name}_pass{k}.csv",
                               args.threads)

    data, passes = {}, {}
    for name in PORTS:
        files = pass_files(name)
        if files:
            passes[name] = [parse_csv(f) for f in files]
            if not args.plot_only:
                write_median_csv(name, passes[name])
        csv_path = RESULTS / f"{name}_rate_curve.csv"
        if not csv_path.exists():
            print(f"ERROR: {csv_path} not found; run without --plot-only first")
            sys.exit(2)
        data[name] = parse_csv(csv_path)
        if name not in passes:
            passes[name] = [data[name]]
        print(f"  [{name}] {len(data[name])} rate points, "
              f"{len(passes[name])} pass(es)")

    plot(data, RESULTS / "latency_vs_saturation.png", passes)

    print("\nSummary. Saturated = targets >= 40 M/s, low load = targets <= 10 M/s;")
    print("every (pass, target) point in range is one sample.")
    print(f"  {'port':<5} {'saturated throughput, M/s':>28}  "
          f"{'saturated':>19}  {'low load':>19}")
    print(f"  {'':<5} {'median (min - max)':>28}  "
          f"{'p50 ms / p99 ms':>19}  {'p50 us / p99 ms':>19}")
    trades = {}
    for name in PORTS:
        st = summarize(name, passes[name])
        trades[name] = [int(r["trades"]) for r in data[name]]
        print(
            f"  {PORTS[name]['label']:<5} "
            f"{st['tput_med']:>10.1f} ({st['tput_min']:.1f} - {st['tput_max']:.1f})"
            f"{'':>4}  {st['sat_p50_ms']:>8.1f} / {st['sat_p99_ms']:<8.1f}"
            f"  {st['low_p50_us']:>8.1f} / {st['low_p99_ms']:<8.1f}"
        )
    if len({tuple(v) for v in trades.values()}) == 1:
        print("  Trade counts are identical across the three ports.")
    else:
        print("  WARNING: trade counts differ between ports — the engines did "
              "not do the same work.")


if __name__ == "__main__":
    main()
