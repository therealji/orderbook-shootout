#!/usr/bin/env python3
"""Run all verification tests for the C++, Rust, and Go ports.

For each implementation:
- Run the language-native unit-test suite
- Run the benchmark binary in --verify mode (100k buy + 100k sell at same
  price; expects exactly 100,000 trades and 100,000 volume)

If any binary is missing, the script prints the build command and exits
with a non-zero status.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CPP_DIR = ROOT / "order-matching-engine-cpp"
RUST_DIR = ROOT / "order-matching-engine-rust"
GO_DIR = ROOT / "order-matching-engine-go"

CPP_BENCH = CPP_DIR / "build" / "src" / "benchmark"
CPP_UNIT = CPP_DIR / "build" / "tests" / "unit_tests"
RUST_BENCH = RUST_DIR / "target" / "release" / "benchmark"
GO_BENCH = GO_DIR / "bin" / "benchmark"


def have(p: Path) -> bool:
    return p.exists() and os.access(p, os.X_OK)


def require_tool(name: str) -> bool:
    return shutil.which(name) is not None


def run(label: str, cmd, cwd=None, timeout=180):
    print(f"\n=== {label} ===")
    printable = " ".join(str(c) for c in cmd)
    print(f"$ {printable}")
    try:
        result = subprocess.run(
            cmd,
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        print(f"  TIMEOUT after {timeout}s")
        return False
    except FileNotFoundError as e:
        print(f"  ERROR: {e}")
        return False

    ok = result.returncode == 0
    # Show last 30 lines of stdout for context
    tail = "\n".join(result.stdout.strip().splitlines()[-30:])
    if tail:
        print(tail)
    if not ok:
        err_tail = "\n".join(result.stderr.strip().splitlines()[-20:])
        if err_tail:
            print("--- stderr ---")
            print(err_tail)
    print(f"  -> {'PASS' if ok else 'FAIL'} (exit {result.returncode})")
    return ok


def check_prereqs():
    missing = []
    if not have(CPP_UNIT):
        missing.append(
            f"  C++ unit tests not built. Run:\n"
            f"    cd {CPP_DIR} && mkdir -p build && cd build && cmake .. && make -j"
        )
    if not have(CPP_BENCH):
        missing.append(
            f"  C++ benchmark not built. Same build command as unit tests."
        )
    if not have(RUST_BENCH):
        missing.append(
            f"  Rust benchmark not built. Run:\n"
            f"    cd {RUST_DIR} && cargo build --release"
        )
    if not have(GO_BENCH):
        missing.append(
            f"  Go benchmark not built. Run:\n"
            f"    cd {GO_DIR} && go build -o bin/benchmark ./cmd/benchmark"
        )
    if not require_tool("cargo"):
        missing.append("  cargo not on PATH; cannot run Rust unit tests.")
    if not require_tool("go"):
        missing.append("  go not on PATH; cannot run Go unit tests.")
    if missing:
        print("Missing prerequisites:")
        for m in missing:
            print(m)
        sys.exit(2)


def main():
    check_prereqs()

    results = []

    # ----- C++ -----
    results.append(("C++ unit tests", run("C++ unit tests", [str(CPP_UNIT)])))
    results.append(("C++ --verify", run("C++ --verify", [str(CPP_BENCH), "--verify"])))

    # ----- Rust -----
    results.append(
        (
            "Rust unit tests",
            run(
                "Rust unit tests",
                ["cargo", "test", "--release", "--quiet"],
                cwd=RUST_DIR,
                timeout=300,
            ),
        )
    )
    results.append(("Rust --verify", run("Rust --verify", [str(RUST_BENCH), "--verify"])))

    # ----- Go -----
    results.append(
        (
            "Go unit tests",
            run(
                "Go unit tests",
                ["go", "test", "-count=1", "./internal/matchingengine"],
                cwd=GO_DIR,
                timeout=120,
            ),
        )
    )
    results.append(("Go --verify", run("Go --verify", [str(GO_BENCH), "--verify"])))

    # Summary
    print("\n" + "=" * 60)
    print("VERIFICATION SUMMARY")
    print("=" * 60)
    width = max(len(name) for name, _ in results)
    pass_count = 0
    for name, ok in results:
        status = "PASS" if ok else "FAIL"
        marker = " " if ok else "!"
        print(f"  {marker} [{status}] {name.ljust(width)}")
        pass_count += 1 if ok else 0
    print(f"\n{pass_count} of {len(results)} suites passed.")

    sys.exit(0 if pass_count == len(results) else 1)


if __name__ == "__main__":
    main()
