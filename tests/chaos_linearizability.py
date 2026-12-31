#!/usr/bin/env python3
"""CTest wrapper for TowerDB Jepsen-style chaos & linearizability qualification."""

import os
import subprocess
import sys
from pathlib import Path


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: chaos_linearizability.py <path/to/towerd>", file=sys.stderr)
        return 2
    binary = sys.argv[1]
    root = Path(__file__).resolve().parent.parent
    harness = root / "tools" / "chaos_qual.py"
    cmd = [
        sys.executable,
        "-B",
        str(harness),
        "--binary",
        binary,
        "--seed",
        "20260419",
        "--duration-scale",
        "1.0",
    ]
    return subprocess.call(cmd, env=os.environ.copy())


if __name__ == "__main__":
    raise SystemExit(main())
