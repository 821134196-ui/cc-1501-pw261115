#!/usr/bin/env python3
"""Run one scenario: static | dynamic | kill | zombie."""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from colq import harness


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", required=True)
    p.add_argument("--runs", required=True)
    p.add_argument("--mode", required=True,
                   choices=["static", "dynamic", "kill", "zombie"])
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--io-latency-ms", type=float, default=12.0)
    p.add_argument("--kill-at", type=float, default=0.8)
    p.add_argument("--bump-parallelism", nargs=2, type=float,
                   metavar=("AT_S", "N"), default=None,
                   help="change target parallelism mid-run (dynamic modes)")
    args = p.parse_args()

    bump = tuple(args.bump_parallelism) if args.bump_parallelism else None
    m = harness.run_scenario(args.data, args.runs, args.mode,
                             n_workers=args.workers,
                             io_latency_ms=args.io_latency_ms,
                             kill_at_s=args.kill_at,
                             bump_parallelism_at=bump)
    print(json.dumps(m, indent=2, default=str))
    if m["validation"] != "PASS":
        sys.exit(1)


if __name__ == "__main__":
    main()
