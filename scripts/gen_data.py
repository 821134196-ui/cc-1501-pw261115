#!/usr/bin/env python3
"""Generate a columnar table whose ACTUAL distribution is the opposite of the
saved historical statistics.

Actual:   part-00 is the long tail (1.5M rows), part-01..15 are small (60k).
stats.json (what the planner believes): the tail is part-15, part-00 is small.

So the planner over-splits an empty partition and under-splits the real
long tail -- exactly the situation runtime re-splitting has to fix.
"""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from colq.format import ColWriter, TYPE_I64, TYPE_STR

SCHEMA = [("a", TYPE_I64), ("b", TYPE_STR), ("c", TYPE_I64)]


def gen_partition(path, part_idx, nrows, chunk=100_000):
    w = ColWriter(path, SCHEMA)
    base = part_idx * 10_000_000
    for start in range(0, nrows, chunk):
        n = min(chunk, nrows - start)
        rows = range(base + start, base + start + n)
        w.write_rows({
            "a": [g for g in rows],
            "b": [f"tag_{g % 20:02d}" for g in rows],
            "c": [g * 3 for g in rows],
        })
    w.close()
    return nrows


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--parts", type=int, default=16)
    p.add_argument("--tail-part", type=int, default=0)
    p.add_argument("--tail-rows", type=int, default=1_500_000)
    p.add_argument("--part-rows", type=int, default=60_000)
    args = p.parse_args()

    os.makedirs(args.out, exist_ok=True)
    actual = {}
    for i in range(args.parts):
        n = args.tail_rows if i == args.tail_part else args.part_rows
        name = f"part-{i:02d}"
        gen_partition(os.path.join(args.out, name + ".col"), i, n)
        actual[name] = n
        print(f"  {name}: {n} rows", flush=True)

    # Saved stats from the "previous run": the skew sits at the OPPOSITE end.
    mirror = args.parts - 1 - args.tail_part
    stats = {"partitions": {
        f"part-{i:02d}": (args.tail_rows if i == mirror else args.part_rows)
        for i in range(args.parts)}}
    with open(os.path.join(args.out, "stats.json"), "w") as f:
        json.dump(stats, f, indent=2)
    gt_cache = os.path.join(args.out, "ground_truth.json")
    if os.path.exists(gt_cache):
        os.remove(gt_cache)
    print(f"actual tail: part-{args.tail_part:02d} = {args.tail_rows};"
          f" stats claim the tail is part-{mirror:02d}")


if __name__ == "__main__":
    main()
