#!/usr/bin/env python3
"""Full demo: generate skewed data, run all scenarios, compare.

The comparison isolates the benefit of runtime re-splitting:
  * static  vs dynamic -> makespan and load balance
  * dynamic vs kill    -- fault recovery costs only the uncommitted sliver
  * zombie             -- fencing keeps a revived worker from double-committing
"""

import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

DATA = os.path.join(ROOT, "data")
RUNS = os.path.join(ROOT, "runs")


def ensure_data():
    if os.path.exists(os.path.join(DATA, "stats.json")):
        return
    print("== generating data (actual skew opposite to saved stats) ==")
    subprocess.run([sys.executable, os.path.join(ROOT, "scripts",
                                                 "gen_data.py"),
                    "--out", DATA], check=True)


def main():
    from colq import harness

    ensure_data()
    print("== computing ground truth (independent full scan) ==")
    gt = harness.compute_ground_truth(DATA)
    print(f"   total matched rows: {gt['matched_total']}")

    scenarios = [
        ("static", {}),
        ("dynamic", {}),
        ("kill", {}),
        ("zombie", {}),
    ]
    results = {}
    for mode, kw in scenarios:
        print(f"\n== scenario: {mode} ==")
        results[mode] = harness.run_scenario(DATA, RUNS, mode, **kw)
        m = results[mode]
        print(f"   makespan {m['makespan_s']}s | matched {m['matched_rows']}"
              f" | committed {m['committed_rows']} | wasted {m['wasted_rows']}"
              f" | validation {m['validation']}")
        for f_ in m["failures"]:
            print(f"   FAILURE: {f_}")

    print("\n== comparison ==")
    hdr = (f"{'scenario':<9} {'makespan_s':>10} {'matched':>8} "
           f"{'committed':>10} {'wasted':>8} {'read_MB':>8} "
           f"{'max/avg load':>12} {'splits':>6} {'recover':>7} {'valid':>6}")
    print(hdr)
    for mode, m in results.items():
        loads = [w["rows"] for w in m["per_worker"].values()] or [0]
        ratio = (max(loads) / (sum(loads) / len(loads))) if loads else 0
        print(f"{mode:<9} {m['makespan_s']:>10} {m['matched_rows']:>8} "
              f"{m['committed_rows']:>10} {m['wasted_rows']:>8} "
              f"{m['committed_bytes']/1e6:>8.1f} {ratio:>12.2f} "
              f"{m['events'].get('split',0)+m['events'].get('resplit',0):>6} "
              f"{m['events'].get('recover',0):>7} {m['validation']:>6}")

    ok = all(m["validation"] == "PASS" for m in results.values())
    print(f"\noverall: {'ALL PASS' if ok else 'FAILURES PRESENT'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
