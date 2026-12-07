"""Scenario harness: run one query end-to-end and validate the outcome.

Modes:
  static  -- planning from coarse stats only, no re-splitting
  dynamic -- runtime re-splitting enabled
  kill    -- dynamic + SIGKILL the busiest scan worker mid-flight
  zombie  -- dynamic + SIGSTOP a worker, let recovery fence it, then SIGCONT
             (the zombie must detect fencing and abort without committing)

Validation (all must hold):
  1. result rows == independent ground truth (count + content hash)
  2. committed segments tile every partition [0, actual_rows) exactly once
  3. every batch id was claimed by exactly one worker (no double-claim)
"""

import hashlib
import json
import os
import signal
import subprocess
import sys
import threading
import time

from . import coordinator
from .db import connect, init_db
from .format import ColReader
from . import query as Q

CHUNK_ROWS = 16384


# ---------------------------------------------------------------- ground truth

def compute_ground_truth(data_dir):
    """Independent single-threaded scan; cached next to the data."""
    cache = os.path.join(data_dir, "ground_truth.json")
    if os.path.exists(cache):
        with open(cache) as f:
            return json.load(f)
    per_part = {}
    h = hashlib.sha256()
    total = 0
    for name in sorted(os.listdir(data_dir)):
        if not name.endswith(".col"):
            continue
        part = name[:-4]
        r = ColReader(os.path.join(data_dir, name))
        cnt = 0
        for start in range(0, r.nrows, CHUNK_ROWS):
            end = min(start + CHUNK_ROWS, r.nrows)
            a = r.read_range("a", start, end)
            b = r.read_range("b", start, end)
            for i in Q.match_indices(a, b):
                h.update(f"{part}:{start + i}\n".encode())
                cnt += 1
        per_part[part] = {"rows": r.nrows, "matched": cnt}
        total += cnt
        r.close()
    gt = {"matched_total": total, "sha256": h.hexdigest(),
          "per_part": per_part}
    with open(cache, "w") as f:
        json.dump(gt, f)
    return gt


# ---------------------------------------------------------------- aggregation

def aggregate(db_path, query_id):
    conn = connect(db_path)
    q = conn.execute("SELECT * FROM queries WHERE query_id=?",
                     (query_id,)).fetchone()
    segs = conn.execute(
        "SELECT * FROM segments WHERE query_id=? ORDER BY batch_id, seg_start",
        (query_id,)).fetchall()
    batches = conn.execute("SELECT * FROM batches WHERE query_id=?",
                           (query_id,)).fetchall()
    events = conn.execute(
        "SELECT kind, COUNT(*) c FROM events WHERE query_id=? GROUP BY kind",
        (query_id,)).fetchall()
    per_worker = {}
    for s in segs:
        w = per_worker.setdefault(s["worker"], {"rows": 0, "matched": 0,
                                                "segments": 0})
        w["rows"] += s["seg_end"] - s["seg_start"]
        w["matched"] += s["rows_matched"]
        w["segments"] += 1
    scanned_total = sum(b["rows_scanned"] for b in batches)
    committed_rows = sum(s["seg_end"] - s["seg_start"] for s in segs)
    metrics = {
        "status": q["status"],
        "makespan_s": round((q["finished_at"] or time.time())
                            - q["created_at"], 3),
        "batches_total": len(batches),
        "batches_dead": sum(1 for b in batches if b["status"] == "dead"),
        "segments": len(segs),
        "committed_rows": committed_rows,
        "matched_rows": sum(s["rows_matched"] for s in segs),
        "scanned_rows_total": scanned_total,   # incl. dead workers' waste
        "wasted_rows": scanned_total - committed_rows,
        "committed_bytes": sum(s["bytes_read"] for s in segs),
        "per_worker": per_worker,
        "events": {e["kind"]: e["c"] for e in events},
    }
    conn.close()
    return metrics, segs, batches


def validate(db_path, query_id, data_dir, gt):
    """Return list of failure strings (empty == all checks passed)."""
    failures = []
    conn = connect(db_path)

    # check 3: each batch claimed exactly once
    claims = conn.execute(
        "SELECT detail FROM events WHERE query_id=? AND kind='claim'",
        (query_id,)).fetchall()
    seen = {}
    for (d,) in claims:
        bid = json.loads(d)["batch"]
        seen[bid] = seen.get(bid, 0) + 1
    dup = [b for b, n in seen.items() if n > 1]
    if dup:
        failures.append(f"batches claimed more than once: {dup}")

    # check 2: committed segments tile each partition exactly
    parts = conn.execute("SELECT part, actual_rows FROM partitions"
                         " WHERE query_id=?", (query_id,)).fetchall()
    for p in parts:
        part, actual = p["part"], p["actual_rows"]
        segs = conn.execute(
            "SELECT s.seg_start, s.seg_end FROM segments s"
            " JOIN batches b ON b.batch_id=s.batch_id"
            " WHERE s.query_id=? AND b.part=? ORDER BY s.seg_start",
            (query_id, part)).fetchall()
        cursor = 0
        for s in segs:
            if s["seg_start"] != cursor:
                failures.append(
                    f"{part}: gap/overlap at {cursor} vs {s['seg_start']}")
                break
            cursor = s["seg_end"]
        if cursor != actual:
            failures.append(f"{part}: coverage ends at {cursor},"
                            f" actual rows {actual}")

    # check 1: result rows == ground truth (count + content hash)
    segs = conn.execute("SELECT path, rows_matched FROM segments"
                        " WHERE query_id=?", (query_id,)).fetchall()
    h = hashlib.sha256()
    ids = []
    total = 0
    for s in segs:
        with open(s["path"]) as f:
            for line in f:
                rec = json.loads(line)
                ids.append((rec["part"], rec["row"]))
                total += 1
    for part, row in sorted(ids):
        h.update(f"{part}:{row}\n".encode())
    if total != gt["matched_total"]:
        failures.append(f"matched rows {total} != ground truth"
                        f" {gt['matched_total']}")
    elif h.hexdigest() != gt["sha256"]:
        failures.append("result content hash != ground truth hash")
    conn.close()
    return failures


# ---------------------------------------------------------------- scenario

def run_scenario(data_dir, runs_dir, mode, n_workers=4,
                 io_latency_ms=12.0, kill_at_s=0.8, parallelism=4,
                 bump_parallelism_at=None, verbose=True):
    query_id = f"q_{mode}"
    run_dir = os.path.join(runs_dir, mode)
    os.makedirs(run_dir, exist_ok=True)
    db_path = os.path.join(run_dir, "q.db")
    results_dir = os.path.join(run_dir, "results")
    for p in (db_path, db_path + "-wal", db_path + "-shm"):
        if os.path.exists(p):
            os.remove(p)
    init_db(db_path)
    os.makedirs(results_dir, exist_ok=True)
    for old in os.listdir(results_dir):
        os.remove(os.path.join(results_dir, old))

    with open(os.path.join(data_dir, "stats.json")) as f:
        stats = json.load(f)
    parts = sorted(stats["partitions"].items())  # saved coarse stats (wrong!)

    split_enabled = mode != "static"
    coordinator.plan_query(db_path, query_id, parts, parallelism,
                           CHUNK_ROWS, split_enabled)

    stop = threading.Event()

    def monitor():
        while not stop.is_set():
            try:
                done = coordinator.monitor_step(db_path, query_id)
                if done:
                    return
            except Exception as exc:  # keep the monitor alive
                print(f"[monitor] {exc!r}", flush=True)
            stop.wait(0.2)

    mon = threading.Thread(target=monitor, daemon=True)
    mon.start()

    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))
    workers = []
    for i in range(n_workers):
        log = open(os.path.join(run_dir, f"worker_{i}.log"), "w")
        proc = subprocess.Popen(
            [sys.executable, "-m", "colq.worker",
             "--db", db_path, "--query", query_id, "--worker", f"w{i}",
             "--data", data_dir, "--results", results_dir,
             "--io-latency-ms", str(io_latency_ms)],
            env=env, stdout=log, stderr=subprocess.STDOUT)
        workers.append((f"w{i}", proc, log))

    t0 = time.time()
    killed = None
    stopped_zombie = None
    bumped = False
    while True:
        time.sleep(0.1)
        elapsed = time.time() - t0
        if bump_parallelism_at and not bumped and elapsed >= bump_parallelism_at[0]:
            coordinator.set_parallelism(db_path, query_id,
                                        bump_parallelism_at[1])
            bumped = True
            if verbose:
                print(f"  [t={elapsed:.1f}s] parallelism ->"
                      f" {bump_parallelism_at[1]}", flush=True)
        if mode in ("kill", "zombie") and killed is None \
                and elapsed >= kill_at_s:
            conn = connect(db_path)
            row = conn.execute(
                "SELECT worker, rows_scanned FROM batches WHERE query_id=?"
                " AND status='claimed' ORDER BY rows_scanned DESC LIMIT 1",
                (query_id,)).fetchone()
            conn.close()
            if row is not None:
                target = row["worker"]
                for name, proc, _ in workers:
                    if name == target:
                        if mode == "kill":
                            proc.send_signal(signal.SIGKILL)
                            killed = name
                            if verbose:
                                print(f"  [t={elapsed:.1f}s] SIGKILL {name}"
                                      f" (rows_scanned={row['rows_scanned']})",
                                      flush=True)
                        else:
                            proc.send_signal(signal.SIGSTOP)
                            stopped_zombie = (name, proc, time.time())
                            killed = name
                            if verbose:
                                print(f"  [t={elapsed:.1f}s] SIGSTOP {name}",
                                      flush=True)
        if stopped_zombie and time.time() - stopped_zombie[2] > 3.0:
            stopped_zombie[1].send_signal(signal.SIGCONT)
            if verbose:
                print(f"  [t={time.time()-t0:.1f}s] SIGCONT"
                      f" {stopped_zombie[0]} (must find itself fenced)",
                      flush=True)
            stopped_zombie = None
        if all(p.poll() is not None for _, p, _ in workers):
            if coordinator.query_finished(db_path, query_id):
                break
            # workers all exited but query unfinished: give monitor a moment
            if elapsed > 30:
                break
        if elapsed > 120:
            raise TimeoutError(f"scenario {mode} did not finish")
    for _, p, _ in workers:
        p.wait()
    stop.set()
    mon.join(timeout=5)
    coordinator.monitor_step(db_path, query_id)  # final settle
    for _, _, log in workers:
        log.close()

    gt = compute_ground_truth(data_dir)
    failures = validate(db_path, query_id, data_dir, gt)
    metrics, segs, batches = aggregate(db_path, query_id)
    metrics["mode"] = mode
    metrics["workers"] = n_workers
    metrics["exit_codes"] = {n: p.returncode for n, p, _ in workers}
    metrics["validation"] = "PASS" if not failures else "FAIL"
    metrics["failures"] = failures
    with open(os.path.join(run_dir, "metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)
    return metrics
