"""Worker process: claim batches, scan columnar ranges, submit results.

Run as:  python -m colq.worker --db DB --query Q --worker W --data DIR
             --results DIR [--io-latency-ms N]

Safety protocol:
  * every state mutation carries the fencing token from claim_batch(); if a
    mutation is rejected the worker has been fenced (its batch was recovered)
    and it exits immediately without touching any further data;
  * results are submitted per segment (a contiguous scanned sub-range); the
    coordinator's recovery point is the committed high-water mark, so a
    killed worker never causes lost rows and a fenced worker never causes
    duplicate rows.
"""

import argparse
import json
import os
import sys
import time

from . import coordinator, query as Q
from .format import ColReader

SEG_CHUNKS = 2  # commit a result segment every 2 chunks


class Fenced(Exception):
    pass


def check(ok):
    if not ok:
        raise Fenced


def process_batch(args, batch):
    path = os.path.join(args.data, batch["part"] + ".col")
    reader = ColReader(path)
    actual = reader.nrows
    coordinator.report_actual_rows(args.db, args.query, batch["part"], actual)

    end = actual if batch["tail"] else min(batch["end"], actual)
    start = batch["start"]
    bid, tok = batch["batch_id"], batch["token"]
    chunk = batch["chunk_rows"]

    if start >= end:
        check(coordinator.finish_batch(args.db, args.query, bid, tok,
                                       args.worker, status="empty"))
        reader.close()
        return

    # First-hand stats: the header told us the partition's real size.  If
    # this batch is far bigger than the current target, split the tail off
    # *before* scanning -- atomically with our claim, so nobody can race us.
    if batch["split_enabled"]:
        tbr = batch["target_batch_rows"]
        if end - start > max(2 * tbr, 4 * chunk):
            keep_end = start + max(tbr - (tbr % chunk), chunk)
            pieces = coordinator.split_range(keep_end, end, tbr)
            ok = coordinator.voluntary_split(
                args.db, args.query, bid, tok, keep_end,
                [(s, e, batch["tail"] if i == len(pieces) - 1 else 0)
                 for i, (s, e) in enumerate(pieces)])
            check(ok)
            end = keep_end

    scanned = matched_total = 0
    seg_start = start
    seg_matches = []
    seg_bytes_mark = reader.bytes_read

    def flush(seg_end):
        nonlocal seg_start, seg_matches, seg_bytes_mark
        rel = os.path.join(args.results,
                           f"{bid}_{seg_start}_{seg_end}.jsonl")
        seg_bytes = reader.bytes_read - seg_bytes_mark
        with open(rel, "w") as f:
            for row_idx, a, b in seg_matches:
                f.write(json.dumps({"part": batch["part"], "row": row_idx,
                                    "a": a, "b": b}) + "\n")
        check(coordinator.commit_segment(
            args.db, args.query, bid, tok, seg_start, seg_end,
            len(seg_matches), rel, args.worker, scanned, reader.bytes_read,
            seg_bytes))
        seg_start = seg_end
        seg_matches = []
        seg_bytes_mark = reader.bytes_read

    pos = start
    chunks_since_commit = 0
    while pos < end:
        ce = min(pos + chunk, end)
        a_vals = reader.read_range("a", pos, ce)
        b_vals = reader.read_range("b", pos, ce)
        if args.io_latency_ms:  # simulate storage round-trip per chunk
            time.sleep(args.io_latency_ms / 1000.0)
        idxs = Q.match_indices(a_vals, b_vals)
        for i in idxs:
            seg_matches.append((pos + i, a_vals[i], b_vals[i]))
        scanned += ce - pos
        matched_total += len(idxs)
        pos = ce
        chunks_since_commit += 1
        check(coordinator.heartbeat(args.db, bid, tok, scanned,
                                    matched_total, reader.bytes_read))
        if chunks_since_commit >= SEG_CHUNKS or pos >= end:
            flush(pos)
            chunks_since_commit = 0
    check(coordinator.finish_batch(args.db, args.query, bid, tok, args.worker))
    reader.close()


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--db", required=True)
    p.add_argument("--query", required=True)
    p.add_argument("--worker", required=True)
    p.add_argument("--data", required=True)
    p.add_argument("--results", required=True)
    p.add_argument("--io-latency-ms", type=float, default=0.0)
    args = p.parse_args(argv)
    os.makedirs(args.results, exist_ok=True)

    idle = 0
    while True:
        batch = coordinator.claim_batch(args.db, args.query, args.worker)
        if batch is None:
            if coordinator.query_finished(args.db, args.query):
                return 0
            time.sleep(0.05)
            idle += 1
            if idle > 1200:  # ~60s with no work and no completion: give up
                print(f"[{args.worker}] idle timeout", flush=True)
                return 1
            continue
        idle = 0
        try:
            process_batch(args, batch)
        except Fenced:
            print(f"[{args.worker}] FENCED on batch {batch['batch_id']},"
                  f" aborting", flush=True)
            return 3


if __name__ == "__main__":
    sys.exit(main())
