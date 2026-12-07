"""Coordinator: planning from coarse stats, atomic claims, dynamic re-splitting.

Batch lifecycle:  pending -> claimed -> done | empty
                             claimed -> dead   (lease expired; fenced forever)

Splitting is only ever applied to work no one else can be scanning:
  * a worker may split *its own* freshly claimed batch before scanning it
    (atomic with the claim token -- the split-off pieces become new pending
    batches in the same transaction);
  * the monitor may reshape *pending* batches (never handed out);
  * a dead worker's uncommitted remainder becomes brand-new batch ids.
A claimed, live batch is never touched -- that is what makes changing the
target parallelism of a running query safe.
"""

import json

from .db import connect, init_db, log_event, now

LEASE_SECONDS = 1.0


# ---------------------------------------------------------------- planning

def target_batch_rows(total_rows, parallelism, chunk_rows):
    return max(chunk_rows * 2, total_rows // max(1, parallelism * 3))


def split_range(start, end, size):
    """Split [start, end) into evenly sized pieces of at most `size`."""
    if end <= start:
        return []
    n = max(1, -(-(end - start) // size))  # ceil
    bounds = [start + (end - start) * i // n for i in range(n + 1)]
    return [(bounds[i], bounds[i + 1]) for i in range(n)]


def plan_query(db_path, query_id, parts, target_parallelism, chunk_rows,
               split_enabled):
    """parts: list of (part_name, est_rows) from the saved coarse stats."""
    conn = connect(db_path)
    total_est = sum(e for _, e in parts)
    tbr = target_batch_rows(total_est, target_parallelism, chunk_rows)
    with conn:  # single planning transaction
        conn.execute(
            "INSERT INTO queries VALUES(?,?,?,?,?,?,?,NULL)",
            (query_id, "running", target_parallelism, tbr, chunk_rows,
             int(split_enabled), now()),
        )
        for name, est in parts:
            conn.execute(
                "INSERT INTO partitions VALUES(?,?,?,NULL)",
                (query_id, name, est),
            )
            pieces = split_range(0, max(est, 1), tbr)
            for i, (s, e) in enumerate(pieces):
                conn.execute(
                    "INSERT INTO batches(query_id,part,start,end,tail,status,"
                    "committed_upto) VALUES(?,?,?,?,?,'pending',?)",
                    (query_id, name, s, e, 1 if i == len(pieces) - 1 else 0, s),
                )
        log_event(conn, query_id, "plan",
                  json.dumps({"parts": len(parts), "est_total": total_est,
                              "target_batch_rows": tbr,
                              "parallelism": target_parallelism}))
    conn.close()
    return tbr


def set_parallelism(db_path, query_id, parallelism):
    """User knob: change target parallelism of a *running* query.  Only
    pending (unclaimed) work is reshaped, so this is always safe."""
    conn = connect(db_path)
    with conn:
        (total,) = conn.execute(
            "SELECT SUM(COALESCE(actual_rows, est_rows)) FROM partitions"
            " WHERE query_id=?", (query_id,)).fetchone()
        (chunk,) = conn.execute(
            "SELECT chunk_rows FROM queries WHERE query_id=?",
            (query_id,)).fetchone()
        tbr = target_batch_rows(total, parallelism, chunk)
        conn.execute(
            "UPDATE queries SET target_parallelism=?, target_batch_rows=?"
            " WHERE query_id=?", (parallelism, tbr, query_id))
        log_event(conn, query_id, "parallelism",
                  json.dumps({"parallelism": parallelism,
                              "target_batch_rows": tbr,
                              "known_total_rows": total}))
    conn.close()
    return tbr


# ---------------------------------------------------------------- worker API

def claim_batch(db_path, query_id, worker):
    """Atomically take one pending batch.  Returns dict or None."""
    conn = connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT batch_id, part, start, end, tail FROM batches"
            " WHERE query_id=? AND status='pending'"
            " ORDER BY (end-start) DESC, batch_id LIMIT 1",
            (query_id,)).fetchone()
        if row is None:
            conn.execute("COMMIT")
            return None
        (tok,) = conn.execute(
            "SELECT COALESCE(MAX(token),0)+1 FROM batches WHERE query_id=?",
            (query_id,)).fetchone()
        cur = conn.execute(
            "UPDATE batches SET status='claimed', worker=?, token=?,"
            " claimed_at=?, heartbeat=? WHERE batch_id=? AND status='pending'",
            (worker, tok, now(), now(), row["batch_id"]))
        if cur.rowcount != 1:  # lost the race; retry next loop
            conn.execute("ROLLBACK")
            return None
        log_event(conn, query_id, "claim",
                  json.dumps({"worker": worker, "batch": row["batch_id"],
                              "part": row["part"],
                              "range": [row["start"], row["end"]],
                              "tail": row["tail"], "token": tok}))
        conn.execute("COMMIT")
        q = conn.execute(
            "SELECT target_batch_rows, chunk_rows, split_enabled FROM queries"
            " WHERE query_id=?", (query_id,)).fetchone()
        return {"batch_id": row["batch_id"], "part": row["part"],
                "start": row["start"], "end": row["end"], "tail": row["tail"],
                "token": tok, "target_batch_rows": q["target_batch_rows"],
                "chunk_rows": q["chunk_rows"],
                "split_enabled": q["split_enabled"]}
    finally:
        conn.close()


def report_actual_rows(db_path, query_id, part, actual_rows):
    conn = connect(db_path)
    with conn:
        conn.execute(
            "UPDATE partitions SET actual_rows=? WHERE query_id=? AND part=?"
            " AND actual_rows IS NULL", (actual_rows, query_id, part))
    conn.close()


def heartbeat(db_path, batch_id, token, rows_scanned, rows_matched, bytes_read):
    conn = connect(db_path)
    cur = conn.execute(
        "UPDATE batches SET heartbeat=?, rows_scanned=?, rows_matched=?,"
        " bytes_read=? WHERE batch_id=? AND token=? AND status='claimed'",
        (now(), rows_scanned, rows_matched, bytes_read, batch_id, token))
    conn.commit()
    ok = cur.rowcount == 1
    conn.close()
    return ok


def commit_segment(db_path, query_id, batch_id, token, seg_start, seg_end,
                   rows_matched, path, worker, rows_scanned, bytes_read,
                   seg_bytes):
    """Commit one scanned sub-range.  False => fenced, must abort."""
    conn = connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            "SELECT status, token FROM batches WHERE batch_id=?",
            (batch_id,)).fetchone()
        if cur is None or cur["status"] != "claimed" or cur["token"] != token:
            conn.execute("ROLLBACK")
            return False
        conn.execute(
            "INSERT INTO segments VALUES(?,?,?,?,?,?,?,?,?)",
            (query_id, batch_id, seg_start, seg_end, rows_matched, seg_bytes,
             path, worker, now()))
        conn.execute(
            "UPDATE batches SET committed_upto=?, rows_scanned=?,"
            " rows_matched=rows_matched+?, bytes_read=?, heartbeat=?"
            " WHERE batch_id=?",
            (seg_end, rows_scanned, rows_matched, bytes_read, now(), batch_id))
        conn.execute("COMMIT")
        return True
    finally:
        conn.close()


def voluntary_split(db_path, query_id, batch_id, token, keep_end, pieces):
    """Claiming worker shrinks its own batch to [start, keep_end) and returns
    `pieces` [(s, e, tail)] as new pending batches -- atomically, so the
    split-off ranges are never claimable by anyone else in between."""
    conn = connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            "SELECT status, token, part FROM batches WHERE batch_id=?",
            (batch_id,)).fetchone()
        if cur is None or cur["status"] != "claimed" or cur["token"] != token:
            conn.execute("ROLLBACK")
            return False
        conn.execute(
            "UPDATE batches SET end=?, tail=0 WHERE batch_id=?",
            (keep_end, batch_id))
        for s, e, tail in pieces:
            conn.execute(
                "INSERT INTO batches(query_id,part,start,end,tail,status,"
                "committed_upto) VALUES(?,?,?,?,?,'pending',?)",
                (query_id, cur["part"], s, e, tail, s))
        log_event(conn, query_id, "split",
                  json.dumps({"batch": batch_id, "part": cur["part"],
                              "keep_end": keep_end, "pieces": len(pieces)}))
        conn.execute("COMMIT")
        return True
    finally:
        conn.close()


def finish_batch(db_path, query_id, batch_id, token, worker, status="done"):
    conn = connect(db_path)
    with conn:
        cur = conn.execute(
            "UPDATE batches SET status=?, finished_at=? WHERE batch_id=?"
            " AND token=? AND status='claimed'",
            (status, now(), batch_id, token))
        if cur.rowcount == 1:
            log_event(conn, query_id, "finish",
                      json.dumps({"worker": worker, "batch": batch_id,
                                  "status": status}))
    conn.close()
    return cur.rowcount == 1


def query_finished(db_path, query_id):
    conn = connect(db_path)
    row = conn.execute("SELECT status FROM queries WHERE query_id=?",
                       (query_id,)).fetchone()
    conn.close()
    return row is not None and row["status"] == "done"


# ---------------------------------------------------------------- monitor

def _effective_end(conn, query_id, batch):
    """End of a batch given what we know now (actual rows beat estimates)."""
    if not batch["tail"]:
        return batch["end"]
    row = conn.execute(
        "SELECT actual_rows, est_rows FROM partitions WHERE query_id=?"
        " AND part=?", (query_id, batch["part"])).fetchone()
    return row["actual_rows"] if row["actual_rows"] is not None else batch["end"]


def recover_dead(db_path, query_id, lease=LEASE_SECONDS):
    """Fence claimed batches whose heartbeat expired; re-issue only their
    uncommitted remainder as new pending batches."""
    conn = connect(db_path)
    recoveries = []
    try:
        stale = conn.execute(
            "SELECT * FROM batches WHERE query_id=? AND status='claimed'"
            " AND heartbeat < ?", (query_id, now() - lease)).fetchall()
        for b in stale:
            conn.execute("BEGIN IMMEDIATE")
            again = conn.execute(
                "SELECT * FROM batches WHERE batch_id=? AND status='claimed'"
                " AND heartbeat < ?", (b["batch_id"], now() - lease)).fetchone()
            if again is None:
                conn.execute("COMMIT")
                continue
            conn.execute("UPDATE batches SET status='dead' WHERE batch_id=?",
                         (b["batch_id"],))
            eff_end = _effective_end(conn, query_id, again)
            rem_start = again["committed_upto"]
            q = conn.execute(
                "SELECT target_batch_rows FROM queries WHERE query_id=?",
                (query_id,)).fetchone()
            pieces = split_range(rem_start, eff_end, q["target_batch_rows"])
            for i, (s, e) in enumerate(pieces):
                tail = again["tail"] if i == len(pieces) - 1 else 0
                conn.execute(
                    "INSERT INTO batches(query_id,part,start,end,tail,status,"
                    "committed_upto) VALUES(?,?,?,?,?,'pending',?)",
                    (query_id, again["part"], s, e, tail, s))
            log_event(conn, query_id, "recover",
                      json.dumps({"batch": b["batch_id"],
                                  "worker": again["worker"],
                                  "part": again["part"],
                                  "committed_upto": rem_start,
                                  "eff_end": eff_end,
                                  "reissued": len(pieces)}))
            conn.execute("COMMIT")
            recoveries.append(b["batch_id"])
    finally:
        conn.close()
    return recoveries


def reshape_pending(db_path, query_id):
    """Re-split pending batches using observed actual rows.  Pending batches
    have never been handed out, so rewriting them is always safe -- but the
    re-check must happen inside the write transaction: a batch selected as
    'pending' a moment ago may be claimed by a worker right now."""
    conn = connect(db_path)
    try:
        q = conn.execute(
            "SELECT split_enabled, target_batch_rows, chunk_rows FROM queries"
            " WHERE query_id=?", (query_id,)).fetchone()
        if not q["split_enabled"]:
            return
        pend_ids = [r[0] for r in conn.execute(
            "SELECT batch_id FROM batches WHERE query_id=?"
            " AND status='pending'", (query_id,)).fetchall()]
        for bid in pend_ids:
            conn.execute("BEGIN IMMEDIATE")
            b = conn.execute(
                "SELECT * FROM batches WHERE batch_id=?"
                " AND status='pending'", (bid,)).fetchone()
            if b is None:
                conn.execute("COMMIT")  # claimed meanwhile; leave it alone
                continue
            actual = conn.execute(
                "SELECT actual_rows FROM partitions WHERE query_id=?"
                " AND part=?", (query_id, b["part"])).fetchone()["actual_rows"]
            if actual is None:
                conn.execute("COMMIT")  # no first-hand knowledge yet
                continue
            eff_end = actual if b["tail"] else min(b["end"], actual)
            size = eff_end - b["start"]
            if size <= 0:
                conn.execute(
                    "UPDATE batches SET status='empty' WHERE batch_id=?",
                    (bid,))
            elif size > max(q["target_batch_rows"] * 3 // 2,
                            q["chunk_rows"] * 2):
                pieces = split_range(b["start"], eff_end,
                                     q["target_batch_rows"])
                conn.execute("DELETE FROM batches WHERE batch_id=?", (bid,))
                for i, (s, e) in enumerate(pieces):
                    tail = b["tail"] if i == len(pieces) - 1 else 0
                    conn.execute(
                        "INSERT INTO batches(query_id,part,start,end,tail,"
                        "status,committed_upto) VALUES(?,?,?,?,?,'pending',?)",
                        (query_id, b["part"], s, e, tail, s))
                log_event(conn, query_id, "resplit",
                          json.dumps({"batch": bid, "part": b["part"],
                                      "size": size, "pieces": len(pieces)}))
            conn.execute("COMMIT")
    finally:
        conn.close()


def maybe_finish(db_path, query_id):
    conn = connect(db_path)
    with conn:
        (open_,) = conn.execute(
            "SELECT COUNT(*) FROM batches WHERE query_id=?"
            " AND status IN ('pending','claimed')", (query_id,)).fetchone()
        if open_ == 0:
            cur = conn.execute(
                "UPDATE queries SET status='done', finished_at=?"
                " WHERE query_id=? AND status='running'", (now(), query_id))
            if cur.rowcount == 1:
                log_event(conn, query_id, "done", "{}")
    conn.close()
    return open_ == 0


def monitor_step(db_path, query_id, lease=LEASE_SECONDS):
    recover_dead(db_path, query_id, lease)
    reshape_pending(db_path, query_id)
    return maybe_finish(db_path, query_id)


def progress(db_path, query_id):
    conn = connect(db_path)
    counts = dict(conn.execute(
        "SELECT status, COUNT(*) FROM batches WHERE query_id=? GROUP BY status",
        (query_id,)).fetchall())
    (committed, matched) = conn.execute(
        "SELECT COALESCE(SUM(seg_end-seg_start),0),"
        " COALESCE(SUM(rows_matched),0) FROM segments WHERE query_id=?",
        (query_id,)).fetchone()
    conn.close()
    return counts, committed, matched
