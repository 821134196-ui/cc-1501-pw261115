"""Unit tests for the colq runtime.  Run: python3 -m pytest tests/ -q"""

import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from colq import coordinator
from colq.db import connect, init_db
from colq.format import ColReader, ColWriter, TYPE_I64, TYPE_STR


@pytest.fixture()
def db(tmp_path):
    return str(tmp_path / "q.db")


@pytest.fixture()
def planned(db):
    init_db(db)
    coordinator.plan_query(db, "q", [("p0", 100_000), ("p1", 100_000)],
                           target_parallelism=2, chunk_rows=1024,
                           split_enabled=True)
    return db


def test_format_roundtrip_and_column_pruning(tmp_path):
    path = str(tmp_path / "p.col")
    w = ColWriter(path, [("a", TYPE_I64), ("b", TYPE_STR), ("c", TYPE_I64)])
    w.write_rows({"a": list(range(1000)), "b": [f"s{i}" for i in range(1000)],
                  "c": [i * 2 for i in range(1000)]})
    w.close()
    r = ColReader(path)
    assert r.nrows == 1000
    assert r.read_range("a", 10, 20) == list(range(10, 20))
    assert r.read_range("b", 999, 1000) == ["s999"]
    assert r.read_range("c", 0, 3) == [0, 2, 4]
    before = r.bytes_read
    r.read_range("a", 0, 1000)
    # reading one i64 column of 1000 rows costs ~8KB, not the whole file
    assert r.bytes_read - before < 9_000
    assert r.file_size() > 20_000


def test_claim_is_exclusive_under_race(planned):
    """8 racing claimants; every batch id must be handed out exactly once."""
    got = []
    lock = threading.Lock()

    def loop(w):
        while True:
            b = coordinator.claim_batch(planned, "q", w)
            if b is None:
                return
            with lock:
                got.append(b["batch_id"])

    threads = [threading.Thread(target=loop, args=(f"w{i}",))
               for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(got) == len(set(got)), "a batch was claimed twice"
    conn = connect(planned)
    (n_pending,) = conn.execute(
        "SELECT COUNT(*) FROM batches WHERE query_id='q'"
        " AND status='pending'").fetchone()
    conn.close()
    assert n_pending == 0


def test_voluntary_split_preserves_coverage_and_fencing(planned):
    b = coordinator.claim_batch(planned, "q", "w0")
    keep_end = b["start"] + 10_000
    raw = coordinator.split_range(keep_end, b["end"], 10_000)
    pieces = [(s, e, b["tail"] if i == len(raw) - 1 else 0)
              for i, (s, e) in enumerate(raw)]
    ok = coordinator.voluntary_split(planned, "q", b["batch_id"], b["token"],
                                     keep_end, pieces)
    assert ok
    # a stale token must be rejected afterwards
    again = coordinator.voluntary_split(planned, "q", b["batch_id"],
                                        b["token"] + 99, 0, [])
    assert not again
    conn = connect(planned)
    rows = conn.execute(
        "SELECT start, end FROM batches WHERE query_id='q' AND part=?"
        " ORDER BY start", (b["part"],)).fetchall()
    conn.close()
    spans = [(r[0], r[1]) for r in rows]
    assert spans[0][0] == b["start"]
    assert all(spans[i][1] == spans[i + 1][0] for i in range(len(spans) - 1))


def test_recovery_reissues_only_uncommitted_remainder(planned):
    b = coordinator.claim_batch(planned, "q", "w0")
    assert coordinator.commit_segment(
        planned, "q", b["batch_id"], b["token"], b["start"], b["start"] + 500,
        3, "/tmp/x", "w0", 500, 4000, 4000)
    # force the lease to look expired
    conn = connect(planned)
    conn.execute("UPDATE batches SET heartbeat=0 WHERE batch_id=?",
                 (b["batch_id"],))
    conn.commit()
    conn.close()
    recovered = coordinator.recover_dead(planned, "q", lease=1.0)
    assert recovered == [b["batch_id"]]
    # old token is fenced: the dead worker can no longer commit
    assert not coordinator.commit_segment(
        planned, "q", b["batch_id"], b["token"], b["start"] + 500,
        b["start"] + 1000, 3, "/tmp/y", "w0", 1000, 8000, 4000)
    conn = connect(planned)
    pend = conn.execute(
        "SELECT start, end, tail FROM batches WHERE query_id='q'"
        " AND status='pending' AND part=? AND start>=? AND end<=?"
        " ORDER BY start",
        (b["part"], b["start"] + 500, b["end"])).fetchall()
    dead = conn.execute("SELECT status FROM batches WHERE batch_id=?",
                        (b["batch_id"],)).fetchone()[0]
    conn.close()
    assert dead == "dead"
    assert pend[0][0] == b["start"] + 500  # starts at committed high-water
    assert pend[-1][1] == b["end"]         # tiles up to the original end
    assert pend[-1][2] == b["tail"]        # tail flag preserved on last piece


def test_end_to_end_dynamic_and_kill(tmp_path):
    """Small dataset, real worker processes, kill one: results stay exact."""
    from colq import harness
    from colq.format import ColWriter

    data = tmp_path / "data"
    data.mkdir()
    schema = [("a", TYPE_I64), ("b", TYPE_STR), ("c", TYPE_I64)]
    sizes = {"p0": 1_000_000, "p1": 20_000, "p2": 20_000}
    for part, n in sizes.items():
        w = ColWriter(str(data / f"{part}.col"), schema)
        w.write_rows({"a": list(range(n)),
                      "b": [f"tag_{i % 20:02d}" for i in range(n)],
                      "c": [0] * n})
        w.close()
    # stats claim the tail is p2, actually it is p0
    import json
    (data / "stats.json").write_text(json.dumps({"partitions": {
        "p0": 20_000, "p1": 20_000, "p2": 1_000_000}}))

    runs = str(tmp_path / "runs")
    expected = sum(3 * (n // 100) for n in sizes.values())
    m = harness.run_scenario(str(data), runs, "dynamic", n_workers=3,
                             io_latency_ms=5)
    assert m["validation"] == "PASS", m["failures"]
    assert m["matched_rows"] == expected
    assert m["committed_rows"] == sum(sizes.values())

    m = harness.run_scenario(str(data), runs, "kill", n_workers=3,
                             io_latency_ms=5, kill_at_s=0.1)
    assert m["validation"] == "PASS", m["failures"]
    assert m["matched_rows"] == expected
    assert m["committed_rows"] == sum(sizes.values())
    assert m["batches_dead"] >= 1          # the killed worker's batch
    assert m["events"].get("recover", 0) >= 1
    assert m["wasted_rows"] < m["committed_rows"] // 10  # only the sliver
