"""Coordination store: one SQLite database per query run.

All multi-step mutations happen inside BEGIN IMMEDIATE transactions, so a
batch claim is atomic: once a batch is handed to a worker, no other worker
can claim it.  Recovery never resurrects a batch row -- it fences it
(status -> 'dead') and inserts *new* batch rows covering only the
uncommitted remainder, so a range is never handed out twice under the same
identity, and a fenced worker's later commits are rejected by token check.
"""

import sqlite3
import time

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS queries(
  query_id TEXT PRIMARY KEY,
  status TEXT NOT NULL,            -- running | done
  target_parallelism INTEGER NOT NULL,
  target_batch_rows INTEGER NOT NULL,
  chunk_rows INTEGER NOT NULL,
  split_enabled INTEGER NOT NULL,
  created_at REAL NOT NULL,
  finished_at REAL
);
CREATE TABLE IF NOT EXISTS partitions(
  query_id TEXT NOT NULL,
  part TEXT NOT NULL,
  est_rows INTEGER NOT NULL,       -- coarse stats from the catalog (may be wrong)
  actual_rows INTEGER,             -- observed by the first worker to open it
  PRIMARY KEY(query_id, part)
);
CREATE TABLE IF NOT EXISTS batches(
  batch_id INTEGER PRIMARY KEY AUTOINCREMENT,
  query_id TEXT NOT NULL,
  part TEXT NOT NULL,
  start INTEGER NOT NULL,
  end INTEGER NOT NULL,            -- planned end; tail batches extend to actual_rows
  tail INTEGER NOT NULL,           -- 1 => effective end is the partition's actual rows
  status TEXT NOT NULL,            -- pending | claimed | done | empty | dead
  worker TEXT,
  token INTEGER,                   -- fencing token, unique per query
  committed_upto INTEGER NOT NULL, -- high-water mark of committed segments
  rows_scanned INTEGER NOT NULL DEFAULT 0,   -- worker-reported, incl. uncommitted
  rows_matched INTEGER NOT NULL DEFAULT 0,
  bytes_read INTEGER NOT NULL DEFAULT 0,
  claimed_at REAL,
  heartbeat REAL,
  finished_at REAL
);
CREATE TABLE IF NOT EXISTS segments(
  query_id TEXT NOT NULL,
  batch_id INTEGER NOT NULL,
  seg_start INTEGER NOT NULL,
  seg_end INTEGER NOT NULL,
  rows_matched INTEGER NOT NULL,
  bytes_read INTEGER NOT NULL,
  path TEXT NOT NULL,
  worker TEXT NOT NULL,
  ts REAL NOT NULL,
  PRIMARY KEY(query_id, batch_id, seg_start)
);
CREATE TABLE IF NOT EXISTS events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  query_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  detail TEXT NOT NULL
);
"""


def connect(db_path):
    conn = sqlite3.connect(db_path, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db(db_path):
    conn = connect(db_path)
    conn.executescript(SCHEMA)
    conn.commit()
    return conn


def now():
    return time.time()


def log_event(conn, query_id, kind, detail):
    conn.execute(
        "INSERT INTO events(ts, query_id, kind, detail) VALUES(?,?,?,?)",
        (now(), query_id, kind, detail),
    )
