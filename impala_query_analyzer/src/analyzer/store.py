"""Fact tables and job state.

SQLite keeps the demo dependency-free. In a Hadoop deployment these would be
Parquet tables on HDFS queried through Impala; the table shapes carry over.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS job_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS collected (
    query_id TEXT PRIMARY KEY,
    end_time TEXT NOT NULL,
    raw_file TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS parsed_files (
    raw_file TEXT PRIMARY KEY,
    parsed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS query_run (
    query_id TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    sql_normalized TEXT NOT NULL,
    user TEXT,
    pool TEXT,
    state TEXT,
    start_time TEXT NOT NULL,
    end_time TEXT NOT NULL,
    dt TEXT NOT NULL,
    duration_ms INTEGER NOT NULL,
    planning_ms INTEGER,
    admission_wait_ms INTEGER,
    exec_ms INTEGER,
    client_fetch_ms INTEGER,
    peak_mem_bytes INTEGER,
    rows_returned INTEGER
);
CREATE INDEX IF NOT EXISTS ix_query_run_fp ON query_run (fingerprint, dt);
CREATE TABLE IF NOT EXISTS operator_stats (
    query_id TEXT NOT NULL,
    op_id INTEGER NOT NULL,
    operator TEXT NOT NULL,
    hosts INTEGER,
    avg_time_ms INTEGER,
    max_time_ms INTEGER,
    rows INTEGER,
    est_rows INTEGER,
    peak_mem_bytes INTEGER,
    spilled INTEGER,
    PRIMARY KEY (query_id, op_id)
);
CREATE TABLE IF NOT EXISTS scan_stats (
    query_id TEXT NOT NULL,
    table_name TEXT NOT NULL,
    partitions_read INTEGER,
    partitions_total INTEGER,
    files INTEGER,
    bytes_read INTEGER,
    min_date TEXT,
    max_date TEXT,
    lookback_days INTEGER,
    stats_missing INTEGER,
    PRIMARY KEY (query_id, table_name)
);
CREATE INDEX IF NOT EXISTS ix_scan_table ON scan_stats (table_name);
CREATE TABLE IF NOT EXISTS finding (
    query_id TEXT NOT NULL,
    rule TEXT NOT NULL,
    severity TEXT NOT NULL,
    detail TEXT NOT NULL,
    fix TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    dt TEXT NOT NULL,
    PRIMARY KEY (query_id, rule)
);
CREATE TABLE IF NOT EXISTS fingerprint_daily (
    dt TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    sample_sql TEXT NOT NULL,
    runs INTEGER NOT NULL,
    total_ms INTEGER NOT NULL,
    p50_ms INTEGER NOT NULL,
    p95_ms INTEGER NOT NULL,
    PRIMARY KEY (dt, fingerprint)
);
CREATE TABLE IF NOT EXISTS table_usage (
    table_name TEXT PRIMARY KEY,
    runs INTEGER NOT NULL,
    p50_lookback_days INTEGER NOT NULL,
    p95_lookback_days INTEGER NOT NULL,
    max_lookback_days INTEGER NOT NULL,
    total_bytes_read INTEGER NOT NULL
);
"""


def connect(db_path: Path | str) -> sqlite3.Connection:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


def get_state(conn: sqlite3.Connection, key: str, default: str) -> str:
    row = conn.execute("SELECT value FROM job_state WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_state(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO job_state (key, value) VALUES (?, ?) "
        "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        (key, value),
    )
