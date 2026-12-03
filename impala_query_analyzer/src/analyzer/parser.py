"""Parser job: raw profiles in, fact rows out.

SQL text is stripped of literals here, before anything reaches the fact
tables. Only the raw store ever holds the original statements.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import re
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path

_STRING = re.compile(r"'(?:[^']|'')*'")
_NUMBER = re.compile(r"\b\d+(?:\.\d+)?\b")
_IN_LIST = re.compile(r"\(\s*\?(?:\s*,\s*\?)+\s*\)")
_SPACE = re.compile(r"\s+")


def normalize_sql(sql: str) -> str:
    """Replace literals with ? so runs of the same query group together."""
    out = _STRING.sub("?", sql)
    out = _NUMBER.sub("?", out)
    out = _IN_LIST.sub("(?)", out)  # IN (?, ?, ?) and IN (?) are the same shape
    return _SPACE.sub(" ", out).strip().lower()


def fingerprint(sql: str) -> tuple[str, str]:
    normalized = normalize_sql(sql)
    return hashlib.sha1(normalized.encode()).hexdigest()[:12], normalized


def decode(line: str) -> dict:
    """Turn one raw profile into a structured dict.

    The demo's raw format is already JSON. A real Impala profile needs its own
    decoder here; everything downstream reads the dict this returns.
    """
    return json.loads(line)


def extract_rows(profile: dict) -> dict[str, list[tuple]]:
    fp, normalized = fingerprint(profile["stmt"])
    timeline = profile["timeline"]
    duration = sum(timeline[k] for k in
                   ("planning_ms", "admission_wait_ms", "exec_ms", "client_fetch_ms"))
    operators = profile.get("summary", [])
    start_day = date.fromisoformat(profile["start_time"][:10])

    query_run = (
        profile["query_id"], fp, normalized, profile.get("effective_user"),
        profile.get("resource_pool"), profile.get("state"), profile["start_time"],
        profile["end_time"], profile["end_time"][:10], duration, timeline["planning_ms"],
        timeline["admission_wait_ms"], timeline["exec_ms"], timeline["client_fetch_ms"],
        max((op["peak_mem_bytes"] for op in operators), default=0),
        profile.get("rows_returned"),
    )
    operator_stats = [
        (profile["query_id"], op["id"], op["operator"], op["hosts"], op["avg_time_ms"],
         op["max_time_ms"], op["rows"], op["est_rows"], op["peak_mem_bytes"], int(op["spilled"]))
        for op in operators
    ]
    scan_stats = [
        (profile["query_id"], scan["table"], scan["partitions_read"], scan["partitions_total"],
         scan["files"], scan["bytes_read"], scan["min_date"], scan["max_date"],
         (start_day - date.fromisoformat(scan["min_date"])).days, int(scan["stats_missing"]))
        for scan in profile.get("scans", [])
    ]
    return {"query_run": [query_run], "operator_stats": operator_stats, "scan_stats": scan_stats}


def write_facts(conn: sqlite3.Connection, rows: dict[str, list[tuple]]) -> None:
    """Upsert on the primary keys, so reparsing a file changes nothing."""
    conn.executemany(
        "INSERT OR REPLACE INTO query_run VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        rows["query_run"])
    conn.executemany(
        "INSERT OR REPLACE INTO operator_stats VALUES (?,?,?,?,?,?,?,?,?,?)",
        rows["operator_stats"])
    conn.executemany(
        "INSERT OR REPLACE INTO scan_stats VALUES (?,?,?,?,?,?,?,?,?,?)",
        rows["scan_stats"])


def parse_new_files(conn: sqlite3.Connection, raw_dir: Path) -> dict:
    done = {r["raw_file"] for r in conn.execute("SELECT raw_file FROM parsed_files")}
    pending = sorted(
        p for p in raw_dir.glob("dt=*/batch-*.jsonl.gz")
        if p.relative_to(raw_dir).as_posix() not in done
    )
    queries = 0
    for path in pending:
        rows: dict[str, list[tuple]] = {"query_run": [], "operator_stats": [], "scan_stats": []}
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                for table, extracted in extract_rows(decode(line)).items():
                    rows[table].extend(extracted)
        with conn:  # one file is one transaction
            write_facts(conn, rows)
            conn.execute(
                "INSERT OR REPLACE INTO parsed_files VALUES (?, ?)",
                (path.relative_to(raw_dir).as_posix(),
                 datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")),
            )
        queries += len(rows["query_run"])
    return {"files": len(pending), "queries": queries}
