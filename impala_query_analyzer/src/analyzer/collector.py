"""Collector job: list finished queries, fetch profiles, write them raw.

Safe to rerun. It asks for a window that overlaps the last one, skips query
IDs it already holds, and moves the watermark only after the raw write lands.
"""

from __future__ import annotations

import gzip
import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import store
from .sources import Source, SourceError

EPOCH = "1970-01-01T00:00:00Z"
ISO = "%Y-%m-%dT%H:%M:%SZ"


def _minus(ts: str, seconds: int) -> str:
    parsed = datetime.strptime(ts, ISO).replace(tzinfo=timezone.utc)
    return max(parsed - timedelta(seconds=seconds),
               datetime(1970, 1, 1, tzinfo=timezone.utc)).strftime(ISO)


def write_raw(raw_dir: Path, profiles: list[dict], batch_id: str) -> dict[str, str]:
    """Write profiles as gzipped JSON lines, one file per end date.

    Returns query_id -> raw file path (relative to raw_dir).
    """
    by_date: dict[str, list[dict]] = defaultdict(list)
    for profile in profiles:
        by_date[profile["end_time"][:10]].append(profile)

    written: dict[str, str] = {}
    for dt, batch in by_date.items():
        rel = f"dt={dt}/batch-{batch_id}.jsonl.gz"
        path = raw_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        with gzip.open(tmp, "wt", encoding="utf-8") as fh:
            for profile in batch:
                fh.write(json.dumps(profile) + "\n")
        tmp.replace(path)  # readers never see a half-written file
        for profile in batch:
            written[profile["query_id"]] = rel
    return written


def collect(source: Source, conn: sqlite3.Connection, raw_dir: Path,
            overlap_seconds: int = 120) -> dict:
    watermark = store.get_state(conn, "watermark", EPOCH)
    since = _minus(watermark, overlap_seconds)

    listed = source.list_finished(since)
    known = {r["query_id"] for r in conn.execute("SELECT query_id FROM collected")}
    todo = [q for q in listed if q["query_id"] not in known]

    profiles, failed = [], []
    for query in todo:
        try:
            profiles.append(source.fetch_profile(query["query_id"]))
        except SourceError:
            failed.append(query["query_id"])  # the next run's overlap retries it

    if profiles:
        batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        written = write_raw(raw_dir, profiles, batch_id)
        with conn:
            conn.executemany(
                "INSERT OR IGNORE INTO collected (query_id, end_time, raw_file) VALUES (?, ?, ?)",
                [(p["query_id"], p["end_time"], written[p["query_id"]]) for p in profiles],
            )
            # Never move past a query that failed to fetch.
            safe = [p["end_time"] for p in profiles]
            if failed:
                first_failed = min(q["end_time"] for q in todo if q["query_id"] in failed)
                safe = [t for t in safe if t < first_failed]
            if safe:
                store.set_state(conn, "watermark", max(max(safe), watermark))

    return {
        "listed": len(listed),
        "skipped_known": len(listed) - len(todo),
        "collected": len(profiles),
        "failed": len(failed),
        "watermark": store.get_state(conn, "watermark", EPOCH),
    }
