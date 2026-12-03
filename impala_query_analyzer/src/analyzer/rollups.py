"""Rollup and retention jobs."""

from __future__ import annotations

import math
import shutil
import sqlite3
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path


def percentile(values: list[int], pct: float) -> int:
    """Nearest-rank percentile. `values` must be non-empty."""
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100 * len(ordered)))
    return ordered[rank - 1]


def build_rollups(conn: sqlite3.Connection) -> dict[str, int]:
    """Rebuild both rollup tables from the facts."""
    by_fp: dict[tuple[str, str], list[int]] = defaultdict(list)
    sample: dict[str, str] = {}
    for row in conn.execute("SELECT dt, fingerprint, sql_normalized, duration_ms FROM query_run"):
        by_fp[(row["dt"], row["fingerprint"])].append(row["duration_ms"])
        sample[row["fingerprint"]] = row["sql_normalized"]

    lookbacks: dict[str, list[int]] = defaultdict(list)
    bytes_read: dict[str, int] = defaultdict(int)
    for row in conn.execute("SELECT table_name, lookback_days, bytes_read FROM scan_stats"):
        lookbacks[row["table_name"]].append(row["lookback_days"])
        bytes_read[row["table_name"]] += row["bytes_read"]

    with conn:
        conn.execute("DELETE FROM fingerprint_daily")
        conn.executemany(
            "INSERT INTO fingerprint_daily VALUES (?,?,?,?,?,?,?)",
            [(dt, fp, sample[fp], len(d), sum(d), percentile(d, 50), percentile(d, 95))
             for (dt, fp), d in by_fp.items()],
        )
        conn.execute("DELETE FROM table_usage")
        conn.executemany(
            "INSERT INTO table_usage VALUES (?,?,?,?,?,?)",
            [(t, len(d), percentile(d, 50), percentile(d, 95), max(d), bytes_read[t])
             for t, d in lookbacks.items()],
        )
    return {"fingerprint_days": len(by_fp), "tables": len(lookbacks)}


def purge_old(raw_dir: Path, retention_days: int, today: date | None = None) -> list[str]:
    """Delete raw date partitions older than the retention window."""
    cutoff = (today or date.today()) - timedelta(days=retention_days)
    removed = []
    for part in sorted(raw_dir.glob("dt=*")):
        try:
            part_date = date.fromisoformat(part.name[3:])
        except ValueError:
            continue
        if part_date < cutoff:
            shutil.rmtree(part)
            removed.append(part.name)
    return removed
