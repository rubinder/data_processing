"""Rules job: SQL over the fact tables that writes findings.

Each rule is one SELECT returning (query_id, severity, detail). Thresholds are
starting points to tune against a real workload.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass


@dataclass(frozen=True)
class Rule:
    name: str
    fix: str
    sql: str


RULES = [
    Rule(
        "stale_stats",
        "Run COMPUTE STATS on the scanned tables.",
        """
        SELECT o.query_id,
               'high' AS severity,
               'Estimated ' || o.est_rows || ' rows, actual ' || o.rows || ' at ' || o.operator
                 AS detail
        FROM operator_stats o
        WHERE o.operator LIKE '%SCAN%'
          AND o.rows > 100000
          AND (o.rows > 10 * o.est_rows OR o.est_rows > 10 * o.rows)
        UNION
        SELECT s.query_id, 'high', 'Table ' || s.table_name || ' has no statistics'
        FROM scan_stats s WHERE s.stats_missing = 1
        """,
    ),
    Rule(
        "skew",
        "Check the join or grouping key for skew, and the slow host.",
        """
        SELECT query_id, 'medium' AS severity,
               operator || ' max ' || max_time_ms || ' ms vs average ' || avg_time_ms || ' ms'
                 AS detail
        FROM operator_stats
        WHERE hosts > 1 AND max_time_ms > 1000 AND max_time_ms > 5 * avg_time_ms
        """,
    ),
    Rule(
        "no_partition_pruning",
        "Filter on the partition column, or route the query to a batch path.",
        """
        SELECT query_id, 'high' AS severity,
               'Read ' || partitions_read || ' of ' || partitions_total
                 || ' partitions in ' || table_name AS detail
        FROM scan_stats
        WHERE partitions_total >= 30 AND partitions_read >= 0.9 * partitions_total
        """,
    ),
    Rule(
        "small_files",
        "Compact the table into larger Parquet files.",
        """
        SELECT query_id, 'medium' AS severity,
               files || ' files averaging ' || (bytes_read / files / 1048576)
                 || ' MB in ' || table_name AS detail
        FROM scan_stats
        WHERE files > 1000 AND bytes_read / files < 16 * 1048576
        """,
    ),
    Rule(
        "spill",
        "Raise the memory limit, or cut rows before the join or aggregate.",
        """
        SELECT query_id, 'medium' AS severity,
               operator || ' spilled to disk at ' || (peak_mem_bytes / 1073741824) || ' GB'
                 AS detail
        FROM operator_stats WHERE spilled = 1
        """,
    ),
    Rule(
        "admission_wait",
        "Review the pool's limits and schedule, or serve this from the cache layer.",
        """
        SELECT query_id, 'low' AS severity,
               'Queued ' || admission_wait_ms || ' ms of ' || duration_ms
                 || ' ms total in pool ' || pool AS detail
        FROM query_run
        WHERE admission_wait_ms > 5000 AND admission_wait_ms > 0.3 * duration_ms
        """,
    ),
]


def run_rules(conn: sqlite3.Connection) -> dict[str, int]:
    """Rebuild the finding table from scratch. Rerunning gives the same result."""
    counts: dict[str, int] = {}
    with conn:
        conn.execute("DELETE FROM finding")
        for rule in RULES:
            conn.execute(
                f"""
                INSERT OR REPLACE INTO finding
                    (query_id, rule, severity, detail, fix, fingerprint, dt)
                SELECT hits.query_id, ?, hits.severity, hits.detail, ?, q.fingerprint, q.dt
                FROM ({rule.sql}) AS hits
                JOIN query_run q ON q.query_id = hits.query_id
                """,
                (rule.name, rule.fix),
            )
    for row in conn.execute("SELECT rule, COUNT(*) AS n FROM finding GROUP BY rule"):
        counts[row["rule"]] = row["n"]
    return counts
