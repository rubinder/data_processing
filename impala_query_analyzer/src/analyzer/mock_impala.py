"""A stand-in for an Impala coordinator's debug web pages.

It serves two endpoints shaped like the real ones:

    GET /queries?json                       -> list of completed queries
    GET /query_profile?query_id=<id>&json   -> one query's profile

The profile body is a simplified JSON document, not Impala's real profile
format. Swapping in a real cluster means writing a new decoder in parser.py;
the rest of the pipeline does not change.

All data is synthetic. Table names, users and numbers are invented.
"""

from __future__ import annotations

import json
import random
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

GB = 1024**3
MB = 1024**2

# Each template is one recurring workload. "problem" plants a defect that the
# rules job should find.
TEMPLATES = [
    {
        "name": "daily_revenue_dashboard",
        "sql": "SELECT client_id, SUM(revenue) FROM sales.client_revenue "
        "WHERE trade_date >= '{d0}' AND region = '{region}' GROUP BY client_id",
        "table": "sales.client_revenue",
        "weight": 40,
        "lookbacks": [1, 7, 7, 7, 30],
        "base_ms": 900,
        "problem": None,
    },
    {
        "name": "client_hit_rate",
        "sql": "SELECT c.client_name, COUNT(*) FROM sales.trades t JOIN ref.clients c "
        "ON t.client_id = c.client_id WHERE t.trade_date >= '{d0}' "
        "AND t.desk IN ('{desk}', 'RATES') GROUP BY c.client_name",
        "table": "sales.trades",
        "weight": 20,
        "lookbacks": [7, 30, 30, 90],
        "base_ms": 4_000,
        "problem": "stale_stats",
    },
    {
        "name": "full_history_export",
        "sql": "SELECT * FROM sales.trades WHERE notional > {n} AND status = '{status}'",
        "table": "sales.trades",
        "weight": 5,
        "lookbacks": [730],
        "base_ms": 95_000,
        "problem": "no_partition_pruning",
    },
    {
        "name": "volume_by_product",
        "sql": "SELECT product, SUM(notional) FROM sales.trades "
        "WHERE trade_date BETWEEN '{d0}' AND '{d1}' GROUP BY product",
        "table": "sales.trades",
        "weight": 12,
        "lookbacks": [30, 90, 365],
        "base_ms": 12_000,
        "problem": "skew",
    },
    {
        "name": "quote_to_trade_join",
        "sql": "SELECT q.quote_id, t.trade_id FROM mkt.quotes q JOIN sales.trades t "
        "ON q.quote_id = t.quote_id WHERE q.quote_date >= '{d0}' LIMIT {n}",
        "table": "mkt.quotes",
        "weight": 8,
        "lookbacks": [7, 30],
        "base_ms": 30_000,
        "problem": "spill",
    },
    {
        "name": "intraday_quotes_scan",
        "sql": "SELECT symbol, AVG(mid) FROM mkt.quotes_intraday "
        "WHERE quote_date = '{d0}' AND symbol = '{sym}' GROUP BY symbol",
        "table": "mkt.quotes_intraday",
        "weight": 10,
        "lookbacks": [1, 1, 3],
        "base_ms": 7_000,
        "problem": "small_files",
    },
    {
        "name": "month_end_report",
        "sql": "SELECT desk, SUM(revenue) FROM sales.client_revenue "
        "WHERE trade_date >= '{d0}' GROUP BY desk ORDER BY 2 DESC LIMIT {n}",
        "table": "sales.client_revenue",
        "weight": 5,
        "lookbacks": [30, 90],
        "base_ms": 6_000,
        "problem": "admission_wait",
    },
]

PARTITIONS_TOTAL = 730  # two years of daily partitions


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_profile(rng: random.Random, seq: int, now: datetime, hours: int) -> dict:
    tpl = rng.choices(TEMPLATES, weights=[t["weight"] for t in TEMPLATES])[0]
    problem = tpl["problem"]
    lookback = rng.choice(tpl["lookbacks"])
    exec_ms = int(tpl["base_ms"] * rng.uniform(0.7, 1.4) * (1 + lookback / 400))
    planning_ms = rng.randint(20, 200)
    admission_ms = rng.randint(0, 150)
    if problem == "admission_wait":
        admission_ms = int(exec_ms * rng.uniform(0.8, 2.5)) + 6_000
    fetch_ms = rng.randint(5, 300)
    duration_ms = planning_ms + admission_ms + exec_ms + fetch_ms

    end = now - timedelta(seconds=rng.uniform(1, hours * 3600))
    start = end - timedelta(milliseconds=duration_ms)
    d1 = start.date()
    d0 = d1 - timedelta(days=lookback)

    sql = tpl["sql"].format(
        d0=d0.isoformat(),
        d1=d1.isoformat(),
        region=rng.choice(["AMER", "EMEA", "APAC"]),
        desk=rng.choice(["CREDIT", "FX", "EQUITIES"]),
        status=rng.choice(["DONE", "CANCELLED", "AMENDED"]),
        sym=rng.choice(["AAA", "BBB", "CCC", "DDD"]),
        n=rng.choice([100, 1000, 50000, 1000000]),
    )

    partitions_read = PARTITIONS_TOTAL if problem == "no_partition_pruning" else lookback
    rows = int(partitions_read * rng.uniform(40_000, 60_000))
    files = partitions_read * rng.randint(4, 8)
    bytes_read = files * rng.randint(180, 256) * MB
    if problem == "small_files":
        files = partitions_read * rng.randint(9_000, 14_000)
        bytes_read = files * rng.randint(1, 3) * MB

    hosts = 12
    scan_avg = int(exec_ms * 0.45)
    scan_max = int(scan_avg * rng.uniform(1.1, 1.6))
    join_avg = int(exec_ms * 0.35)
    join_max = int(join_avg * rng.uniform(1.1, 1.6))
    if problem == "skew":
        join_max = int(join_avg * rng.uniform(8, 20))
    est_rows = int(rows * rng.uniform(0.7, 1.3))
    stats_missing = False
    if problem == "stale_stats":
        est_rows = max(1, rows // rng.randint(500, 5000))
        stats_missing = rng.random() < 0.6
    spilled = problem == "spill" and rng.random() < 0.8
    agg_mem = rng.randint(1, 4) * GB
    join_mem = (rng.randint(18, 30) if problem == "spill" else rng.randint(1, 6)) * GB

    operators = [
        {"id": 0, "operator": "00:SCAN HDFS", "hosts": hosts, "avg_time_ms": scan_avg,
         "max_time_ms": scan_max, "rows": rows, "est_rows": est_rows,
         "peak_mem_bytes": 512 * MB, "spilled": False},
        {"id": 1, "operator": "02:HASH JOIN", "hosts": hosts, "avg_time_ms": join_avg,
         "max_time_ms": join_max, "rows": rows // 3, "est_rows": max(1, est_rows // 3),
         "peak_mem_bytes": join_mem, "spilled": spilled},
        {"id": 2, "operator": "03:AGGREGATE", "hosts": hosts, "avg_time_ms": int(exec_ms * 0.15),
         "max_time_ms": int(exec_ms * 0.2), "rows": rows // 500, "est_rows": max(1, est_rows // 500),
         "peak_mem_bytes": agg_mem, "spilled": False},
        {"id": 3, "operator": "04:EXCHANGE", "hosts": 1, "avg_time_ms": int(exec_ms * 0.05),
         "max_time_ms": int(exec_ms * 0.05), "rows": rows // 500, "est_rows": max(1, est_rows // 500),
         "peak_mem_bytes": 64 * MB, "spilled": False},
    ]

    return {
        "query_id": f"{rng.getrandbits(64):016x}:{seq:016x}",
        "stmt": sql,
        "effective_user": rng.choice(["svc_dashboard", "svc_reports", "analyst_01", "analyst_02"]),
        "resource_pool": "root.reports" if problem == "admission_wait" else rng.choice(
            ["root.dashboards", "root.adhoc"]),
        "state": "FINISHED",
        "start_time": _iso(start),
        "end_time": _iso(end),
        "rows_returned": rows // 500,
        "timeline": {"planning_ms": planning_ms, "admission_wait_ms": admission_ms,
                     "exec_ms": exec_ms, "client_fetch_ms": fetch_ms},
        "summary": operators,
        "scans": [{
            "table": tpl["table"],
            "partitions_read": partitions_read,
            "partitions_total": PARTITIONS_TOTAL,
            "files": files,
            "bytes_read": bytes_read,
            "min_date": d0.isoformat(),
            "max_date": d1.isoformat(),
            "stats_missing": stats_missing,
        }],
    }


def build_queries(n: int = 400, seed: int = 7, now: datetime | None = None,
                  hours: int = 72) -> dict[str, dict]:
    """Return n synthetic profiles keyed by query ID, finished within the last `hours`."""
    now = now or datetime.now(timezone.utc)
    rng = random.Random(seed)
    profiles = (_build_profile(rng, i + 1, now, hours) for i in range(n))
    return {p["query_id"]: p for p in profiles}


class _Handler(BaseHTTPRequestHandler):
    queries: dict[str, dict] = {}

    def log_message(self, *args) -> None:  # keep the demo output quiet
        return

    def _send(self, status: int, body: dict) -> None:
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:
        url = urlparse(self.path)
        params = parse_qs(url.query, keep_blank_values=True)
        if url.path == "/queries":
            listing = [
                {k: p[k] for k in ("query_id", "stmt", "effective_user", "resource_pool",
                                    "state", "start_time", "end_time")}
                for p in sorted(self.queries.values(), key=lambda p: p["end_time"], reverse=True)
            ]
            self._send(200, {"completed_queries": listing, "num_in_flight_queries": 0})
        elif url.path == "/query_profile":
            query_id = params.get("query_id", [""])[0]
            profile = self.queries.get(query_id)
            if profile is None:
                self._send(404, {"error": f"Unknown query id: {query_id}"})
            else:
                self._send(200, {"query_id": query_id, "profile": profile})
        else:
            self._send(404, {"error": "not found"})


def make_server(host: str = "127.0.0.1", port: int = 25000, n: int = 400, seed: int = 7,
                now: datetime | None = None) -> ThreadingHTTPServer:
    handler = type("Handler", (_Handler,), {"queries": build_queries(n=n, seed=seed, now=now)})
    return ThreadingHTTPServer((host, port), handler)


def serve_in_thread(**kwargs) -> tuple[ThreadingHTTPServer, str]:
    """Start the mock on a free port. Returns the server and its base URL."""
    server = make_server(port=0, **kwargs)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    host, port = server.server_address[:2]
    return server, f"http://{host}:{port}"
