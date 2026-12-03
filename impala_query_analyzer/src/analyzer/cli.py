"""Command line entry point: python -m analyzer <command>."""

from __future__ import annotations

import argparse
import json
import sqlite3

from . import collector, config, mock_impala, parser, rollups, rules, store
from .sources import CoordinatorSource


def _report(conn: sqlite3.Connection) -> str:
    lines = []
    total = conn.execute("SELECT COUNT(*) FROM query_run").fetchone()[0]
    lines.append(f"Queries analyzed: {total}")

    lines.append("\nTop query shapes by total time")
    lines.append(f"{'fingerprint':<14}{'runs':>6}{'total s':>10}{'p95 s':>8}  rules")
    for r in conn.execute(
        """
        SELECT f.fingerprint, SUM(f.runs) AS runs, SUM(f.total_ms) AS total_ms,
               MAX(f.p95_ms) AS p95_ms,
               (SELECT GROUP_CONCAT(DISTINCT rule) FROM finding x
                 WHERE x.fingerprint = f.fingerprint) AS rules
        FROM fingerprint_daily f GROUP BY f.fingerprint ORDER BY total_ms DESC LIMIT 7
        """
    ):
        lines.append(f"{r['fingerprint']:<14}{r['runs']:>6}{r['total_ms'] / 1000:>10.0f}"
                     f"{r['p95_ms'] / 1000:>8.1f}  {r['rules'] or '-'}")

    lines.append("\nFindings by rule")
    for r in conn.execute(
        "SELECT rule, severity, COUNT(*) AS n, MIN(fix) AS fix FROM finding "
        "GROUP BY rule, severity ORDER BY n DESC"
    ):
        lines.append(f"{r['rule']:<22}{r['severity']:<8}{r['n']:>5}  {r['fix']}")

    lines.append("\nHow far back queries reach, per table (days)")
    lines.append(f"{'table':<24}{'runs':>6}{'p50':>6}{'p95':>6}{'max':>6}")
    for r in conn.execute("SELECT * FROM table_usage ORDER BY runs DESC"):
        lines.append(f"{r['table_name']:<24}{r['runs']:>6}{r['p50_lookback_days']:>6}"
                     f"{r['p95_lookback_days']:>6}{r['max_lookback_days']:>6}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="analyzer", description=__doc__)
    sub = ap.add_subparsers(dest="command", required=True)
    mock = sub.add_parser("mock-source", help="serve synthetic Impala query pages")
    mock.add_argument("--port", type=int, default=25000)
    mock.add_argument("--queries", type=int, default=400)
    mock.add_argument("--seed", type=int, default=7)
    sub.add_parser("collect", help="fetch new profiles into the raw store")
    sub.add_parser("parse", help="parse raw profiles into fact tables")
    sub.add_parser("rules", help="rebuild findings")
    sub.add_parser("rollup", help="rebuild rollups")
    sub.add_parser("purge", help="delete raw partitions past retention")
    sub.add_parser("run-all", help="collect, parse, rules, rollup")
    sub.add_parser("report", help="print the top offenders")
    serve = sub.add_parser("serve", help="run the read API")
    serve.add_argument("--port", type=int, default=8000)
    args = ap.parse_args(argv)

    settings = config.load()

    if args.command == "mock-source":
        server = mock_impala.make_server(port=args.port, n=args.queries, seed=args.seed)
        print(f"Mock Impala coordinator on http://127.0.0.1:{args.port} "
              f"({args.queries} synthetic queries)")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        return 0

    if args.command == "serve":
        import uvicorn

        from .api import create_app
        uvicorn.run(create_app(str(settings.db_path)), host="127.0.0.1", port=args.port)
        return 0

    conn = store.connect(settings.db_path)
    source = CoordinatorSource(settings.source_url)
    steps = {
        "collect": lambda: collector.collect(
            source, conn, settings.raw_dir, settings.overlap_seconds),
        "parse": lambda: parser.parse_new_files(conn, settings.raw_dir),
        "rules": lambda: rules.run_rules(conn),
        "rollup": lambda: rollups.build_rollups(conn),
        "purge": lambda: {"removed": rollups.purge_old(
            settings.raw_dir, settings.raw_retention_days)},
    }
    if args.command == "report":
        print(_report(conn))
    elif args.command == "run-all":
        for name in ("collect", "parse", "rules", "rollup"):
            print(f"{name}: {json.dumps(steps[name]())}")
    else:
        print(f"{args.command}: {json.dumps(steps[args.command]())}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
