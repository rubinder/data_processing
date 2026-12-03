"""Optional read-only API over the analyzer tables."""

from __future__ import annotations

import sqlite3
from datetime import date, timedelta

from fastapi import FastAPI, HTTPException, Query

from . import config, store


def _rows(cursor: sqlite3.Cursor) -> list[dict]:
    return [dict(r) for r in cursor.fetchall()]


def create_app(db_path: str | None = None) -> FastAPI:
    path = db_path or str(config.load().db_path)
    app = FastAPI(title="Impala query analyzer", version="0.1.0")

    def db() -> sqlite3.Connection:
        return store.connect(path)

    @app.get("/health")
    def health() -> dict:
        conn = db()
        return {
            "status": "ok",
            "queries": conn.execute("SELECT COUNT(*) FROM query_run").fetchone()[0],
            "findings": conn.execute("SELECT COUNT(*) FROM finding").fetchone()[0],
            "watermark": store.get_state(conn, "watermark", ""),
        }

    @app.get("/queries/{query_id}")
    def query(query_id: str) -> dict:
        conn = db()
        run = conn.execute("SELECT * FROM query_run WHERE query_id = ?", (query_id,)).fetchone()
        if run is None:
            raise HTTPException(status_code=404, detail="Unknown query id")
        return {
            "run": dict(run),
            "operators": _rows(conn.execute(
                "SELECT * FROM operator_stats WHERE query_id = ? ORDER BY op_id", (query_id,))),
            "scans": _rows(conn.execute(
                "SELECT * FROM scan_stats WHERE query_id = ?", (query_id,))),
            "findings": _rows(conn.execute(
                "SELECT rule, severity, detail, fix FROM finding WHERE query_id = ?",
                (query_id,))),
        }

    @app.get("/fingerprints/top")
    def top_fingerprints(
        by: str = Query("total_time", pattern="^(total_time|runs|p95)$"),
        days: int = Query(7, ge=1, le=365),
        limit: int = Query(10, ge=1, le=100),
    ) -> list[dict]:
        order = {"total_time": "total_ms", "runs": "runs", "p95": "p95_ms"}[by]
        since = (date.today() - timedelta(days=days)).isoformat()
        return _rows(db().execute(
            f"""
            SELECT f.fingerprint,
                   MAX(f.sample_sql) AS sample_sql,
                   SUM(f.runs) AS runs,
                   SUM(f.total_ms) AS total_ms,
                   MAX(f.p95_ms) AS p95_ms,
                   (SELECT GROUP_CONCAT(DISTINCT rule) FROM finding x
                     WHERE x.fingerprint = f.fingerprint AND x.dt >= ?) AS rules
            FROM fingerprint_daily f
            WHERE f.dt >= ?
            GROUP BY f.fingerprint
            ORDER BY {order} DESC
            LIMIT ?
            """,
            (since, since, limit)))

    @app.get("/tables")
    def tables() -> list[dict]:
        return _rows(db().execute("SELECT * FROM table_usage ORDER BY runs DESC"))

    @app.get("/tables/{table_name}/usage")
    def table_usage(table_name: str) -> dict:
        row = db().execute(
            "SELECT * FROM table_usage WHERE table_name = ?", (table_name,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Unknown table")
        return dict(row)

    @app.get("/findings")
    def findings(
        rule: str | None = None,
        since: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
        limit: int = Query(50, ge=1, le=500),
    ) -> list[dict]:
        clauses, params = [], []
        if rule:
            clauses.append("rule = ?")
            params.append(rule)
        if since:
            clauses.append("dt >= ?")
            params.append(since)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return _rows(db().execute(
            f"SELECT * FROM finding {where} ORDER BY dt DESC, query_id LIMIT ?",
            (*params, limit)))

    return app


app = create_app()
