from datetime import date, datetime, timezone

import pytest
from fastapi.testclient import TestClient

from analyzer import collector, mock_impala, parser, rollups, rules, store
from analyzer.api import create_app
from analyzer.sources import CoordinatorSource, SourceError

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
N = 200


@pytest.fixture(scope="module")
def source():
    server, url = mock_impala.serve_in_thread(n=N, seed=7, now=NOW)
    yield CoordinatorSource(url, retries=1, backoff=0)
    server.shutdown()


@pytest.fixture()
def env(tmp_path):
    conn = store.connect(tmp_path / "analyzer.db")
    return conn, tmp_path / "raw", tmp_path / "analyzer.db"


def run_all(source, conn, raw):
    collector.collect(source, conn, raw)
    parser.parse_new_files(conn, raw)
    rules.run_rules(conn)
    rollups.build_rollups(conn)


def test_normalize_sql_strips_literals():
    a = "SELECT * FROM t WHERE d >= '2026-01-01' AND desk IN ('FX', 'RATES') LIMIT 100"
    b = "select *  from t where d >= '2025-06-30' and desk in ('CREDIT') limit 5"
    assert parser.fingerprint(a)[0] == parser.fingerprint(b)[0]
    assert "2026" not in parser.normalize_sql(a)
    assert "FX" not in parser.normalize_sql(a).upper().replace("FROM", "")


def test_collect_is_idempotent(source, env):
    conn, raw, _ = env
    first = collector.collect(source, conn, raw)
    second = collector.collect(source, conn, raw)
    assert first["collected"] == N
    assert second["collected"] == 0
    assert second["watermark"] == first["watermark"]
    assert conn.execute("SELECT COUNT(*) FROM collected").fetchone()[0] == N


def test_parse_is_idempotent_and_keeps_no_literals(source, env):
    conn, raw, _ = env
    collector.collect(source, conn, raw)
    assert parser.parse_new_files(conn, raw)["queries"] == N
    assert parser.parse_new_files(conn, raw)["queries"] == 0
    assert conn.execute("SELECT COUNT(*) FROM query_run").fetchone()[0] == N
    assert conn.execute("SELECT COUNT(*) FROM operator_stats").fetchone()[0] == N * 4
    leaked = conn.execute(
        "SELECT COUNT(*) FROM query_run WHERE sql_normalized LIKE '%''%'").fetchone()[0]
    assert leaked == 0
    assert conn.execute("SELECT COUNT(DISTINCT fingerprint) FROM query_run").fetchone()[0] == len(
        mock_impala.TEMPLATES)


def test_every_planted_problem_is_found(source, env):
    conn, raw, _ = env
    run_all(source, conn, raw)
    found = {r["rule"] for r in conn.execute("SELECT DISTINCT rule FROM finding")}
    assert found == {r.name for r in rules.RULES}

    # The healthy dashboard query must stay clean.
    healthy = parser.fingerprint(mock_impala.TEMPLATES[0]["sql"].format(
        d0="2026-01-01", region="AMER"))[0]
    assert conn.execute(
        "SELECT COUNT(*) FROM finding WHERE fingerprint = ?", (healthy,)).fetchone()[0] == 0

    # Every full-history export reads all partitions and must be flagged.
    export = parser.fingerprint(mock_impala.TEMPLATES[2]["sql"].format(n=1, status="DONE"))[0]
    runs = conn.execute(
        "SELECT COUNT(*) FROM query_run WHERE fingerprint = ?", (export,)).fetchone()[0]
    flagged = conn.execute(
        "SELECT COUNT(*) FROM finding WHERE fingerprint = ? AND rule = 'no_partition_pruning'",
        (export,)).fetchone()[0]
    assert runs > 0 and flagged == runs


def test_rollups_match_facts(source, env):
    conn, raw, _ = env
    run_all(source, conn, raw)
    assert conn.execute("SELECT SUM(runs) FROM fingerprint_daily").fetchone()[0] == N
    assert (conn.execute("SELECT SUM(total_ms) FROM fingerprint_daily").fetchone()[0]
            == conn.execute("SELECT SUM(duration_ms) FROM query_run").fetchone()[0])
    trades = conn.execute(
        "SELECT * FROM table_usage WHERE table_name = 'sales.trades'").fetchone()
    assert trades["max_lookback_days"] == 730
    assert trades["p50_lookback_days"] <= trades["p95_lookback_days"] <= 730


def test_percentile():
    assert rollups.percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 50) == 5
    assert rollups.percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 95) == 10
    assert rollups.percentile([42], 95) == 42


def test_purge_old(tmp_path):
    for dt in ("2026-10-01", "2026-11-29", "2026-12-01"):
        (tmp_path / f"dt={dt}").mkdir()
    removed = rollups.purge_old(tmp_path, retention_days=30, today=date(2026, 12, 1))
    assert removed == ["dt=2026-10-01"]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["dt=2026-11-29", "dt=2026-12-01"]


def test_unknown_profile_raises(source):
    with pytest.raises(SourceError):
        source.fetch_profile("does-not-exist")


def test_failed_fetch_holds_the_watermark(source, env):
    conn, raw, _ = env
    listed = source.list_finished(collector.EPOCH)
    bad = listed[50]["query_id"]

    class Flaky:
        def list_finished(self, since):
            return source.list_finished(since)

        def fetch_profile(self, query_id):
            if query_id == bad:
                raise SourceError("boom")
            return source.fetch_profile(query_id)

    result = collector.collect(Flaky(), conn, raw)
    assert result["failed"] == 1 and result["collected"] == N - 1
    assert result["watermark"] < listed[50]["end_time"]

    retry = collector.collect(source, conn, raw, overlap_seconds=0)
    assert retry["collected"] == 1
    assert conn.execute("SELECT COUNT(*) FROM collected").fetchone()[0] == N


def test_api(source, env):
    conn, raw, db_path = env
    run_all(source, conn, raw)
    client = TestClient(create_app(str(db_path)))

    health = client.get("/health").json()
    assert health["queries"] == N and health["findings"] > 0

    top = client.get("/fingerprints/top", params={"days": 365, "limit": 3}).json()
    assert len(top) == 3
    assert top[0]["total_ms"] >= top[1]["total_ms"] >= top[2]["total_ms"]

    finding = client.get("/findings", params={"rule": "spill", "limit": 1}).json()[0]
    detail = client.get(f"/queries/{finding['query_id']}").json()
    assert detail["run"]["query_id"] == finding["query_id"]
    assert any(f["rule"] == "spill" for f in detail["findings"])
    assert len(detail["operators"]) == 4

    usage = client.get("/tables/sales.trades/usage").json()
    assert usage["max_lookback_days"] == 730

    assert client.get("/queries/nope").status_code == 404
    assert client.get("/tables/nope/usage").status_code == 404
    assert client.get("/fingerprints/top", params={"by": "drop table"}).status_code == 422
