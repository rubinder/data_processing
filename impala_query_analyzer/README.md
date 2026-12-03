# Impala query analyzer (demo)

Collects Impala query profiles, parses them into fact tables, and flags what to
optimize first. It also reports how far back queries on each table reach, which
is the evidence needed to size a hot cache layer in front of Impala.

This is a working demo, not a production service. It runs end to end on a
laptop against a mock Impala coordinator that serves synthetic data. No real
cluster, table or user appears anywhere in it.

## Run it

Needs Python 3.10 or later. The pipeline itself uses only the standard library.

```bash
make demo          # start the mock source, run the pipeline twice, print the report
```

For the tests and the read API:

```bash
make install       # fastapi, uvicorn, httpx, pytest
make test
make demo && make serve     # then open http://127.0.0.1:8000/docs
```

## What the demo prints

```
Top query shapes by total time
fingerprint     runs   total s   p95 s  rules
25b4529bdfb5      13      3309   370.9  no_partition_pruning
3d282a8464da      34      1034    44.6  spill
111be239bbff      52       976    31.9  skew
...

How far back queries reach, per table (days)
table                     runs   p50   p95   max
sales.client_revenue       185     7    30    90
sales.trades               149    30   730   730
```

Exact numbers shift between runs because the mock dates its queries from the
current time.

## How it works

```
mock Impala  ->  collector  ->  raw profiles  ->  parser  ->  fact tables
(HTTP GET)       (polls)        (gzip JSONL,      (strips     (SQLite)
                                 by date)          literals)       |
                                                   rules + rollups -+-> report / read API
```

| Job | Module | What it does |
|---|---|---|
| Collector | `collector.py` | Lists queries finished since the watermark (with overlap), fetches each profile, writes them raw, then advances the watermark |
| Parser | `parser.py` | Decodes each profile, replaces SQL literals with `?`, hashes the result into a fingerprint, writes `query_run`, `operator_stats`, `scan_stats` |
| Rules | `rules.py` | Six SQL rules that write to `finding`: stale statistics, skew, no partition pruning, small files, spill to disk, admission wait |
| Rollups | `rollups.py` | Daily totals and percentiles per fingerprint, and lookback range per table |
| Retention | `rollups.py` | Drops raw date partitions older than the retention window |
| Read API | `api.py` | Read-only FastAPI app over the tables |

Every job is safe to rerun. The collector dedupes on query ID and holds the
watermark behind any profile it failed to fetch. The parser upserts on primary
keys. Rules and rollups rebuild their tables.

## Commands

```bash
python -m analyzer mock-source   # serve synthetic query pages on port 25000
python -m analyzer collect
python -m analyzer parse
python -m analyzer rules
python -m analyzer rollup
python -m analyzer purge
python -m analyzer run-all       # collect, parse, rules, rollup
python -m analyzer report
python -m analyzer serve         # read API on port 8000
```

Set `PYTHONPATH=src` or run `make install` first.

| Variable | Default | Meaning |
|---|---|---|
| `ANALYZER_SOURCE_URL` | `http://127.0.0.1:25000` | Coordinator base URL |
| `ANALYZER_DATA_DIR` | `data` | Raw store and database location |
| `ANALYZER_OVERLAP_SECONDS` | `120` | How far each poll reaches back before the watermark |
| `ANALYZER_RAW_RETENTION_DAYS` | `30` | Age at which raw partitions are purged |

## Read API

| Endpoint | Returns |
|---|---|
| `GET /health` | Row counts and the current watermark |
| `GET /queries/{id}` | One run with its operators, scans and findings |
| `GET /fingerprints/top?by=total_time&days=7&limit=10` | Worst query shapes; `by` is `total_time`, `runs` or `p95` |
| `GET /tables` | Usage and lookback for every table |
| `GET /tables/{name}/usage` | Usage and lookback for one table |
| `GET /findings?rule=&since=YYYY-MM-DD&limit=` | Findings, newest first |

## What is simplified

| Demo | A real deployment |
|---|---|
| Mock coordinator with an invented JSON profile | Impala's real profile, which needs its own decoder in `parser.decode` |
| One source: coordinator debug pages | Also Cloudera Manager's API or Impala's query history tables, behind the same `Source` interface |
| SQLite fact tables | Parquet on HDFS, queried through Impala |
| Local gzip files for raw profiles | HDFS, with access restricted because raw profiles hold SQL literals |
| No authentication | Kerberos or the site's standard, with a read-only service account |
| Run by hand or `make demo` | The site's existing scheduler |
| Thresholds picked for the synthetic data | Thresholds tuned against the real workload |

## Layout

```
src/analyzer/   pipeline, mock source, read API, CLI
tests/          end-to-end tests against an in-process mock
scripts/demo.sh one-command demo
```
