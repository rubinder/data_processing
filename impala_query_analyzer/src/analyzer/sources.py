"""Where the collector gets its data.

CoordinatorSource talks to an Impala coordinator's debug web pages using plain
scheduled HTTP GETs. A Cloudera Manager or query-history-table source would
implement the same two methods.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Protocol


class Source(Protocol):
    def list_finished(self, since: str) -> list[dict]:
        """Queries that finished after `since` (ISO-8601 UTC), oldest first."""

    def fetch_profile(self, query_id: str) -> dict:
        """The full profile for one query."""


class SourceError(RuntimeError):
    pass


class CoordinatorSource:
    def __init__(self, base_url: str, timeout: float = 10.0, retries: int = 3,
                 backoff: float = 0.5) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.retries = retries
        self.backoff = backoff

    def _get(self, path: str) -> dict:
        url = f"{self.base_url}{path}"
        last: Exception | None = None
        for attempt in range(self.retries):
            try:
                with urllib.request.urlopen(url, timeout=self.timeout) as resp:
                    return json.loads(resp.read())
            except urllib.error.HTTPError as exc:
                if exc.code < 500:  # a 404 will not get better on retry
                    raise SourceError(f"GET {url} returned {exc.code}") from exc
                last = exc
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
                last = exc
            time.sleep(self.backoff * (2**attempt))
        raise SourceError(f"GET {url} failed after {self.retries} attempts: {last}")

    def list_finished(self, since: str) -> list[dict]:
        body = self._get("/queries?json")
        finished = [q for q in body.get("completed_queries", []) if q["end_time"] > since]
        return sorted(finished, key=lambda q: q["end_time"])

    def fetch_profile(self, query_id: str) -> dict:
        quoted = urllib.parse.quote(query_id, safe="")
        return self._get(f"/query_profile?query_id={quoted}&json")["profile"]
