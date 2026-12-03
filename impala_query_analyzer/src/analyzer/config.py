"""Settings, read from environment variables with demo-friendly defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    source_url: str
    overlap_seconds: int
    raw_retention_days: int

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def db_path(self) -> Path:
        return self.data_dir / "analyzer.db"


def load() -> Settings:
    return Settings(
        data_dir=Path(os.environ.get("ANALYZER_DATA_DIR", "data")),
        source_url=os.environ.get("ANALYZER_SOURCE_URL", "http://127.0.0.1:25000"),
        overlap_seconds=int(os.environ.get("ANALYZER_OVERLAP_SECONDS", "120")),
        raw_retention_days=int(os.environ.get("ANALYZER_RAW_RETENTION_DAYS", "30")),
    )
