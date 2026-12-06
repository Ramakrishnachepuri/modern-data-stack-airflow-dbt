"""Central configuration for the NYC TLC ELT pipeline.

Every path and URL can be overridden with an environment variable so the same
code runs unchanged on a laptop, inside the Airflow containers, and in CI.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

_MONTH_RE = re.compile(r"^(?P<year>\d{4})-(?P<month>0[1-9]|1[0-2])$")


@dataclass(frozen=True)
class Settings:
    """Runtime settings resolved from the environment."""

    data_dir: Path
    duckdb_path: Path
    dbt_project_dir: Path
    reports_dir: Path
    tlc_base_url: str

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"


def get_settings() -> Settings:
    data_dir = Path(os.getenv("PIPELINE_DATA_DIR", PROJECT_ROOT / "data"))
    return Settings(
        data_dir=data_dir,
        duckdb_path=Path(os.getenv("DUCKDB_PATH", data_dir / "warehouse" / "nyc_taxi.duckdb")),
        dbt_project_dir=Path(os.getenv("DBT_PROJECT_DIR", PROJECT_ROOT / "dbt")),
        reports_dir=Path(os.getenv("PIPELINE_REPORTS_DIR", PROJECT_ROOT / "reports")),
        tlc_base_url=os.getenv("TLC_BASE_URL", TLC_BASE_URL).rstrip("/"),
    )


def validate_month(month: str) -> str:
    """Validate a ``YYYY-MM`` partition key and return it unchanged.

    Yellow taxi parquet files are published from 2009-01 onwards.
    """
    match = _MONTH_RE.match(month or "")
    if not match:
        raise ValueError(f"month must look like YYYY-MM, got {month!r}")
    if int(match.group("year")) < 2009:
        raise ValueError(f"yellow taxi data starts in 2009-01, got {month!r}")
    return month


def month_bounds(month: str) -> tuple[str, str]:
    """Return the [start, end) ISO dates for a ``YYYY-MM`` month."""
    validate_month(month)
    year, mon = (int(part) for part in month.split("-"))
    next_year, next_mon = (year + 1, 1) if mon == 12 else (year, mon + 1)
    return f"{year:04d}-{mon:02d}-01", f"{next_year:04d}-{next_mon:02d}-01"


def trip_file_name(month: str) -> str:
    return f"yellow_tripdata_{validate_month(month)}.parquet"
