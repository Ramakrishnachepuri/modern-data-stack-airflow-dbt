from __future__ import annotations

from pathlib import Path

import duckdb
import pytest


def write_trips_parquet(path: Path, month: str = "2024-01", rows: int = 3, airport_col: str = "Airport_fee") -> Path:
    """Write a tiny TLC-shaped parquet file (mixed-case columns like the real files)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
              SELECT
                2::INTEGER AS VendorID,
                TIMESTAMP '{month}-01 10:00:00' + to_minutes(i::BIGINT) AS tpep_pickup_datetime,
                TIMESTAMP '{month}-01 10:15:00' + to_minutes(i::BIGINT) AS tpep_dropoff_datetime,
                1::BIGINT AS passenger_count,
                1.5 + i AS trip_distance,
                1::BIGINT AS RatecodeID,
                'N' AS store_and_fwd_flag,
                161::INTEGER AS PULocationID,
                236::INTEGER AS DOLocationID,
                1::BIGINT AS payment_type,
                10.0 AS fare_amount, 1.0 AS extra, 0.5 AS mta_tax, 2.0 AS tip_amount,
                0.0 AS tolls_amount, 1.0 AS improvement_surcharge, 17.0 AS total_amount,
                2.5 AS congestion_surcharge, 0.0 AS {airport_col}
              FROM range({rows}) t(i)
            ) TO '{path}' (FORMAT parquet)
            """
        )
    return path


@pytest.fixture
def trips_parquet(tmp_path: Path) -> Path:
    return write_trips_parquet(tmp_path / "src" / "yellow_tripdata_2024-01.parquet")


@pytest.fixture(autouse=True)
def isolated_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point every configurable path at a temp dir so tests never touch real data."""
    monkeypatch.setenv("PIPELINE_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "data" / "test.duckdb"))
    monkeypatch.setenv("PIPELINE_REPORTS_DIR", str(tmp_path / "reports"))
    return tmp_path
