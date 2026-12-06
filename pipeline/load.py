"""Load step: copy a landed parquet file into the DuckDB ``raw`` schema.

The raw table keeps the source columns (normalised to snake_case) plus lineage
columns. Loading is a partition overwrite keyed on ``source_month``: the month
is deleted and re-inserted inside one transaction, so re-running or
backfilling a month never duplicates rows.

TLC schemas drift over the years (``Airport_fee`` vs ``airport_fee``, the 2025
``cbd_congestion_fee`` column, ...). Columns are matched case-insensitively
against a fixed contract; missing columns load as NULL and unknown extra
columns are ignored (and logged).
"""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from pipeline.config import get_settings, validate_month

log = logging.getLogger(__name__)

RAW_SCHEMA = "raw"
RAW_TABLE = f"{RAW_SCHEMA}.yellow_trips"

# Target column -> DuckDB type. Order defines the raw table layout.
RAW_COLUMNS: dict[str, str] = {
    "vendorid": "INTEGER",
    "tpep_pickup_datetime": "TIMESTAMP",
    "tpep_dropoff_datetime": "TIMESTAMP",
    "passenger_count": "BIGINT",
    "trip_distance": "DOUBLE",
    "ratecodeid": "BIGINT",
    "store_and_fwd_flag": "VARCHAR",
    "pulocationid": "INTEGER",
    "dolocationid": "INTEGER",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "airport_fee": "DOUBLE",
    "cbd_congestion_fee": "DOUBLE",
}
LINEAGE_COLUMNS = {"source_month": "VARCHAR", "source_file": "VARCHAR", "loaded_at": "TIMESTAMP"}


def _create_raw_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    cols = ",\n  ".join(f"{name} {dtype}" for name, dtype in {**RAW_COLUMNS, **LINEAGE_COLUMNS}.items())
    con.execute(f"CREATE TABLE IF NOT EXISTS {RAW_TABLE} (\n  {cols}\n)")


def build_select(parquet_columns: list[str]) -> str:
    """Build the SELECT list mapping source columns onto the raw contract."""
    by_lower = {c.lower(): c for c in parquet_columns}
    exprs = []
    for name, dtype in RAW_COLUMNS.items():
        src = by_lower.get(name)
        if src is None:
            exprs.append(f"CAST(NULL AS {dtype}) AS {name}")
        else:
            exprs.append(f'TRY_CAST("{src}" AS {dtype}) AS {name}')
    extra = sorted(set(by_lower) - set(RAW_COLUMNS))
    if extra:
        log.warning("Ignoring columns not in the raw contract: %s", extra)
    return ",\n  ".join(exprs)


def load_month(month: str, parquet_path: Path, duckdb_path: Path | None = None) -> int:
    """Overwrite the ``month`` partition of ``raw.yellow_trips``; return row count."""
    validate_month(month)
    parquet_path = Path(parquet_path)
    if not parquet_path.exists():
        raise FileNotFoundError(parquet_path)
    duckdb_path = Path(duckdb_path or get_settings().duckdb_path)
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(duckdb_path)) as con:
        _create_raw_table(con)
        src_cols = [
            row[0] for row in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(parquet_path)]).fetchall()
        ]
        select_list = build_select(src_cols)
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(f"DELETE FROM {RAW_TABLE} WHERE source_month = ?", [month])
            con.execute(
                f"""
                INSERT INTO {RAW_TABLE}
                SELECT
                  {select_list},
                  ? AS source_month,
                  ? AS source_file,
                  current_timestamp::TIMESTAMP AS loaded_at
                FROM read_parquet(?)
                """,
                [month, parquet_path.name, str(parquet_path)],
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        (rows,) = con.execute(f"SELECT count(*) FROM {RAW_TABLE} WHERE source_month = ?", [month]).fetchone()
    log.info("Loaded %s rows into %s for %s", rows, RAW_TABLE, month)
    return rows
