import duckdb
import pytest

from pipeline.load import RAW_COLUMNS, RAW_TABLE, build_select, load_month
from tests.conftest import write_trips_parquet


def _count(db, month=None):
    with duckdb.connect(str(db), read_only=True) as con:
        if month:
            return con.execute(f"select count(*) from {RAW_TABLE} where source_month = ?", [month]).fetchone()[0]
        return con.execute(f"select count(*) from {RAW_TABLE}").fetchone()[0]


def test_build_select_maps_case_insensitively_and_nulls_missing():
    sql = build_select(["VendorID", "Airport_fee", "unexpected_new_col"])
    assert 'TRY_CAST("VendorID" AS INTEGER) AS vendorid' in sql
    assert 'TRY_CAST("Airport_fee" AS DOUBLE) AS airport_fee' in sql
    assert "CAST(NULL AS DOUBLE) AS cbd_congestion_fee" in sql
    assert "unexpected_new_col" not in sql
    assert len(sql.split(",\n")) == len(RAW_COLUMNS)


def test_load_month_loads_rows_with_lineage(tmp_path, trips_parquet):
    db = tmp_path / "wh.duckdb"
    assert load_month("2024-01", trips_parquet, db) == 3
    with duckdb.connect(str(db), read_only=True) as con:
        row = con.execute(
            f"select source_month, source_file, loaded_at is not null, cbd_congestion_fee from {RAW_TABLE} limit 1"
        ).fetchone()
    assert row == ("2024-01", "yellow_tripdata_2024-01.parquet", True, None)


def test_load_month_is_idempotent(tmp_path, trips_parquet):
    db = tmp_path / "wh.duckdb"
    load_month("2024-01", trips_parquet, db)
    load_month("2024-01", trips_parquet, db)
    assert _count(db, "2024-01") == 3


def test_reloading_one_month_leaves_others_untouched(tmp_path, trips_parquet):
    db = tmp_path / "wh.duckdb"
    feb = write_trips_parquet(
        tmp_path / "yellow_tripdata_2024-02.parquet", month="2024-02", rows=5, airport_col="airport_fee"
    )
    load_month("2024-01", trips_parquet, db)
    load_month("2024-02", feb, db)
    smaller_jan = write_trips_parquet(tmp_path / "jan_v2" / "yellow_tripdata_2024-01.parquet", rows=2)
    load_month("2024-01", smaller_jan, db)
    assert _count(db, "2024-01") == 2
    assert _count(db, "2024-02") == 5
    assert _count(db) == 7


def test_load_month_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_month("2024-01", tmp_path / "nope.parquet", tmp_path / "wh.duckdb")


def test_load_month_rejects_bad_month(tmp_path, trips_parquet):
    with pytest.raises(ValueError):
        load_month("24-01", trips_parquet, tmp_path / "wh.duckdb")
