import pytest

from pipeline.config import get_settings, month_bounds, trip_file_name, validate_month


@pytest.mark.parametrize("month", ["2009-01", "2024-01", "2024-12"])
def test_validate_month_accepts_valid(month):
    assert validate_month(month) == month


@pytest.mark.parametrize("month", ["2024-13", "2024-00", "2024-1", "202401", "", "abcd-ef", "2008-12"])
def test_validate_month_rejects_invalid(month):
    with pytest.raises(ValueError):
        validate_month(month)


def test_month_bounds_handles_year_rollover():
    assert month_bounds("2024-01") == ("2024-01-01", "2024-02-01")
    assert month_bounds("2023-12") == ("2023-12-01", "2024-01-01")


def test_trip_file_name():
    assert trip_file_name("2024-03") == "yellow_tripdata_2024-03.parquet"


def test_settings_respect_env(isolated_settings):
    settings = get_settings()
    assert settings.duckdb_path == isolated_settings / "data" / "test.duckdb"
    assert settings.landing_dir == isolated_settings / "data" / "landing"
