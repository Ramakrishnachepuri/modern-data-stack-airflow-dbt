from pathlib import Path

import pytest
import requests

from pipeline import extract
from pipeline.extract import ExtractError, build_trip_url, extract_month, is_valid_parquet


class FakeResponse:
    def __init__(self, status_code=200, chunks=(b"PAR1", b"data", b"PAR1")):
        self.status_code = status_code
        self._chunks = chunks

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size):
        yield from self._chunks


def test_build_trip_url_uses_month_and_base():
    url = build_trip_url("2024-01", base_url="https://example.com/trip-data/")
    assert url == "https://example.com/trip-data/yellow_tripdata_2024-01.parquet"


def test_build_trip_url_rejects_bad_month():
    with pytest.raises(ValueError):
        build_trip_url("2024-1")


def test_is_valid_parquet(tmp_path, trips_parquet):
    assert is_valid_parquet(trips_parquet)
    bad = tmp_path / "bad.parquet"
    bad.write_bytes(b"<html>not parquet</html>")
    assert not is_valid_parquet(bad)
    short = tmp_path / "short.parquet"
    short.write_bytes(b"PAR1")
    assert not is_valid_parquet(short)
    assert not is_valid_parquet(tmp_path / "missing.parquet")


def test_extract_from_local_source(tmp_path, trips_parquet):
    out = extract_month("2024-01", landing_dir=tmp_path / "landing", source=trips_parquet)
    assert out == tmp_path / "landing" / "yellow_tripdata_2024-01.parquet"
    assert out.read_bytes() == trips_parquet.read_bytes()
    assert not list((tmp_path / "landing").glob("*.part"))


def test_extract_is_idempotent_and_skips_download(tmp_path, trips_parquet, monkeypatch):
    landing = tmp_path / "landing"
    extract_month("2024-01", landing_dir=landing, source=trips_parquet)

    def boom(*args, **kwargs):
        raise AssertionError("should not download when a valid file exists")

    monkeypatch.setattr(extract, "_download", boom)
    assert extract_month("2024-01", landing_dir=landing).exists()


def test_extract_downloads_over_http(tmp_path, monkeypatch):
    calls = []

    def fake_get(url, stream, timeout):
        calls.append(url)
        return FakeResponse()

    monkeypatch.setattr(extract.requests, "get", fake_get)
    out = extract_month("2024-02", landing_dir=tmp_path)
    assert calls == [build_trip_url("2024-02")]
    assert out.read_bytes() == b"PAR1dataPAR1"


def test_extract_refetches_corrupt_existing_file(tmp_path, monkeypatch):
    dest = tmp_path / "yellow_tripdata_2024-02.parquet"
    dest.write_bytes(b"truncated")
    monkeypatch.setattr(extract.requests, "get", lambda *a, **k: FakeResponse())
    assert extract_month("2024-02", landing_dir=tmp_path).read_bytes() == b"PAR1dataPAR1"


def test_extract_404_raises_and_leaves_no_partial_file(tmp_path, monkeypatch):
    monkeypatch.setattr(extract.requests, "get", lambda *a, **k: FakeResponse(status_code=404))
    with pytest.raises(ExtractError, match="not found"):
        extract_month("2099-01", landing_dir=tmp_path)
    assert list(Path(tmp_path).iterdir()) == []


def test_extract_rejects_non_parquet_payload(tmp_path, monkeypatch):
    monkeypatch.setattr(extract.requests, "get", lambda *a, **k: FakeResponse(chunks=(b"<html>",)))
    with pytest.raises(ExtractError, match="not a valid parquet"):
        extract_month("2024-03", landing_dir=tmp_path)
    assert not (tmp_path / "yellow_tripdata_2024-03.parquet").exists()


def test_extract_missing_local_source(tmp_path):
    with pytest.raises(ExtractError):
        extract_month("2024-01", landing_dir=tmp_path, source=tmp_path / "nope.parquet")


@pytest.mark.parametrize(("status", "expected"), [(200, True), (403, False), (404, False)])
def test_source_available(monkeypatch, status, expected):
    class Head:
        status_code = status

    monkeypatch.setattr(extract.requests, "head", lambda *a, **k: Head())
    assert extract.source_available("2024-01") is expected


def test_source_available_network_error(monkeypatch):
    def raise_conn(*a, **k):
        raise requests.ConnectionError("offline")

    monkeypatch.setattr(extract.requests, "head", raise_conn)
    assert extract.source_available("2024-01") is False
