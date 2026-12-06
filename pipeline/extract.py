"""Extract step: land one month of yellow taxi trips as a local parquet file.

Design notes
* Idempotent: a file that already exists and is a valid parquet file is reused
  unless ``force=True``.
* Atomic: downloads stream to ``<name>.part`` and are renamed only once complete,
  so a crashed task never leaves a truncated file that a retry would trust.
* Testable/offline: ``source`` may point at a local file (used by CI and the
  demo to run against the committed sample instead of the 50MB monthly file).
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

import requests

from pipeline.config import ZONE_LOOKUP_URL, get_settings, trip_file_name, validate_month

log = logging.getLogger(__name__)

PARQUET_MAGIC = b"PAR1"
CHUNK_SIZE = 1024 * 1024


class ExtractError(RuntimeError):
    """Raised when a source file cannot be fetched or is not valid."""


def build_trip_url(month: str, base_url: str | None = None) -> str:
    base = (base_url or get_settings().tlc_base_url).rstrip("/")
    return f"{base}/{trip_file_name(month)}"


def source_available(month: str, base_url: str | None = None, timeout: int = 30) -> bool:
    """Return True when the TLC has published the file for ``month`` (HTTP HEAD 200).

    Used by the Airflow sensor: the TLC publishes each month with a lag of
    roughly two months, so a scheduled run waits instead of failing.
    """
    url = build_trip_url(month, base_url)
    try:
        resp = requests.head(url, timeout=timeout, allow_redirects=True)
    except requests.RequestException as exc:
        log.warning("HEAD %s failed: %s", url, exc)
        return False
    log.info("HEAD %s -> %s", url, resp.status_code)
    return resp.status_code == 200


def is_valid_parquet(path: Path) -> bool:
    """Cheap integrity check: parquet files start and end with ``PAR1``."""
    try:
        size = path.stat().st_size
        if size < 8:
            return False
        with path.open("rb") as fh:
            head = fh.read(4)
            fh.seek(-4, 2)
            tail = fh.read(4)
        return head == PARQUET_MAGIC and tail == PARQUET_MAGIC
    except OSError:
        return False


def _download(url: str, dest: Path, timeout: int = 60) -> None:
    tmp = dest.with_suffix(dest.suffix + ".part")
    log.info("Downloading %s -> %s", url, dest)
    try:
        with requests.get(url, stream=True, timeout=timeout) as resp:
            if resp.status_code == 404:
                raise ExtractError(f"{url} not found (TLC publishes with a ~2 month lag)")
            resp.raise_for_status()
            with tmp.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                    fh.write(chunk)
    except requests.RequestException as exc:
        tmp.unlink(missing_ok=True)
        raise ExtractError(f"failed to download {url}: {exc}") from exc
    tmp.replace(dest)


def extract_month(
    month: str,
    landing_dir: Path | None = None,
    source: str | Path | None = None,
    force: bool = False,
) -> Path:
    """Land the parquet file for ``month`` and return its local path.

    ``source`` overrides the remote URL with a local file path.
    """
    validate_month(month)
    landing_dir = Path(landing_dir or get_settings().landing_dir)
    landing_dir.mkdir(parents=True, exist_ok=True)
    dest = landing_dir / trip_file_name(month)

    if dest.exists() and not force:
        if is_valid_parquet(dest):
            log.info("Reusing existing landed file %s", dest)
            return dest
        log.warning("Existing file %s is not valid parquet; re-fetching", dest)

    if source is not None:
        src = Path(source)
        if not src.exists():
            raise ExtractError(f"local source {src} does not exist")
        tmp = dest.with_suffix(dest.suffix + ".part")
        shutil.copyfile(src, tmp)
        tmp.replace(dest)
    else:
        _download(build_trip_url(month), dest)

    if not is_valid_parquet(dest):
        dest.unlink(missing_ok=True)
        raise ExtractError(f"{dest} is not a valid parquet file")
    return dest


def download_zone_lookup(dest: Path, url: str = ZONE_LOOKUP_URL) -> Path:
    """Refresh the taxi zone lookup CSV (used to update the dbt seed)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    _download(url, dest)
    return dest
