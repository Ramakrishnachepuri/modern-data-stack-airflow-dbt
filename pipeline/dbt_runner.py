"""Thin wrapper around the dbt CLI used by the standalone runner and Airflow."""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
from pathlib import Path

from pipeline.config import get_settings

log = logging.getLogger(__name__)


class DbtError(RuntimeError):
    """Raised when a dbt command exits non-zero."""


def dbt_command(
    command: str,
    month: str | None = None,
    target: str | None = None,
    extra_args: list[str] | None = None,
    project_dir: Path | None = None,
) -> list[str]:
    """Build the argv for a dbt invocation (pure function, unit tested)."""
    project_dir = Path(project_dir or get_settings().dbt_project_dir)
    dbt_bin = os.getenv("DBT_BIN") or shutil.which("dbt") or "dbt"
    argv = [dbt_bin, command, "--project-dir", str(project_dir), "--profiles-dir", str(project_dir)]
    if target:
        argv += ["--target", target]
    if month and command in {"run", "build", "test", "compile"}:
        argv += ["--vars", json.dumps({"month": month})]
    argv += extra_args or []
    return argv


def run_dbt(
    command: str,
    month: str | None = None,
    target: str | None = None,
    extra_args: list[str] | None = None,
) -> None:
    settings = get_settings()
    argv = dbt_command(command, month, target, extra_args, settings.dbt_project_dir)
    env = {**os.environ, "DUCKDB_PATH": str(settings.duckdb_path.resolve())}
    log.info("Running: %s", " ".join(argv))
    result = subprocess.run(argv, cwd=settings.dbt_project_dir, env=env, check=False)
    if result.returncode != 0:
        raise DbtError(f"`dbt {command}` failed with exit code {result.returncode}")


def run_results_path() -> Path:
    return get_settings().dbt_project_dir / "target" / "run_results.json"
