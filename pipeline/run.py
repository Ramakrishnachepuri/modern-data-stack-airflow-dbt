"""Run the full ELT pipeline for one or more months without Airflow.

Examples
    python -m pipeline.run --month 2024-01
    python -m pipeline.run --month 2024-01 --month 2024-02          # backfill
    python -m pipeline.run --month 2024-01 \
        --source-file data/sample/yellow_tripdata_2024-01_sample.parquet   # offline demo

Steps (same as the Airflow DAG): extract -> load raw -> dbt seed ->
dbt run -> dbt test -> data quality report.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pipeline.config import validate_month
from pipeline.dbt_runner import run_dbt, run_results_path
from pipeline.extract import extract_month
from pipeline.load import load_month
from pipeline.quality import DEFAULT_MAX_REJECT_RATE, build_report

log = logging.getLogger("pipeline")


def run_month(
    month: str,
    source_file: str | None = None,
    force_download: bool = False,
    dbt_target: str | None = None,
    max_reject_rate: float = DEFAULT_MAX_REJECT_RATE,
    skip_dbt: bool = False,
) -> dict:
    validate_month(month)
    path = extract_month(month, source=source_file, force=force_download)
    rows = load_month(month, path)
    log.info("[%s] landed %s, loaded %s raw rows", month, path, rows)
    if skip_dbt:
        return {"month": month, "raw_rows": rows}

    run_dbt("seed", target=dbt_target)
    run_dbt("run", month=month, target=dbt_target)
    run_dbt("test", month=month, target=dbt_target)
    return build_report(
        month,
        run_results_path=run_results_path(),
        max_reject_rate=max_reject_rate,
        fail_on_error=True,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--month", action="append", required=True, help="YYYY-MM; repeat to backfill")
    parser.add_argument("--source-file", help="use a local parquet file instead of downloading")
    parser.add_argument("--force-download", action="store_true")
    parser.add_argument("--dbt-target", default=None, help="dbt target from dbt/profiles.yml (dev, ci)")
    parser.add_argument("--max-reject-rate", type=float, default=DEFAULT_MAX_REJECT_RATE)
    parser.add_argument("--skip-dbt", action="store_true", help="only extract + load")
    args = parser.parse_args(argv)
    if args.source_file and len(args.month) > 1:
        parser.error("--source-file can only be used with a single --month")
    for m in args.month:
        try:
            validate_month(m)
        except ValueError as exc:
            parser.error(str(exc))
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    args = parse_args(argv)
    for month in sorted(set(args.month)):
        report = run_month(
            month,
            source_file=args.source_file,
            force_download=args.force_download,
            dbt_target=args.dbt_target,
            max_reject_rate=args.max_reject_rate,
            skip_dbt=args.skip_dbt,
        )
        if "passed" in report:
            log.info("[%s] data quality: %s", month, "PASS" if report["passed"] else "FAIL")
    return 0


if __name__ == "__main__":
    sys.exit(main())
