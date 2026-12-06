"""Data quality report for one processed month.

Runs after ``dbt test`` and combines two views of quality:

1. Reconciliation of row counts through the layers
   (raw -> validated -> fct_trips) with rejection reasons.
2. The dbt test outcomes from ``target/run_results.json``.

The report is written as JSON (machine readable, e.g. for alerting) and
Markdown (human readable) under ``reports/``. ``passed`` is False when any
check fails, and ``build_report(..., fail_on_error=True)`` raises so that the
orchestrator marks the task as failed.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from pipeline.config import get_settings, validate_month

log = logging.getLogger(__name__)

DEFAULT_MAX_REJECT_RATE = 0.10
NULL_RATE_COLUMNS = ("passenger_count", "rate_code_id", "payment_type_id", "vendor_id")


class DataQualityError(RuntimeError):
    """Raised when the report contains failing checks and fail_on_error=True."""


@dataclass
class Check:
    name: str
    passed: bool
    detail: str


def summarise_run_results(run_results: dict[str, Any] | None) -> dict[str, Any]:
    """Count dbt test results by status and list the non-passing ones."""
    if not run_results:
        return {"available": False, "counts": {}, "failures": []}
    counts: dict[str, int] = {}
    failures = []
    for res in run_results.get("results", []):
        uid = res.get("unique_id", "")
        if not uid.startswith("test."):
            continue
        status = res.get("status", "unknown")
        counts[status] = counts.get(status, 0) + 1
        if status not in {"pass", "skipped"}:
            failures.append({"test": uid, "status": status, "failures": res.get("failures")})
    return {"available": True, "counts": counts, "failures": failures}


def collect_metrics(con: duckdb.DuckDBPyConnection, month: str) -> dict[str, Any]:
    (raw_rows,) = con.execute("select count(*) from raw.yellow_trips where source_month = ?", [month]).fetchone()
    reasons = dict(
        con.execute(
            """
            select rejection_reason, count(*)
            from intermediate.int_trips__validated
            where source_month = ? and not is_valid
            group by 1 order by 2 desc
            """,
            [month],
        ).fetchall()
    )
    fct = con.execute(
        """
        select count(*), min(pickup_at), max(pickup_at),
               round(sum(total_amount), 2), count(distinct pickup_date)
        from marts.fct_trips where source_month = ?
        """,
        [month],
    ).fetchone()
    null_exprs = ", ".join(f"avg(({c} is null)::int)" for c in NULL_RATE_COLUMNS)
    null_row = con.execute(f"select {null_exprs} from marts.fct_trips where source_month = ?", [month]).fetchone()
    return {
        "raw_rows": raw_rows,
        "rejected_rows": sum(reasons.values()),
        "rejections_by_reason": reasons,
        "fct_rows": fct[0],
        "pickup_min": str(fct[1]) if fct[1] else None,
        "pickup_max": str(fct[2]) if fct[2] else None,
        "fct_total_amount": float(fct[3]) if fct[3] is not None else 0.0,
        "fct_distinct_days": fct[4],
        "null_rates": {c: round(float(v or 0), 4) for c, v in zip(NULL_RATE_COLUMNS, null_row, strict=True)},
    }


def evaluate(metrics: dict[str, Any], tests: dict[str, Any], max_reject_rate: float) -> list[Check]:
    raw, fct, rejected = metrics["raw_rows"], metrics["fct_rows"], metrics["rejected_rows"]
    reject_rate = rejected / raw if raw else 0.0
    checks = [
        Check("raw_rows_present", raw > 0, f"{raw} raw rows"),
        Check("fct_rows_present", fct > 0, f"{fct} rows in fct_trips"),
        Check(
            "row_reconciliation",
            raw == fct + rejected,
            f"raw {raw} = fct {fct} + rejected {rejected}",
        ),
        Check(
            "reject_rate_within_threshold",
            reject_rate <= max_reject_rate,
            f"reject rate {reject_rate:.2%} (threshold {max_reject_rate:.0%})",
        ),
    ]
    if tests.get("available"):
        bad = [f for f in tests["failures"] if f["status"] in {"fail", "error"}]
        checks.append(Check("dbt_tests_passed", not bad, f"{len(bad)} failing/erroring dbt tests"))
    return checks


def render_markdown(report: dict[str, Any]) -> str:
    m = report["metrics"]
    lines = [
        f"# Data quality report - {report['month']}",
        "",
        f"Generated at {report['generated_at']} - overall: **{'PASS' if report['passed'] else 'FAIL'}**",
        "",
        "## Checks",
        "",
        "| Check | Result | Detail |",
        "|---|---|---|",
    ]
    lines += [f"| {c['name']} | {'pass' if c['passed'] else 'FAIL'} | {c['detail']} |" for c in report["checks"]]
    lines += [
        "",
        "## Row counts",
        "",
        f"- raw rows: {m['raw_rows']}",
        f"- rows in fct_trips: {m['fct_rows']}",
        f"- rejected rows: {m['rejected_rows']}",
    ]
    lines += [f"  - {reason}: {count}" for reason, count in m["rejections_by_reason"].items()]
    lines += [
        f"- pickup range: {m['pickup_min']} -> {m['pickup_max']} ({m['fct_distinct_days']} days)",
        f"- sum(total_amount) in fct_trips: {m['fct_total_amount']:.2f}",
        "",
        "## Null rates in fct_trips",
        "",
    ]
    lines += [f"- {col}: {rate:.2%}" for col, rate in m["null_rates"].items()]
    tests = report["dbt_tests"]
    lines += ["", "## dbt tests", ""]
    if tests["available"]:
        lines.append(", ".join(f"{k}: {v}" for k, v in sorted(tests["counts"].items())) or "no tests found")
        lines += [f"- {f['status']}: {f['test']} ({f['failures']} rows)" for f in tests["failures"]]
    else:
        lines.append("run_results.json not found - dbt tests not summarised")
    return "\n".join(lines) + "\n"


def build_report(
    month: str,
    duckdb_path: Path | None = None,
    run_results_path: Path | None = None,
    reports_dir: Path | None = None,
    max_reject_rate: float = DEFAULT_MAX_REJECT_RATE,
    fail_on_error: bool = False,
) -> dict[str, Any]:
    validate_month(month)
    settings = get_settings()
    duckdb_path = Path(duckdb_path or settings.duckdb_path)
    reports_dir = Path(reports_dir or settings.reports_dir)

    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        metrics = collect_metrics(con, month)

    run_results = None
    if run_results_path and Path(run_results_path).exists():
        run_results = json.loads(Path(run_results_path).read_text())
    tests = summarise_run_results(run_results)

    checks = evaluate(metrics, tests, max_reject_rate)
    report = {
        "month": month,
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "passed": all(c.passed for c in checks),
        "checks": [asdict(c) for c in checks],
        "metrics": metrics,
        "dbt_tests": tests,
    }

    reports_dir.mkdir(parents=True, exist_ok=True)
    (reports_dir / f"dq_report_{month}.json").write_text(json.dumps(report, indent=2, default=str))
    (reports_dir / f"dq_report_{month}.md").write_text(render_markdown(report))
    log.info("Data quality report for %s: %s", month, "PASS" if report["passed"] else "FAIL")

    if fail_on_error and not report["passed"]:
        failed = [c["name"] for c in report["checks"] if not c["passed"]]
        raise DataQualityError(f"data quality checks failed for {month}: {failed}")
    return report
