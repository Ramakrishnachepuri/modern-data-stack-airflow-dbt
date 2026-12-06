import json

import duckdb
import pytest

from pipeline.quality import (
    Check,
    DataQualityError,
    build_report,
    evaluate,
    render_markdown,
    summarise_run_results,
)

RUN_RESULTS = {
    "results": [
        {"unique_id": "test.nyc_taxi.unique_fct_trips_trip_id", "status": "pass", "failures": 0},
        {"unique_id": "test.nyc_taxi.accepted_values_vendor", "status": "warn", "failures": 3},
        {"unique_id": "test.nyc_taxi.non_negative_fare", "status": "fail", "failures": 7},
        {"unique_id": "model.nyc_taxi.fct_trips", "status": "success"},
    ]
}


def make_warehouse(path, raw=10, valid=9, rejected_reason="negative_amount"):
    """Minimal stand-in for the tables the report reads."""
    with duckdb.connect(str(path)) as con:
        for schema in ("raw", "intermediate", "marts"):
            con.execute(f"create schema {schema}")
        con.execute("create table raw.yellow_trips as select '2024-01' as source_month from range(?)", [raw])
        con.execute(
            """
            create table intermediate.int_trips__validated as
            select '2024-01' as source_month, i < ? as is_valid,
                   case when i < ? then null else ? end as rejection_reason
            from range(?) t(i)
            """,
            [valid, valid, rejected_reason, raw],
        )
        con.execute(
            """
            create table marts.fct_trips as
            select '2024-01' as source_month,
                   timestamp '2024-01-01 00:00:00' + to_hours(i::BIGINT) as pickup_at,
                   date '2024-01-01' as pickup_date,
                   10.5 as total_amount,
                   case when i = 0 then null else 1 end as passenger_count,
                   1 as rate_code_id, 1 as payment_type_id, 2 as vendor_id
            from range(?) t(i)
            """,
            [valid],
        )


def test_summarise_run_results_counts_only_tests():
    summary = summarise_run_results(RUN_RESULTS)
    assert summary["counts"] == {"pass": 1, "warn": 1, "fail": 1}
    assert {f["status"] for f in summary["failures"]} == {"warn", "fail"}


def test_summarise_run_results_missing():
    assert summarise_run_results(None) == {"available": False, "counts": {}, "failures": []}


def test_evaluate_flags_reconciliation_and_reject_rate():
    metrics = {"raw_rows": 100, "fct_rows": 80, "rejected_rows": 15}
    checks = {c.name: c for c in evaluate(metrics, {"available": False}, max_reject_rate=0.10)}
    assert not checks["row_reconciliation"].passed
    assert not checks["reject_rate_within_threshold"].passed
    assert checks["raw_rows_present"].passed
    assert "dbt_tests_passed" not in checks


def test_evaluate_warn_tests_do_not_fail_the_report():
    metrics = {"raw_rows": 10, "fct_rows": 10, "rejected_rows": 0}
    tests = summarise_run_results({"results": [RUN_RESULTS["results"][1]]})
    checks = evaluate(metrics, tests, 0.1)
    assert all(isinstance(c, Check) and c.passed for c in checks)


def test_build_report_writes_json_and_markdown(tmp_path):
    db = tmp_path / "wh.duckdb"
    make_warehouse(db)
    report = build_report("2024-01", duckdb_path=db, reports_dir=tmp_path / "reports", max_reject_rate=0.2)
    assert report["passed"]
    m = report["metrics"]
    assert (m["raw_rows"], m["fct_rows"], m["rejected_rows"]) == (10, 9, 1)
    assert m["rejections_by_reason"] == {"negative_amount": 1}
    assert m["null_rates"]["passenger_count"] == pytest.approx(1 / 9, abs=1e-4)
    saved = json.loads((tmp_path / "reports" / "dq_report_2024-01.json").read_text())
    assert saved["passed"] is True
    md = (tmp_path / "reports" / "dq_report_2024-01.md").read_text()
    assert "overall: **PASS**" in md and "negative_amount: 1" in md


def test_build_report_fails_on_failing_dbt_test(tmp_path):
    db = tmp_path / "wh.duckdb"
    make_warehouse(db)
    rr = tmp_path / "run_results.json"
    rr.write_text(json.dumps(RUN_RESULTS))
    with pytest.raises(DataQualityError, match="dbt_tests_passed"):
        build_report("2024-01", duckdb_path=db, run_results_path=rr, reports_dir=tmp_path, fail_on_error=True)
    # the report is still written so the failure can be inspected
    assert "FAIL" in (tmp_path / "dq_report_2024-01.md").read_text()


def test_render_markdown_without_dbt_results():
    report = {
        "month": "2024-01",
        "generated_at": "now",
        "passed": False,
        "checks": [{"name": "x", "passed": False, "detail": "d"}],
        "metrics": {
            "raw_rows": 0,
            "fct_rows": 0,
            "rejected_rows": 0,
            "rejections_by_reason": {},
            "pickup_min": None,
            "pickup_max": None,
            "fct_total_amount": 0.0,
            "fct_distinct_days": 0,
            "null_rates": {},
        },
        "dbt_tests": {"available": False, "counts": {}, "failures": []},
    }
    md = render_markdown(report)
    assert "overall: **FAIL**" in md and "| x | FAIL | d |" in md
