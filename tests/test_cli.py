import json

import pytest

from pipeline.dbt_runner import dbt_command
from pipeline.run import parse_args


def test_dbt_command_passes_month_var_for_run_and_test(tmp_path):
    argv = dbt_command("run", month="2024-01", target="ci", project_dir=tmp_path)
    assert argv[1] == "run"
    assert argv[argv.index("--vars") + 1] == json.dumps({"month": "2024-01"})
    assert argv[argv.index("--target") + 1] == "ci"
    assert argv[argv.index("--project-dir") + 1] == str(tmp_path)


def test_dbt_command_seed_has_no_vars(tmp_path):
    assert "--vars" not in dbt_command("seed", month="2024-01", project_dir=tmp_path)


def test_parse_args_backfill_multiple_months():
    assert parse_args(["--month", "2024-01", "--month", "2024-02"]).month == ["2024-01", "2024-02"]


@pytest.mark.parametrize(
    "argv",
    [
        ["--month", "2024-13"],
        ["--month", "2024-01", "--month", "2024-02", "--source-file", "x.parquet"],
        [],
    ],
)
def test_parse_args_rejects_invalid(argv):
    with pytest.raises(SystemExit):
        parse_args(argv)
