# Modern Data Stack: Airflow + dbt + DuckDB on NYC Taxi Data

[![CI](https://github.com/Ramakrishnachepuri/modern-data-stack-airflow-dbt/actions/workflows/ci.yml/badge.svg)](https://github.com/Ramakrishnachepuri/modern-data-stack-airflow-dbt/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![dbt](https://img.shields.io/badge/dbt-duckdb-orange)
![Airflow](https://img.shields.io/badge/airflow-2.10-017CEE)
![License](https://img.shields.io/badge/license-MIT-green)

A batch **ELT** pipeline over the public [NYC TLC yellow taxi trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Each month's parquet file is extracted, loaded raw into **DuckDB**, modelled with **dbt** into a
star schema, tested, and summarised in a data-quality report. **Airflow** orchestrates it
one month per DAG run; the same steps also run as a plain Python CLI for a local demo and in CI.

The point of the project is the engineering around the data: idempotent, backfill-safe
partition handling, layered dbt modelling, tests at every layer, and an explicit record of
which rows were rejected and why.

---

## Contents

- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Quick start](#quick-start)
- [Running with Airflow](#running-with-airflow)
- [Data model](#data-model)
- [Data quality](#data-quality)
- [Design decisions](#design-decisions)
- [Repository layout](#repository-layout)
- [CI](#ci)
- [Future work](#future-work)

---

## Architecture

```mermaid
flowchart LR
    subgraph Source["NYC TLC (public CDN)"]
        P["yellow_tripdata_YYYY-MM.parquet"]
        Z["taxi_zone_lookup.csv"]
    end

    subgraph Airflow["Airflow DAG: nyc_taxi_monthly_elt (one run = one month)"]
        S["wait_for_source<br/>(HEAD sensor, reschedule)"] --> E["extract<br/>(atomic download)"]
        E --> L["load_raw<br/>(partition overwrite)"]
        L --> DS["dbt seed"] --> DR["dbt run<br/>--vars month"] --> DT["dbt test"] --> Q["data_quality_report"]
    end

    subgraph DuckDB["DuckDB warehouse"]
        RAW[("raw.yellow_trips")]
        REF[("reference.* seeds")]
        STG[("staging.*")]
        INT[("intermediate.*")]
        MART[("marts.*")]
    end

    P --> S
    Z -. "make refresh-zones" .-> REF
    L --> RAW
    DS --> REF
    DR --> STG --> INT --> MART
    Q --> R["reports/dq_report_YYYY-MM.{md,json}"]
```

### dbt lineage

```mermaid
flowchart LR
    src_trips["source: raw.yellow_trips"] --> stg_trips["stg_tlc__yellow_trips"]
    seed_zones["seed: taxi_zone_lookup"] --> stg_zones["stg_reference__taxi_zones"]
    seed_pay["seed: payment_types"] --> stg_pay["stg_reference__payment_types"]
    seed_rate["seed: rate_codes"] --> stg_rate["stg_reference__rate_codes"]
    seed_vendor["seed: vendors"] --> stg_vendor["stg_reference__vendors"]

    stg_trips --> int_val["int_trips__validated"]
    int_val --> fct["fct_trips (incremental)"]

    stg_zones --> dim_zones
    stg_pay --> dim_payment_type
    stg_rate --> dim_rate_code
    stg_vendor --> dim_vendor
    spine["generated date spine"] --> dim_date

    fct --> mart["mart_daily_revenue"]
    dim_zones --> mart
```

## Tech stack

| Layer | Tool | Why |
|---|---|---|
| Orchestration | Apache Airflow 2.10 (docker-compose, LocalExecutor, Postgres metadata DB) | Scheduling, retries, backfills, sensors |
| Storage / compute | DuckDB | Columnar, in-process, reads parquet natively; no server to run |
| Transformation | dbt-core + dbt-duckdb | SQL modelling, tests, docs, lineage |
| Extract / load / DQ | Python 3.11 (`requests`, `duckdb`) | Small, unit-tested functions shared by Airflow and the CLI |
| Quality gates | dbt tests + custom generic tests + Python DQ report | Layered checks with a persisted report |
| CI | GitHub Actions, ruff, pytest | Lint, unit tests, and a full dbt run on a committed sample |

## Quick start

Requirements: Python 3.11+ and `make`. No Docker needed for the local demo.

```bash
git clone https://github.com/Ramakrishnachepuri/modern-data-stack-airflow-dbt.git
cd modern-data-stack-airflow-dbt
python -m venv .venv && source .venv/bin/activate
make install

make test   # unit tests for extract / load / quality code
make demo   # end-to-end on the committed ~5k-row sample, no download
```

`make demo` runs extract (copying the local sample) -> load into `data/warehouse/nyc_taxi.duckdb`
-> `dbt seed` -> `dbt run` -> `dbt test` -> data-quality report in `reports/dq_report_2024-01.md`.

Real data (each monthly file is roughly 50 MB):

```bash
make run MONTH=2024-01                        # one month
make backfill MONTHS="2024-01 2024-02 2024-03" # several months, processed in order
make dbt-docs                                  # browse docs + lineage at http://localhost:8081
```

Or call the CLI directly:

```bash
python -m pipeline.run --month 2024-01 --month 2024-02
python -m pipeline.run --month 2024-01 --source-file path/to/local.parquet
```

Query the result:

```bash
python -c "import duckdb; print(duckdb.connect('data/warehouse/nyc_taxi.duckdb').sql(
  'select pickup_date, pickup_borough, trip_count, total_revenue from marts.mart_daily_revenue order by 1, 4 desc limit 10'))"
```

All paths can be overridden with environment variables: `PIPELINE_DATA_DIR`, `DUCKDB_PATH`,
`DBT_PROJECT_DIR`, `PIPELINE_REPORTS_DIR`, `TLC_BASE_URL`, `DBT_BIN`.

## Running with Airflow

```bash
make airflow-up        # builds the image and starts postgres, scheduler, webserver
# UI: http://localhost:8080  (user: airflow / password: airflow, local use only)
```

The DAG `nyc_taxi_monthly_elt` is created paused. Unpause it, then either:

```bash
# backfill a range of months (one DAG run per month, one at a time)
docker compose exec airflow-scheduler airflow dags backfill -s 2024-01-01 -e 2024-03-31 nyc_taxi_monthly_elt

# reprocess a specific month on demand
docker compose exec airflow-scheduler airflow dags trigger nyc_taxi_monthly_elt --conf '{"month": "2024-01"}'
```

| Task | What it does |
|---|---|
| `wait_for_source` | `PythonSensor` (reschedule mode) that HEADs the TLC URL. TLC publishes with a lag of about two months, so a scheduled run waits instead of failing. |
| `extract` | Downloads to `*.part`, renames when complete, checks the parquet magic bytes; reuses a valid file already landed. |
| `load_raw` | Deletes and re-inserts the month in `raw.yellow_trips` in one transaction. |
| `dbt_seed` / `dbt_run` / `dbt_test` | dbt with `--vars '{"month": "YYYY-MM"}'`. |
| `data_quality_report` | Reconciles row counts, summarises dbt test results, writes the report, fails the task on a failed check. |

The month comes from `data_interval_start` (for `@monthly`, the run covering January 2024 processes `2024-01`) or from
`dag_run.conf["month"]`. `max_active_runs=1` because DuckDB allows one writer process at a time. `catchup=False` is
deliberate: history is loaded with an explicit `airflow dags backfill`, not by surprise when the DAG is unpaused.

dbt is installed in its own virtualenv inside the image (`/opt/dbt-venv`) so its dependencies never conflict with
Airflow's constraints; both environments use the same DuckDB version so they read and write the same database file.

## Data model

Star schema in the `marts` schema:

```mermaid
erDiagram
    fct_trips }o--|| dim_zones : "pickup_zone_id"
    fct_trips }o--|| dim_zones : "dropoff_zone_id"
    fct_trips }o--|| dim_date : "pickup_date"
    fct_trips }o--o| dim_payment_type : "payment_type_id"
    fct_trips }o--o| dim_rate_code : "rate_code_id"
    fct_trips }o--o| dim_vendor : "vendor_id"

    fct_trips {
        varchar trip_id PK
        varchar source_month
        date pickup_date FK
        timestamp pickup_at
        timestamp dropoff_at
        int pickup_zone_id FK
        int dropoff_zone_id FK
        int payment_type_id FK
        int rate_code_id FK
        int vendor_id FK
        int passenger_count
        double trip_distance_miles
        double trip_duration_minutes
        double fare_amount
        double tip_amount
        double total_amount
    }
    dim_zones {
        int zone_id PK
        varchar borough
        varchar zone_name
        varchar service_zone
        boolean is_airport
    }
    dim_date {
        date date_day PK
        int date_key
        int year
        int month
        varchar day_name
        boolean is_weekend
    }
    dim_payment_type {
        int payment_type_id PK
        varchar payment_type_name
    }
    dim_rate_code {
        int rate_code_id PK
        varchar rate_code_name
    }
    dim_vendor {
        int vendor_id PK
        varchar vendor_name
    }
```

| Layer | Models | Materialisation |
|---|---|---|
| sources | `raw.yellow_trips` (loaded by Python, with `source_month`, `source_file`, `loaded_at`) | table |
| seeds | `taxi_zone_lookup`, `payment_types`, `rate_codes`, `vendors` | `reference` schema |
| staging | `stg_tlc__yellow_trips`, `stg_reference__*` | views: rename, cast, surrogate key, nothing filtered |
| intermediate | `int_trips__validated` | view: data-quality flags, `rejection_reason`, `is_valid` |
| marts | `fct_trips` | **incremental**, `delete+insert` on `source_month` |
| marts | `dim_zones`, `dim_date`, `dim_payment_type`, `dim_rate_code`, `dim_vendor` | tables |
| marts | `mart_daily_revenue` (grain: pickup date x pickup borough) | table |

Code meanings for payment type, rate code and vendor come from the TLC
[yellow trip data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) (March 18, 2025).

## Data quality

Quality is checked at three levels:

1. **Generic dbt tests**: `not_null`, `unique`, `relationships` (every fact foreign key to its dimension),
   `accepted_values` (borough, service zone, rejection reason, vendor id as a warning).
2. **Custom tests** in `dbt/tests/`:
   - `non_negative`: custom generic test for distances, durations and amounts.
   - `within_month_partition`: custom generic test; every `pickup_at` must fall inside its row's `source_month`.
   - `assert_daily_revenue_reconciles_to_fct_trips`: the revenue mart must reconcile with the fact table.
   - `assert_dropoff_not_before_pickup`.
3. **Pipeline DQ report** (`pipeline/quality.py`): checks that `raw rows = fct rows + rejected rows`, that the reject
   rate is under a threshold (default 10%, `--max-reject-rate`), and that no dbt test failed; it also reports null rates
   and the rejection reasons. Written as Markdown and JSON to `reports/`.

Rows are never dropped silently. `int_trips__validated` records the first rule each rejected row failed:
`duplicate`, `pickup_outside_file_month`, `invalid_duration` (dropoff before pickup or longer than 24h),
`negative_amount` (TLC refunds, voids and adjustments), `missing_zone`.

**Observed when this was built** (local runs on real TLC files, not a benchmark):

| Month | Raw rows | Rows in `fct_trips` | Rejected | Main reason |
|---|---:|---:|---:|---|
| 2024-01 | 2,964,624 | 2,926,968 | 37,656 (1.27%) | 37,566 negative amounts |
| 2024-02 | 3,007,526 | 2,966,758 | 40,768 (1.36%) | 40,733 negative amounts |

Both months passed all 64 dbt tests. Re-running 2024-01 produced identical row counts, and loading 2024-02
afterwards appended it without changing 2024-01.

## Design decisions

- **ELT into DuckDB.** The raw file is loaded as-is and all business logic lives in dbt SQL, so it is versioned,
  tested and documented in one place. DuckDB keeps the whole stack runnable on a laptop and in CI with no server.
- **One month = one partition = one DAG run.** `source_month` is the partition key end to end: the landing file
  name, the raw-table delete/insert, the dbt `month` var, and the incremental `unique_key`. That makes every step
  idempotent and makes backfills a loop over months.
- **Partition overwrite, not merge, for the fact.** `fct_trips` uses `incremental_strategy='delete+insert'` with
  `unique_key='source_month'`: each run deletes the months it writes and inserts them again. A corrected re-publish of a
  month replaces it entirely, including rows that disappeared. Without a `month` var, an incremental run picks up any month
  whose raw rows were reloaded since the last build (`loaded_at` watermark).
- **Schema drift handled at load.** TLC columns change over the years (`Airport_fee` vs `airport_fee`, the 2025
  `cbd_congestion_fee`). `pipeline/load.py` maps source columns case-insensitively onto a fixed raw contract; missing
  columns load as NULL and unexpected ones are logged and ignored, so older and newer files land in one table.
- **Flag, don't drop.** Validation lives in an intermediate model with one boolean per rule and a `rejection_reason`,
  so the DQ report can reconcile every row and the rules are visible in SQL, not hidden in Python.
- **Reference data as seeds.** The zone lookup and code tables change rarely and are tiny, so they are versioned in Git
  as dbt seeds (refresh with `make refresh-zones`) instead of being downloaded on every run.
- **Deterministic surrogate key.** `trip_id` is an md5 over the source month and the trip's identifying fields (with
  explicit NULL markers), built by a local macro so the project has no package dependencies. Exact duplicate records
  are removed in the intermediate layer.
- **Atomic, validated extract.** Downloads go to `*.part` and are renamed only when complete; the parquet magic bytes
  are checked, so a retry never trusts a truncated file.
- **One code path.** Airflow tasks call the same functions as `python -m pipeline.run`, so the CLI, CI and the DAG
  exercise identical logic.
- **Small committed sample for CI.** `data/sample/` holds a reproducible 5,000-row random sample of January 2024
  plus every out-of-month record from that file (5,018 rows, ~120 KB), built by `scripts/make_sample.py`. CI runs the
  full dbt project on it without downloading the 50 MB file.

## Repository layout

```
.
├── .github/workflows/ci.yml        # ruff + pytest + dbt parse/run/test/build on the sample
├── docker-compose.yml              # Airflow 2.10 (LocalExecutor) + Postgres
├── orchestration/
│   ├── Dockerfile                  # Airflow image + isolated dbt virtualenv
│   └── dags/nyc_taxi_elt.py        # monthly DAG
├── pipeline/                       # Python EL + DQ (shared by Airflow and the CLI)
│   ├── config.py                   # settings, month validation
│   ├── extract.py                  # download / sensor check / validation
│   ├── load.py                     # raw partition overwrite + schema-drift mapping
│   ├── dbt_runner.py               # dbt CLI wrapper
│   ├── quality.py                  # data quality report
│   └── run.py                      # standalone CLI: python -m pipeline.run
├── dbt/
│   ├── dbt_project.yml, profiles.yml
│   ├── models/{staging,intermediate,marts}/
│   ├── seeds/                      # zone lookup + code tables
│   ├── macros/                     # surrogate_key, money, generate_schema_name
│   └── tests/                      # custom generic tests + singular tests
├── data/sample/                    # 5,018-row CI sample (parquet)
├── scripts/make_sample.py
├── tests/                          # pytest for config / extract / load / quality / CLI / DAG
├── Makefile, requirements*.txt, pyproject.toml
└── LICENSE
```

## CI

`.github/workflows/ci.yml` runs on every push and pull request:

1. **Lint + unit tests**: `ruff check`, `ruff format --check`, `pytest` (the DAG integrity test is skipped
   where Airflow is not installed).
2. **dbt on sample data**: `dbt parse`; the full pipeline on the committed sample against DuckDB; a second run of the
   same month that must leave `fct_trips` row counts unchanged; `dbt build`; `dbt docs generate`. The DQ report is
   uploaded as a build artifact.

## Future work

- Swap DuckDB for Postgres, Snowflake or BigQuery via a dbt target (the models use mostly portable SQL; `range()`,
  `strftime` and `group by all` would need adapter macros).
- Add green taxi and FHV (for-hire vehicle) trips behind a common staging interface.
- Store the warehouse and landing zone on object storage (S3/GCS) with DuckDB `httpfs`, or move to Iceberg tables.
- Source freshness checks and alerting (Slack or email) on DQ report failures; publish dbt docs to GitHub Pages.
- Run the DAG integrity test in CI inside the Airflow image; add Airflow dataset-aware scheduling for downstream marts.
- Snapshot the zone lookup (SCD2) if TLC zone boundaries change.
- Add a BI layer (e.g. Evidence or Superset) on `mart_daily_revenue`.

## Data source and license

Trip data: NYC Taxi & Limousine Commission, [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
The code in this repository is released under the [MIT License](LICENSE).
