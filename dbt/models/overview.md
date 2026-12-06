{% docs __overview__ %}
# NYC TLC yellow taxi - modern data stack demo

Batch ELT of the public NYC TLC yellow taxi trip records into DuckDB.

* **staging** - typed, renamed views over `raw.yellow_trips` and the reference seeds.
* **intermediate** - `int_trips__validated` flags every row with data-quality rules.
* **marts** - star schema: `fct_trips` (incremental) with `dim_zones`, `dim_date`,
  `dim_payment_type`, `dim_rate_code`, `dim_vendor`, plus `mart_daily_revenue`.

Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
{% enddocs %}
