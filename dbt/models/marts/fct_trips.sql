{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='source_month',
        on_schema_change='append_new_columns'
    )
}}
{#-
  Incremental, partition-overwrite fact table.

  `unique_key='source_month'` with delete+insert means each run deletes the
  month(s) it is about to write and inserts them again: re-running or
  backfilling a month is idempotent and never duplicates trips.

  Which months are processed:
    * --vars '{month: YYYY-MM}'  -> exactly that month (what Airflow passes)
    * incremental run, no var    -> every month whose raw rows were (re)loaded
                                    after the newest loaded_at already in the fact
    * first run / --full-refresh -> everything in raw
-#}
with validated as (

    select * from {{ ref('int_trips__validated') }}
    where is_valid
    {% if var('month') %}
      and source_month = '{{ var("month") }}'
    {% elif is_incremental() %}
      and source_month in (
          select distinct source_month
          from {{ ref('int_trips__validated') }}
          where loaded_at > (select coalesce(max(loaded_at), timestamp '1900-01-01') from {{ this }})
      )
    {% endif %}

)

select
    trip_id,
    source_month,
    cast(strftime(cast(pickup_at as date), '%Y%m%d') as integer) as pickup_date_key,
    cast(pickup_at as date)            as pickup_date,
    pickup_at,
    dropoff_at,
    vendor_id,
    rate_code_id,
    payment_type_id,
    pickup_zone_id,
    dropoff_zone_id,
    passenger_count,
    trip_distance_miles,
    round(trip_duration_minutes, 2)   as trip_duration_minutes,
    is_store_and_forward,
    fare_amount,
    extra_amount,
    mta_tax_amount,
    tip_amount,
    tolls_amount,
    improvement_surcharge_amount,
    congestion_surcharge_amount,
    airport_fee_amount,
    cbd_congestion_fee_amount,
    total_amount,
    loaded_at
from validated
