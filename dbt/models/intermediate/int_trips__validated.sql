-- Applies data-quality rules to every staged trip and records *why* a row is
-- rejected instead of silently dropping it. fct_trips keeps only is_valid rows;
-- the pipeline's data-quality report summarises the rejection reasons.
with trips as (

    select
        *,
        date_diff('second', pickup_at, dropoff_at) / 60.0 as trip_duration_minutes,
        row_number() over (partition by trip_id order by loaded_at desc) as duplicate_rank
    from {{ ref('stg_tlc__yellow_trips') }}

),

flagged as (

    select
        *,
        strftime(pickup_at, '%Y-%m') <> source_month                       as is_outside_partition,
        dropoff_at is null or dropoff_at < pickup_at
            or trip_duration_minutes > {{ var('max_trip_hours') }} * 60      as is_invalid_duration,
        coalesce(trip_distance_miles, 0) < 0
            or coalesce(fare_amount, 0) < 0
            or coalesce(total_amount, 0) < 0                                as is_negative_amount,
        pickup_zone_id is null or dropoff_zone_id is null                  as is_missing_zone,
        duplicate_rank > 1                                                 as is_duplicate
    from trips

)

select
    *,
    case
        when is_duplicate then 'duplicate'
        when is_outside_partition then 'pickup_outside_file_month'
        when is_invalid_duration then 'invalid_duration'
        when is_negative_amount then 'negative_amount'
        when is_missing_zone then 'missing_zone'
    end                                                                    as rejection_reason,
    not (is_duplicate or is_outside_partition or is_invalid_duration
         or is_negative_amount or is_missing_zone)                         as is_valid
from flagged
