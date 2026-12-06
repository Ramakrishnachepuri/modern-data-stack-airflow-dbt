-- Daily revenue by pickup borough. Grain: one row per pickup_date x pickup_borough.
-- Amounts are what the meter recorded; cash tips are not captured by the TLC.
with trips as (

    select
        f.*,
        z.borough as pickup_borough
    from {{ ref('fct_trips') }} as f
    left join {{ ref('dim_zones') }} as z
        on f.pickup_zone_id = z.zone_id

)

select
    pickup_date || '|' || coalesce(pickup_borough, 'Unknown')       as daily_revenue_key,
    pickup_date,
    coalesce(pickup_borough, 'Unknown')                             as pickup_borough,
    count(*)                                                        as trip_count,
    sum(passenger_count)                                            as passenger_count,
    {{ money('sum(fare_amount)') }}                                 as fare_revenue,
    {{ money('sum(tip_amount)') }}                                  as tip_revenue,
    {{ money('sum(tolls_amount)') }}                                as tolls_revenue,
    {{ money('sum(total_amount)') }}                                as total_revenue,
    {{ money('avg(total_amount)') }}                                as avg_total_per_trip,
    round(avg(trip_distance_miles), 2)                              as avg_trip_distance_miles,
    round(avg(trip_duration_minutes), 2)                            as avg_trip_duration_minutes,
    round(
        sum(tip_amount) filter (where payment_type_id = 1)
        / nullif(sum(fare_amount) filter (where payment_type_id = 1), 0),
        4
    )                                                               as card_tip_rate
from trips
group by all
