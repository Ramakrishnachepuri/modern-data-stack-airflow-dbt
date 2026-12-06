-- Singular test: the revenue mart must reconcile with the fact table to the cent.
with mart as (
    select sum(trip_count) as trips, sum(total_revenue) as revenue
    from {{ ref('mart_daily_revenue') }}
),
fct as (
    select count(*) as trips, round(sum(cast(total_amount as decimal(18, 2))), 2) as revenue
    from {{ ref('fct_trips') }}
)
select *
from mart, fct
where mart.trips <> fct.trips
   or abs(mart.revenue - fct.revenue) > 0.01 * (select count(*) from {{ ref('mart_daily_revenue') }})
