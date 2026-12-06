-- Singular test: no trip in the fact table ends before it starts.
select trip_id, pickup_at, dropoff_at
from {{ ref('fct_trips') }}
where dropoff_at < pickup_at
