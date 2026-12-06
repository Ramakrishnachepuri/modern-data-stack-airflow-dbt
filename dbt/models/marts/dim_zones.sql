select
    zone_id,
    borough,
    zone_name,
    service_zone,
    service_zone in ('Airports', 'EWR')     as is_airport,
    service_zone = 'Yellow Zone'            as is_yellow_zone
from {{ ref('stg_reference__taxi_zones') }}
