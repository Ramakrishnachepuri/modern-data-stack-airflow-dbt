-- Light-touch staging: rename to consistent snake_case, cast, add a trip key.
-- No rows are filtered here; validation happens in the intermediate layer.
with source as (

    select * from {{ source('tlc', 'yellow_trips') }}

),

renamed as (

    select
        {{ surrogate_key([
            'source_month', 'vendorid', 'tpep_pickup_datetime', 'tpep_dropoff_datetime',
            'pulocationid', 'dolocationid', 'passenger_count', 'trip_distance',
            'ratecodeid', 'payment_type', 'fare_amount', 'tip_amount', 'total_amount'
        ]) }}                                         as trip_id,
        source_month,
        source_file,
        loaded_at,

        cast(vendorid as integer)                     as vendor_id,
        cast(ratecodeid as integer)                   as rate_code_id,
        cast(payment_type as integer)                 as payment_type_id,
        cast(pulocationid as integer)                 as pickup_zone_id,
        cast(dolocationid as integer)                 as dropoff_zone_id,

        tpep_pickup_datetime                          as pickup_at,
        tpep_dropoff_datetime                         as dropoff_at,

        cast(passenger_count as integer)              as passenger_count,
        trip_distance                                 as trip_distance_miles,
        upper(store_and_fwd_flag) = 'Y'               as is_store_and_forward,

        fare_amount,
        extra                                         as extra_amount,
        mta_tax                                       as mta_tax_amount,
        tip_amount,
        tolls_amount,
        improvement_surcharge                         as improvement_surcharge_amount,
        congestion_surcharge                          as congestion_surcharge_amount,
        airport_fee                                   as airport_fee_amount,
        cbd_congestion_fee                            as cbd_congestion_fee_amount,
        total_amount

    from source

)

select * from renamed
