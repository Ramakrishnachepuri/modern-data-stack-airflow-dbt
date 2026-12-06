with spine as (

    select cast(range as date) as date_day
    from range(
        date '{{ var("date_spine_start") }}',
        date '{{ var("date_spine_end") }}' + interval 1 day,
        interval 1 day
    )

)

select
    date_day,
    cast(strftime(date_day, '%Y%m%d') as integer)  as date_key,
    year(date_day)                                 as year,
    quarter(date_day)                              as quarter,
    month(date_day)                                as month,
    strftime(date_day, '%B')                       as month_name,
    strftime(date_day, '%Y-%m')                    as year_month,
    day(date_day)                                  as day_of_month,
    isodow(date_day)                               as iso_day_of_week,
    strftime(date_day, '%A')                       as day_name,
    weekofyear(date_day)                           as iso_week_of_year,
    isodow(date_day) in (6, 7)                     as is_weekend
from spine
