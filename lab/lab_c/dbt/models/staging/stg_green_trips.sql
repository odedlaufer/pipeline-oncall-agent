select
    md5(concat_ws('|', vendorid, lpep_pickup_datetime, lpep_dropoff_datetime,
                  pulocationid, dolocationid, total_amount)) as trip_id,
    cast(vendorid as integer) as vendor_id,
    lpep_pickup_datetime as pickup_at,
    lpep_dropoff_datetime as dropoff_at,
    cast(pulocationid as integer) as pickup_zone_id,
    cast(dolocationid as integer) as dropoff_zone_id,
    cast(passenger_count as integer) as passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount,
    cast(payment_type as integer) as payment_type,
    delivery_date,
    loaded_at
from {{ source('raw', 'green_trips') }}
