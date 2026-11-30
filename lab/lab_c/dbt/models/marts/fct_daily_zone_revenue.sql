select
    cast(t.pickup_at as date) as trip_date,
    z.borough,
    z.zone,
    count(*) as trips,
    sum(t.total_amount) as revenue,
    avg(t.trip_distance) as avg_distance
from {{ ref('stg_green_trips') }} as t
left join {{ ref('stg_taxi_zones') }} as z on t.pickup_zone_id = z.zone_id
group by all
