select
    cast(locationid as integer) as zone_id,
    borough,
    zone,
    service_zone
from {{ source('raw', 'taxi_zones') }}
