select
    {{ sk('global_trip_id') }}    as trip_key,
    global_trip_id,
    {{ sk('global_route_id') }}   as route_key,
    {{ sk('global_service_id') }} as service_key,
    city_id as city_key,
    trip_headsign,
    direction_id,
    wheelchair_accessible
from {{ ref('stg_trips') }}