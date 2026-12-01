select
    {{ sk('global_route_id') }}  as route_key,
    global_route_id,
    {{ sk('global_agency_id') }} as agency_key,
    city_id as city_key,
    route_short_name,
    route_long_name,
    route_type,
    route_mode,
    route_color
from {{ ref('stg_routes') }}