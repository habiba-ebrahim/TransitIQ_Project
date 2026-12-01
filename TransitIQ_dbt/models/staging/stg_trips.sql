{% set r = source('ods', 'trips') %}

select
    city_id,
    country_code,
    country_name,
    feed_version,
    ingestion_timestamp,
    {{ clean(r, 'global_trip_id') }}    as global_trip_id,
    {{ clean(r, 'global_route_id') }}   as global_route_id,
    {{ clean(r, 'global_service_id') }} as global_service_id,
    {{ clean(r, 'global_shape_id') }}    as global_shape_id,
    {{ clean(r, 'trip_headsign') }}      as trip_headsign,
    {{ to_int(r, 'direction_id') }}      as direction_id,
    {{ to_int(r, 'wheelchair_accessible') }} as wheelchair_accessible
from {{ r }}