{% set r = source('ods', 'stops') %}

with typed as (
    select
        city_id,
        country_code,
        country_name,
        feed_version,
        ingestion_timestamp,
        {{ clean(r, 'global_stop_id') }}        as global_stop_id,
        {{ clean(r, 'global_parent_station') }} as global_parent_station,
        {{ clean(r, 'stop_name') }}             as stop_name,
        {{ to_dec(r, 'stop_lat') }}             as stop_lat,
        {{ to_dec(r, 'stop_lon') }}             as stop_lon,
        coalesce({{ to_int(r, 'location_type') }}, 0) as location_type,
        {{ to_int(r, 'wheelchair_boarding') }}  as wheelchair_boarding
    from {{ r }}
)

select
    *,
    case
        when stop_lat between -90 and 90
         and stop_lon between -180 and 180
         and not (stop_lat = 0 and stop_lon = 0)
        then 1 else 0
    end as has_valid_coordinates
from typed