{% set r = source('ods', 'routes') %}

with typed as (
    select
        city_id,
        country_code,
        country_name,
        feed_version,
        ingestion_timestamp,
        {{ clean(r, 'global_route_id') }}  as global_route_id,
        {{ clean(r, 'global_agency_id') }} as global_agency_id,
        {{ clean(r, 'route_short_name') }} as route_short_name,
        {{ clean(r, 'route_long_name') }}  as route_long_name,
        {{ to_int(r, 'route_type') }}      as route_type,
        {{ clean(r, 'route_color') }}      as route_color
    from {{ r }}
)

select
    *,
    case
        when route_type is null then 'Unknown'
        when route_type = 0  or route_type between 900 and 999  then 'Tram'
        when route_type = 1  or route_type between 400 and 499  then 'Metro'
        when route_type = 2  or route_type between 100 and 199  then 'Rail'
        when route_type in (3, 11) or route_type between 200 and 299
             or route_type between 700 and 899                   then 'Bus'
        when route_type = 4  or route_type between 1000 and 1099
             or route_type = 1200                                then 'Ferry'
        else 'Other'
    end as route_mode
from typed