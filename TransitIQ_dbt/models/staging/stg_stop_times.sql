{% set r = source('ods', 'stop_times') %}

with typed as (
    select
        city_id,
        country_code,
        country_name,
        feed_version,
        ingestion_timestamp,
        {{ clean(r, 'global_trip_id') }} as global_trip_id,
        {{ clean(r, 'global_stop_id') }} as global_stop_id,
        {{ to_int(r, 'stop_sequence') }} as stop_sequence,
        {{ to_seconds(r, 'arrival_time') }}   as arrival_seconds,
        {{ to_seconds(r, 'departure_time') }} as departure_seconds,
        {{ to_int(r, 'pickup_type') }}   as pickup_type,
        {{ to_int(r, 'drop_off_type') }} as drop_off_type
    from {{ r }}
)

select
    *,
    coalesce(arrival_seconds, departure_seconds)   as effective_arrival_seconds,
    coalesce(departure_seconds, arrival_seconds)   as effective_departure_seconds
from typed