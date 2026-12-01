select
    f.trip_key,
    max(f.route_key)    as route_key,
    max(f.service_key)  as service_key,
    max(f.city_key)     as city_key,
    count(*)            as stop_count,
    min(f.departure_seconds) as first_departure_seconds,
    max(f.arrival_seconds)   as last_arrival_seconds,
    max(f.arrival_seconds) - min(f.departure_seconds) as trip_duration_seconds
from {{ ref('fact_stop_times') }} f
group by f.trip_key