select
    {{ sk('st.global_trip_id') }}    as trip_key,
    {{ sk('st.global_stop_id') }}    as stop_key,
    {{ sk('t.global_route_id') }}    as route_key,
    {{ sk('t.global_service_id') }}  as service_key,
    st.city_id                       as city_key,

    st.stop_sequence,
    st.effective_arrival_seconds     as arrival_seconds,
    st.effective_departure_seconds   as departure_seconds,
    st.effective_departure_seconds - st.effective_arrival_seconds as dwell_seconds,

    st.effective_arrival_seconds
      - lag(st.effective_departure_seconds) over (
            partition by st.global_trip_id
            order by st.stop_sequence
        ) as seconds_from_previous_stop,

    st.pickup_type,
    st.drop_off_type
from {{ ref('stg_stop_times') }} st
left join {{ ref('stg_trips') }} t
       on t.global_trip_id = st.global_trip_id