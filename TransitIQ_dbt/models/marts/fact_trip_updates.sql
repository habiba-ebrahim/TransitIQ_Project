{{ config(
    materialized = 'incremental',
    unique_key = 'event_id',
    incremental_strategy = 'delete+insert',
    on_schema_change = 'append_new_columns'
) }}

select
    u.event_id,
    u.event_source,
    {{ sk('u.global_trip_id') }}  as trip_key,
    {{ sk('u.global_stop_id') }}  as stop_key,
    t.route_key,
    t.service_key,
    u.city_id                     as city_key,
    u.service_date,
    {{ date_key('u.service_date') }} as service_date_key,   -- FK to dim_date (operating day)
    u.event_time,
    {{ date_key('u.event_time') }}   as event_date_key,     -- FK to dim_date (UTC event day)
    dateadd(hour, datediff(hour, 0, u.event_time), 0) as event_hour,
    u.stop_sequence,
    u.schedule_relationship,
    u.scheduled_arrival_seconds,
    u.delay_seconds,
    u.predicted_arrival_seconds,
    u.delay_category,
    u.received_at
from {{ ref('stg_trip_updates') }} u
left join {{ ref('dim_trip') }} t
       on t.trip_key = {{ sk('u.global_trip_id') }}

{% if is_incremental() %}
where u.received_at > (
    select dateadd(minute, -10, coalesce(max(received_at), '1900-01-01'))
    from {{ this }}
)
{% endif %}