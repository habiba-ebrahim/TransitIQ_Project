{% set r = source('stream', 'trip_updates_raw') %}

select
    event_id,
    event_source,
    event_time,
    service_date,
    city_id,
    vehicle_run_id,
    {{ clean(r, 'global_trip_id') }} as global_trip_id,
    {{ clean(r, 'global_stop_id') }} as global_stop_id,
    stop_sequence,
    schedule_relationship,
    scheduled_arrival_seconds,
    delay_seconds,
    scheduled_arrival_seconds + delay_seconds as predicted_arrival_seconds,
    case
        when schedule_relationship = 'SKIPPED' then 'Skipped'
        when delay_seconds is null             then 'Unknown'
        when delay_seconds < -60               then 'Early'
        when delay_seconds <= 60               then 'On time'
        when delay_seconds <= 300              then 'Minor delay'
        when delay_seconds <= 600              then 'Moderate delay'
        else 'Severe delay'
    end as delay_category,
    received_at
from {{ r }}