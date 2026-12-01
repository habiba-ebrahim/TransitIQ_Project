{{ config(
    materialized = 'incremental',
    unique_key = 'agg_key',
    incremental_strategy = 'delete+insert'
) }}

select
    {{ sk("concat(city_key, '|', route_key, '|', convert(varchar(13), event_hour, 120))") }} as agg_key,
    city_key,
    route_key,
    event_hour,
    count(*)                                                        as events,
    sum(case when schedule_relationship = 'SKIPPED' then 1 else 0 end) as skipped_stops,
    avg(cast(delay_seconds as float))                               as avg_delay_seconds,
    max(delay_seconds)                                              as max_delay_seconds,
    cast(sum(case when delay_seconds > 300 then 1 else 0 end) as float)
        / nullif(count(delay_seconds), 0)                           as pct_late_over_5min
from {{ ref('fact_trip_updates') }}

{% if is_incremental() %}
where event_hour >= (select dateadd(hour, -2, max(event_hour)) from {{ this }})
{% endif %}

group by city_key, route_key, event_hour