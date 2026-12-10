{{ config(
    materialized = 'incremental',
    unique_key = 'agg_key',
    incremental_strategy = 'delete+insert'
) }}

-- Semantic layer: hourly route-level delay aggregate (grain: city x route x hour). Built only from dwh.
select
    {{ sk("concat(f.city_key, '|', f.route_key, '|', convert(varchar(13), f.event_hour, 120))") }} as agg_key,
    f.city_key,
    f.route_key,
    f.event_hour,
    min(f.event_date_key)                                                   as event_date_key,
    count(*)                                                                as events,
    sum(case when f.schedule_relationship = 'SKIPPED' then 1 else 0 end)    as skipped_stops,
    avg(cast(f.delay_seconds as float))                                     as avg_delay_seconds,
    max(f.delay_seconds)                                                    as max_delay_seconds,
    cast(sum(case when f.delay_seconds > 300 then 1 else 0 end) as float)
        / nullif(count(f.delay_seconds), 0)                                 as pct_late_over_5min
from {{ ref('fact_trip_updates') }} f

{% if is_incremental() %}
where f.event_hour >= (select dateadd(hour, -2, max(event_hour)) from {{ this }})
{% endif %}

group by f.city_key, f.route_key, f.event_hour
