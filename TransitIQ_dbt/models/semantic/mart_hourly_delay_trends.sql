{{ config(tags=['bi_mart']) }}

-- Hourly delay trend per city/route, enriched with calendar attributes from dim_date.
select
    c.city_name,
    r.route_short_name,
    r.route_long_name,
    a.event_hour,
    d.full_date            as event_date,
    d.day_name,
    d.is_weekend_fri_sat,
    a.events,
    a.skipped_stops,
    a.avg_delay_seconds,
    a.max_delay_seconds,
    round(a.pct_late_over_5min * 100, 2) as pct_late_over_5min,                 -- 0-100
    getutcdate()           as refreshed_at_utc
from {{ ref('agg_trip_delay_hourly') }} a
join {{ ref('dim_city') }} c        on c.city_key = a.city_key
left join {{ ref('dim_route') }} r  on r.route_key = a.route_key
left join {{ ref('dim_date') }} d   on d.date_key = a.event_date_key
