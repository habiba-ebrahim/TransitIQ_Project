{{ config(tags=['bi_mart']) }}

-- City-level network scale + delay KPIs. Delay KPIs are weighted by the number of events that carry a delay
-- (events - skipped_stops), so hours with more traffic count more.
with route_counts as (
    select city_key, count(*) as total_routes from {{ ref('dim_route') }} group by city_key
),
stop_counts as (
    select city_key, count(*) as total_stops from {{ ref('dim_stop') }} group by city_key
),
trip_counts as (
    select city_key, count(*) as total_scheduled_trips from {{ ref('dim_trip') }} group by city_key
),
city_delays as (
    select
        city_key,
        sum(events)          as total_stream_events,
        sum(skipped_stops)   as total_skipped_stops,
        sum(avg_delay_seconds * (events - skipped_stops))
            / nullif(sum(case when avg_delay_seconds is not null then events - skipped_stops end), 0) as avg_delay_sec,
        max(max_delay_seconds) as peak_delay_sec,
        sum(pct_late_over_5min * (events - skipped_stops))
            / nullif(sum(case when pct_late_over_5min is not null then events - skipped_stops end), 0) as pct_late
    from {{ ref('agg_trip_delay_hourly') }}
    group by city_key
)
select
    c.city_key,
    c.city_name,
    coalesce(rc.total_routes, 0)           as total_routes,
    coalesce(sc.total_stops, 0)            as total_stops,
    coalesce(tc.total_scheduled_trips, 0)  as total_scheduled_trips,
    coalesce(cd.total_stream_events, 0)    as total_stream_events,
    coalesce(cd.total_skipped_stops, 0)    as total_skipped_stops,
    round(coalesce(cd.avg_delay_sec, 0), 2)        as avg_delay_seconds,
    coalesce(cd.peak_delay_sec, 0)                 as max_delay_seconds,
    round(coalesce(cd.pct_late, 0) * 100, 2)       as avg_pct_late_over_5min,   -- 0-100
    getutcdate()                                   as refreshed_at_utc
from {{ ref('dim_city') }} c
left join route_counts rc on rc.city_key = c.city_key
left join stop_counts  sc on sc.city_key = c.city_key
left join trip_counts  tc on tc.city_key = c.city_key
left join city_delays  cd on cd.city_key = c.city_key
