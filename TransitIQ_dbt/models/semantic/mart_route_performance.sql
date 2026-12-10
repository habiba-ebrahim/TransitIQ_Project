{{ config(tags=['bi_mart']) }}

-- Route-level scheduled supply + real-time delay performance.
with trip_stats as (
    select
        city_key,
        route_key,
        count(*)                                                       as scheduled_trip_count,
        round(avg(cast(stop_count as float)), 1)                       as avg_stops_per_trip,
        round(avg(cast(trip_duration_seconds as float)) / 60.0, 1)     as avg_trip_duration_min
    from {{ ref('fact_trips') }}
    group by city_key, route_key
),
route_delays as (
    select
        route_key,
        sum(events)        as stream_events,
        sum(skipped_stops) as skipped_stops,
        sum(avg_delay_seconds * (events - skipped_stops))
            / nullif(sum(case when avg_delay_seconds is not null then events - skipped_stops end), 0) as avg_delay_sec,
        max(max_delay_seconds) as max_delay_sec,
        sum(pct_late_over_5min * (events - skipped_stops))
            / nullif(sum(case when pct_late_over_5min is not null then events - skipped_stops end), 0) as pct_late
    from {{ ref('agg_trip_delay_hourly') }}
    group by route_key
)
select
    c.city_name,
    r.route_key,
    r.route_short_name,
    r.route_long_name,
    r.route_type,
    r.route_mode,
    t.scheduled_trip_count,
    t.avg_stops_per_trip,
    t.avg_trip_duration_min,
    coalesce(d.stream_events, 0)                  as stream_events,
    coalesce(d.skipped_stops, 0)                  as skipped_stops,
    round(coalesce(d.avg_delay_sec, 0), 2)        as avg_delay_seconds,
    coalesce(d.max_delay_sec, 0)                  as max_delay_seconds,
    round(coalesce(d.pct_late, 0) * 100, 2)       as pct_late_over_5min,        -- 0-100
    getutcdate()                                  as refreshed_at_utc
from trip_stats t
join {{ ref('dim_route') }} r on r.route_key = t.route_key
join {{ ref('dim_city') }}  c on c.city_key  = t.city_key
left join route_delays d      on d.route_key = r.route_key
