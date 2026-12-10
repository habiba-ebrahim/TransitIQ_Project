{{ config(tags=['bi_mart']) }}

-- Daily delay trend per city (exact: computed from the event-grain fact, not from the hourly aggregate).
select
    c.city_name,
    d.full_date            as event_date,
    d.day_name,
    d.is_weekend_fri_sat,
    d.is_weekend_sat_sun,
    d.year_month,
    count(*)                                                              as events,
    sum(case when f.schedule_relationship = 'SKIPPED' then 1 else 0 end)  as skipped_stops,
    avg(cast(f.delay_seconds as float))                                   as avg_delay_seconds,
    max(f.delay_seconds)                                                  as max_delay_seconds,
    round(cast(sum(case when f.delay_seconds > 300 then 1 else 0 end) as float)
          / nullif(count(f.delay_seconds), 0) * 100, 2)                   as pct_late_over_5min,   -- 0-100
    getutcdate()                                                          as refreshed_at_utc
from {{ ref('fact_trip_updates') }} f
join {{ ref('dim_city') }} c on c.city_key = f.city_key
join {{ ref('dim_date') }} d on d.date_key = f.event_date_key
group by c.city_name, d.full_date, d.day_name, d.is_weekend_fri_sat, d.is_weekend_sat_sun, d.year_month
