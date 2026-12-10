with services as (
    select distinct global_service_id, city_id
    from {{ ref('stg_trips') }}
    where global_service_id is not null
)

select
    {{ sk('s.global_service_id') }} as service_key,
    s.global_service_id,
    s.city_id as city_key,
    c.monday, c.tuesday, c.wednesday, c.thursday,
    c.friday, c.saturday, c.sunday,
    c.start_date,
    c.end_date,
    {{ date_key('c.start_date') }} as start_date_key,   -- FK to dim_date (role: service start)
    {{ date_key('c.end_date') }}   as end_date_key,     -- FK to dim_date (role: service end)
    case when c.global_service_id is null then 1 else 0 end as defined_by_calendar_dates_only
from services s
left join {{ ref('stg_calendar') }} c
       on c.global_service_id = s.global_service_id