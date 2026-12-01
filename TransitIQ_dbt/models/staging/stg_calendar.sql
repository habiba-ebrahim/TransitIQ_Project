{% set r = source('ods', 'calendar') %}

select
    city_id,
    country_code,
    country_name,
    feed_version,
    ingestion_timestamp,
    {{ clean(r, 'global_service_id') }} as global_service_id,
    {{ to_int(r, 'monday') }}    as monday,
    {{ to_int(r, 'tuesday') }}   as tuesday,
    {{ to_int(r, 'wednesday') }} as wednesday,
    {{ to_int(r, 'thursday') }}  as thursday,
    {{ to_int(r, 'friday') }}    as friday,
    {{ to_int(r, 'saturday') }}  as saturday,
    {{ to_int(r, 'sunday') }}    as sunday,
    {{ to_date_ymd(r, 'start_date') }} as start_date,
    {{ to_date_ymd(r, 'end_date') }}   as end_date
from {{ r }}