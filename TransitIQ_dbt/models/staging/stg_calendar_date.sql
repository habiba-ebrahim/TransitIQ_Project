{% set r = source('ods', 'calendar_dates') %}

select
    city_id,
    country_code,
    country_name,
    feed_version,
    ingestion_timestamp,
    {{ clean(r, 'global_service_id') }} as global_service_id,
    {{ to_date_ymd(r, 'date') }}        as service_date,
    {{ to_int(r, 'exception_type') }}   as exception_type
from {{ r }}