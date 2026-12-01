{% set r = source('ods', 'agency') %}

select
    city_id,
    country_code,
    country_name,
    feed_version,
    ingestion_timestamp,
    {{ clean(r, 'global_agency_id') }} as global_agency_id,
    {{ clean(r, 'agency_name') }}      as agency_name,
    {{ clean(r, 'agency_url') }}       as agency_url,
    {{ clean(r, 'agency_timezone') }}  as agency_timezone,
    {{ clean(r, 'agency_lang') }}      as agency_lang,
    {{ clean(r, 'agency_phone') }}     as agency_phone
from {{ r }}