select
    {{ sk('global_agency_id') }} as agency_key,
    global_agency_id,
    city_id as city_key,
    agency_name,
    agency_url,
    agency_timezone,
    agency_lang
from {{ ref('stg_agency') }}
where global_agency_id is not null