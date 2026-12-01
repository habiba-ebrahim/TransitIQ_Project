select
    city_id       as city_key,
    city_name,
    country_code,
    country_name
from {{ source('ods', 'city') }}