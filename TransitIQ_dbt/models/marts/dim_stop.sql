select
    {{ sk('global_stop_id') }}        as stop_key,
    global_stop_id,
    {{ sk('global_parent_station') }} as parent_stop_key,
    city_id as city_key,
    stop_name,
    stop_lat,
    stop_lon,
    location_type,
    case location_type
        when 0 then 'Stop / platform'
        when 1 then 'Station'
        when 2 then 'Entrance / exit'
        when 3 then 'Generic node'
        when 4 then 'Boarding area'
        else 'Other'
    end as location_type_name,
    wheelchair_boarding,
    has_valid_coordinates
from {{ ref('stg_stops') }}