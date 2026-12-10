{{ config(severity='warn') }}
-- grain of fact_stop_times is (trip_key, stop_sequence); any row returned is a duplicate
select trip_key, stop_sequence, count(*) as n
from {{ ref('fact_stop_times') }}
group by trip_key, stop_sequence
having count(*) > 1
