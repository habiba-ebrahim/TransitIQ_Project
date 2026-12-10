{{ config(materialized='table') }}

{# One row per calendar day between var('date_start') and var('date_end'), plus an Unknown member (-1).
   Everything is computed arithmetically, so names do not depend on the SQL Server language/DATEFIRST. #}
{% set d0 = var('date_start', '2020-01-01') %}
{% set d1 = var('date_end', '2035-12-31') %}

with n as (
    select top (datediff(day, cast('{{ d0 }}' as date), cast('{{ d1 }}' as date)) + 1)
           row_number() over (order by (select null)) - 1 as i
    from sys.all_objects a
    cross join sys.all_objects b
),

d as (
    select
        dateadd(day, i, cast('{{ d0 }}' as date)) as full_date
    from n
),

x as (
    select
        full_date,
        (datediff(day, '19000101', full_date) % 7) + 1 as iso_dow      -- 1900-01-01 was a Monday: 1=Mon..7=Sun
    from d
),

dates as (
    select
        year(full_date) * 10000 + month(full_date) * 100 + day(full_date) as date_key,
        full_date,
        day(full_date)                                   as day_of_month,
        datepart(dayofyear, full_date)                   as day_of_year,
        iso_dow                                          as iso_day_of_week,
        case iso_dow when 1 then 'Monday'   when 2 then 'Tuesday' when 3 then 'Wednesday'
                     when 4 then 'Thursday' when 5 then 'Friday'  when 6 then 'Saturday'
                     else 'Sunday' end                   as day_name,
        case iso_dow when 1 then 'Mon' when 2 then 'Tue' when 3 then 'Wed' when 4 then 'Thu'
                     when 5 then 'Fri' when 6 then 'Sat' else 'Sun' end as day_name_short,
        case when iso_dow in (5, 6) then 1 else 0 end    as is_weekend_fri_sat,   -- Egypt-style weekend
        case when iso_dow in (6, 7) then 1 else 0 end    as is_weekend_sat_sun,   -- Sat/Sun weekend
        datepart(iso_week, full_date)                    as iso_week,
        dateadd(day, -(iso_dow - 1), full_date)          as week_start_date,      -- Monday
        month(full_date)                                 as month_number,
        case month(full_date)
            when 1 then 'January'  when 2 then 'February' when 3 then 'March'     when 4 then 'April'
            when 5 then 'May'      when 6 then 'June'     when 7 then 'July'      when 8 then 'August'
            when 9 then 'September' when 10 then 'October' when 11 then 'November' else 'December' end as month_name,
        case month(full_date)
            when 1 then 'Jan' when 2 then 'Feb' when 3 then 'Mar' when 4 then 'Apr' when 5 then 'May'
            when 6 then 'Jun' when 7 then 'Jul' when 8 then 'Aug' when 9 then 'Sep' when 10 then 'Oct'
            when 11 then 'Nov' else 'Dec' end            as month_name_short,
        datefromparts(year(full_date), month(full_date), 1) as month_start_date,
        eomonth(full_date)                               as month_end_date,
        datepart(quarter, full_date)                     as quarter_number,
        concat('Q', datepart(quarter, full_date))        as quarter_name,
        year(full_date)                                  as year_number,
        concat(year(full_date), '-', right(concat('0', month(full_date)), 2)) as year_month,
        year(full_date) * 100 + month(full_date)         as year_month_key,
        case when day(full_date) = 1 then 1 else 0 end   as is_month_start,
        case when full_date = eomonth(full_date) then 1 else 0 end as is_month_end
    from x
),

unknown_member as (
    select
        -1 as date_key, cast(null as date) as full_date, cast(null as int) as day_of_month,
        cast(null as int) as day_of_year, cast(null as int) as iso_day_of_week,
        'Unknown' as day_name, 'Unk' as day_name_short,
        cast(null as int) as is_weekend_fri_sat, cast(null as int) as is_weekend_sat_sun,
        cast(null as int) as iso_week, cast(null as date) as week_start_date,
        cast(null as int) as month_number, 'Unknown' as month_name, 'Unk' as month_name_short,
        cast(null as date) as month_start_date, cast(null as date) as month_end_date,
        cast(null as int) as quarter_number, 'Unknown' as quarter_name, cast(null as int) as year_number,
        'Unknown' as year_month, cast(null as int) as year_month_key,
        cast(null as int) as is_month_start, cast(null as int) as is_month_end
)

select * from dates
union all
select * from unknown_member
