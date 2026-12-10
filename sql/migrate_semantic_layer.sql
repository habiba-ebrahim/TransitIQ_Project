-- Run ONCE on the existing TransitIQ database (SSMS), BEFORE the first dbt run of the new project.
USE TransitIQ;
GO

-- 1) old aggregate + marts lived in dwh; they now live in the semantic schema (created by dbt)
IF OBJECT_ID('dwh.agg_trip_delay_hourly',       'U') IS NOT NULL DROP TABLE dwh.agg_trip_delay_hourly;
IF OBJECT_ID('dwh.mart_city_transit_overview',  'U') IS NOT NULL DROP TABLE dwh.mart_city_transit_overview;
IF OBJECT_ID('dwh.mart_route_performance',      'U') IS NOT NULL DROP TABLE dwh.mart_route_performance;
IF OBJECT_ID('dwh.mart_hourly_delay_trends',    'U') IS NOT NULL DROP TABLE dwh.mart_hourly_delay_trends;
GO

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'semantic')
    EXEC('CREATE SCHEMA semantic AUTHORIZATION dbo');
GO

-- 2) afterwards, from TransitIQ_dbt/:
--      dbt run   --select dim_date dim_service
--      dbt run   --full-refresh --select fact_trip_updates   -- adds service_date_key / event_date_key to old rows
--                                                              (safe: stream.trip_updates_raw keeps every event)
--      dbt run   --select agg_trip_delay_hourly tag:bi_mart
--      dbt test
