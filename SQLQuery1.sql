CREATE DATABASE TransitIQ;
GO


CREATE SCHEMA ods;
GO
USE TransitIQ;
GO

CREATE TABLE ods.city
(
    city_id      INT           NOT NULL PRIMARY KEY,
    country_code NVARCHAR(5)   NOT NULL,
    city_name    NVARCHAR(100) NOT NULL,
    country_name NVARCHAR(100) NOT NULL
);

INSERT INTO ods.city VALUES
(1, 'AE', 'Dubai',     'United_Arab_Emirates'),
(2, 'EG', 'Cairo',     'Egypt'),
(3, 'FR', 'France',    'France'),
(4, 'HK', 'Hong Kong', 'Hong_Kong'),
(5, 'BR', 'Brazil',    'Brazil');
GO

USE [TransitIQ];
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.schemas
    WHERE name = 'ods'
)
BEGIN
    EXEC('CREATE SCHEMA ods AUTHORIZATION dbo');
END;
GO

USE TransitIQ;
SELECT name FROM sys.tables WHERE schema_id = SCHEMA_ID('ods') ORDER BY name;

SELECT t.name AS table_name, SUM(p.rows) AS total_rows
FROM sys.tables t
JOIN sys.partitions p ON p.object_id = t.object_id AND p.index_id IN (0, 1)
WHERE t.schema_id = SCHEMA_ID('ods')
GROUP BY t.name
ORDER BY t.name;

SELECT TOP 10 stop_id, global_stop_id, stop_name, country_name
FROM ods.stops;

SELECT COUNT(*) AS rows_in_sql FROM ods.stops WHERE city_id = 2;
SELECT city_id, country_name, COUNT(*) AS total_rows
FROM ods.stops
GROUP BY city_id, country_name;

SELECT TOP 20 st.global_trip_id, s.stop_name, st.arrival_time, st.stop_sequence
FROM ods.stop_times st
JOIN ods.stops s ON s.global_stop_id = st.global_stop_id
WHERE st.country_name = 'Egypt'
ORDER BY st.global_trip_id, CAST(st.stop_sequence AS INT);


SELECT global_stop_id, COUNT(*) AS cnt
FROM ods.stops
GROUP BY global_stop_id
HAVING COUNT(*) = 1;

SELECT COLUMN_NAME, ORDINAL_POSITION
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = 'ods' AND TABLE_NAME = 'stops'
ORDER BY ORDINAL_POSITION;



USE TransitIQ;

SELECT s.name AS schema_name, v.name AS view_name
FROM sys.views v JOIN sys.schemas s ON s.schema_id = v.schema_id
WHERE s.name = 'staging';

SELECT TOP 10 global_stop_id, stop_name, stop_lat, stop_lon, has_valid_coordinates
FROM staging.stg_stops;

SELECT TOP 10 global_trip_id, stop_sequence, arrival_seconds, departure_seconds
FROM staging.stg_stop_times
WHERE arrival_seconds > 86400;     -- أوقات بعد منتصف الليل

SELECT country_name, COUNT(*) AS invalid_coords
FROM staging.stg_stops
WHERE has_valid_coordinates = 0
GROUP BY country_name;

USE TransitIQ;
SELECT s.name AS schema_name, t.name AS table_name
FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE t.name = 'city';

USE TransitIQ;
GO

CREATE TABLE ods.city
(
    city_id      INT           NOT NULL PRIMARY KEY,
    country_code NVARCHAR(5)   NOT NULL,
    city_name    NVARCHAR(100) NOT NULL,
    country_name NVARCHAR(100) NOT NULL
);

INSERT INTO ods.city VALUES
(1, 'AE', 'Dubai',     'United_Arab_Emirates'),
(2, 'EG', 'Cairo',     'Egypt'),
(3, 'FR', 'France',    'France'),
(4, 'HK', 'Hong Kong', 'Hong_Kong'),
(5, 'BR', 'Brazil',    'Brazil');
GO

SELECT DISTINCT s.city_id, s.country_name AS in_data, c.country_name AS in_city_table
FROM ods.stops s
LEFT JOIN ods.city c ON c.city_id = s.city_id
ORDER BY s.city_id;

SELECT s.name AS schema_name, t.name AS table_name
FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name = 'dwh'
ORDER BY t.name;

SELECT
    (SELECT COUNT(*) FROM staging.stg_stop_times) AS staging_rows,
    (SELECT COUNT(*) FROM dwh.fact_stop_times)    AS fact_rows;

SELECT c.country_name, r.route_mode, COUNT(DISTINCT ft.trip_key) AS trips
FROM dwh.fact_trips ft
JOIN dwh.dim_city  c ON c.city_key  = ft.city_key
JOIN dwh.dim_route r ON r.route_key = ft.route_key
GROUP BY c.country_name, r.route_mode
ORDER BY c.country_name, trips DESC;

SELECT c.country_name, AVG(CAST(f.dwell_seconds AS FLOAT)) AS avg_dwell_seconds
FROM dwh.fact_stop_times f
JOIN dwh.dim_city c ON c.city_key = f.city_key
WHERE f.dwell_seconds BETWEEN 0 AND 3600
GROUP BY c.country_name;

USE TransitIQ;
GO

CREATE SCHEMA stream;
GO

CREATE TABLE stream.trip_updates_raw
(
    stream_id                 BIGINT IDENTITY(1,1) PRIMARY KEY,
    event_id                  NVARCHAR(36)  NOT NULL,
    event_type                NVARCHAR(30)  NOT NULL,
    event_time                DATETIME2(3)  NOT NULL,   -- UTC, when it happened
    city_id                   INT           NOT NULL,
    service_date              DATE          NOT NULL,
    vehicle_run_id            NVARCHAR(36)  NULL,
    global_trip_id            NVARCHAR(400) NOT NULL,
    global_stop_id            NVARCHAR(400) NULL,
    stop_sequence             INT           NULL,
    scheduled_arrival_seconds INT           NULL,
    delay_seconds             INT           NULL,
    schedule_relationship     NVARCHAR(20)  NOT NULL,
    kafka_topic               NVARCHAR(200) NOT NULL,
    kafka_partition           INT           NOT NULL,
    kafka_offset              BIGINT        NOT NULL,
    received_at               DATETIME2(3)  NOT NULL
        CONSTRAINT df_trip_updates_received DEFAULT SYSUTCDATETIME(),  -- when SQL Server got it
    raw_payload               NVARCHAR(4000) NULL
);

CREATE UNIQUE INDEX ux_trip_updates_event
    ON stream.trip_updates_raw (event_id) WITH (IGNORE_DUP_KEY = ON);

CREATE INDEX ix_trip_updates_received
    ON stream.trip_updates_raw (received_at);
GO

SELECT COUNT(*) AS total_records
FROM stream.trip_updates_raw;

SELECT TOP 10 *
FROM stream.trip_updates_raw
ORDER BY event_time DESC;

SELECT
    COUNT(*) AS total_events,
    COUNT(DISTINCT event_id) AS unique_events,
    COUNT(DISTINCT global_trip_id) AS unique_trips,
    COUNT(DISTINCT city_id) AS cities
FROM stream.trip_updates_raw;

SELECT COUNT(*) AS rows_total, MIN(received_at) AS first_received, MAX(received_at) AS last_received
FROM stream.trip_updates_raw;

SELECT TOP 10 event_id, event_time, received_at, global_trip_id, global_stop_id, delay_seconds, schedule_relationship
FROM stream.trip_updates_raw ORDER BY stream_id DESC;

-- توزيع الأحداث على الـpartitions
SELECT kafka_partition, COUNT(*) AS events, MAX(kafka_offset) AS last_offset
FROM stream.trip_updates_raw GROUP BY kafka_partition;

-- الأحداث المتأخرة (event_time أقدم من received_at بأكتر من 5 دقايق)
SELECT COUNT(*) AS late_events
FROM stream.trip_updates_raw
WHERE DATEDIFF(minute, event_time, received_at) >= 5;

-- كل مرة dbt يخلص، الرقم ده المفروض يزيد
SELECT COUNT(*) AS fact_rows, MAX(received_at) AS last_loaded FROM dwh.fact_trip_updates;

-- الفرق بين الـraw والـfact (المفروض صغير: الأحداث اللي لسه ما اتعالجتش)
SELECT
    (SELECT COUNT(*) FROM stream.trip_updates_raw) AS raw_rows,
    (SELECT COUNT(*) FROM dwh.fact_trip_updates)   AS fact_rows;

-- التأخير بالخط والساعة
SELECT TOP 20 r.route_short_name, a.event_hour, a.events, a.avg_delay_seconds, a.max_delay_seconds, a.pct_late_over_5min
FROM dwh.agg_trip_delay_hourly a
JOIN dwh.dim_route r ON r.route_key = a.route_key
ORDER BY a.event_hour DESC, a.avg_delay_seconds DESC;

-- تأخر النظام (latency) من الحدث للجدول
SELECT AVG(DATEDIFF(second, event_time, received_at)) AS avg_seconds_to_land
FROM stream.trip_updates_raw
WHERE DATEDIFF(minute, event_time, received_at) < 5;   -- من غير الأحداث المتأخرة عمدًا

-- توزيع فئات التأخير
SELECT delay_category, COUNT(*) AS events
FROM dwh.fact_trip_updates GROUP BY delay_category ORDER BY events DESC;


USE TransitIQ;
GO
ALTER TABLE stream.trip_updates_raw ADD event_source NVARCHAR(20) NOT NULL
    CONSTRAINT df_trip_updates_source DEFAULT 'simulator';
GO

SELECT COUNT(*) AS events, MAX(received_at) AS last_received
FROM stream.trip_updates_raw;

USE TransitIQ;
GO

CREATE TABLE ods.city_holidays (
    city_id       INT           NOT NULL,
    holiday_date  DATE          NOT NULL,
    holiday_name  NVARCHAR(200) NOT NULL,
    CONSTRAINT pk_ods_city_holidays PRIMARY KEY (city_id, holiday_date),
    CONSTRAINT fk_ods_city_holidays_city FOREIGN KEY (city_id) REFERENCES ods.city(city_id)
);
GO

-- أمثلة تجريبية للإجازات الرسمية (يمكنك التعديل أو الإضافة لاحقًا)
INSERT INTO ods.city_holidays (city_id, holiday_date, holiday_name) VALUES
(1, '2026-12-02', N'UAE National Day'),
(2, '2026-07-23', N'23 July Revolution Day'),
(2, '2026-10-06', N'Armed Forces Day'),
(3, '2026-07-14', N'Bastille Day'),
(4, '2026-10-01', N'National Day'),
(5, '2026-09-07', N'Independence Day');
GO

DROP TABLE [ods].[city_holidays];

USE master;
GO
CREATE LOGIN airflow_user WITH PASSWORD = N'TransitIQ_Airflow_2026!', CHECK_POLICY = OFF;
GO

USE TransitIQ;
GO
CREATE USER airflow_user FOR LOGIN airflow_user;
ALTER ROLE db_owner ADD MEMBER airflow_user;
GO

SELECT SERVERPROPERTY('IsIntegratedSecurityOnly') AS is_windows_only;
EXEC xp_instance_regwrite
    N'HKEY_LOCAL_MACHINE',
    N'Software\Microsoft\MSSQLServer\MSSQLServer',
    N'LoginMode',
    REG_DWORD,
    2;