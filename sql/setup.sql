-- TransitIQ one-time SQL Server setup (SSMS). Safe to re-run: every step checks first.
-- dbt creates the staging and dwh schemas and tables by itself.

USE master;
GO
IF DB_ID('TransitIQ') IS NULL CREATE DATABASE TransitIQ;
GO
USE TransitIQ;
GO

IF SCHEMA_ID('ods')      IS NULL EXEC('CREATE SCHEMA ods      AUTHORIZATION dbo');
IF SCHEMA_ID('stream')   IS NULL EXEC('CREATE SCHEMA stream   AUTHORIZATION dbo');
IF SCHEMA_ID('semantic') IS NULL EXEC('CREATE SCHEMA semantic AUTHORIZATION dbo');
GO

-- reference table: one row per city feed
IF OBJECT_ID('ods.city', 'U') IS NULL
BEGIN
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
END
GO

-- streaming landing table (Kafka -> SQL Server)
IF OBJECT_ID('stream.trip_updates_raw', 'U') IS NULL
BEGIN
    CREATE TABLE stream.trip_updates_raw
    (
        stream_id                 BIGINT IDENTITY(1,1) PRIMARY KEY,
        event_id                  NVARCHAR(36)   NOT NULL,
        event_type                NVARCHAR(30)   NOT NULL,
        event_time                DATETIME2(3)   NOT NULL,           -- UTC, when it happened
        city_id                   INT            NOT NULL,
        service_date              DATE           NOT NULL,
        vehicle_run_id            NVARCHAR(36)   NULL,
        global_trip_id            NVARCHAR(400)  NOT NULL,
        global_stop_id            NVARCHAR(400)  NULL,
        stop_sequence             INT            NULL,
        scheduled_arrival_seconds INT            NULL,
        delay_seconds             INT            NULL,
        schedule_relationship     NVARCHAR(20)   NOT NULL,
        event_source              NVARCHAR(20)   NOT NULL
            CONSTRAINT df_trip_updates_source DEFAULT 'simulator',   -- simulator | manual
        kafka_topic               NVARCHAR(200)  NOT NULL,
        kafka_partition           INT            NOT NULL,
        kafka_offset              BIGINT         NOT NULL,
        received_at               DATETIME2(3)   NOT NULL
            CONSTRAINT df_trip_updates_received DEFAULT SYSUTCDATETIME(),  -- when SQL Server got it
        raw_payload               NVARCHAR(4000) NULL
    );

    -- duplicates (same event_id) are silently ignored: idempotent landing
    CREATE UNIQUE INDEX ux_trip_updates_event
        ON stream.trip_updates_raw (event_id) WITH (IGNORE_DUP_KEY = ON);
    CREATE INDEX ix_trip_updates_received
        ON stream.trip_updates_raw (received_at);
END
GO

-- Login used by Airflow (Docker) to reach SQL Server over TCP.
-- 1) CHANGE THE PASSWORD below, 2) use the same value as DB_PASSWORD in airflow/.env.
-- Needs "SQL Server and Windows authentication" mode (SSMS > Server Properties > Security) + a service restart.
USE master;
GO
IF SUSER_ID('airflow_user') IS NULL
    CREATE LOGIN airflow_user WITH PASSWORD = N'CHANGE_ME_STRONG_PASSWORD', CHECK_POLICY = ON;
GO
USE TransitIQ;
GO
IF USER_ID('airflow_user') IS NULL
    CREATE USER airflow_user FOR LOGIN airflow_user;
ALTER ROLE db_owner ADD MEMBER airflow_user;     -- dev convenience: dbt creates schemas/tables
GO
