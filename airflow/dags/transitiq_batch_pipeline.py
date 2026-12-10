import os
from datetime import datetime, timedelta
import pyodbc
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_DIR = "/opt/airflow"
DBT_DIR = "/opt/airflow/transitiq_dbt"


def truncate_all_tables():
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('DB_HOST', 'host.docker.internal')},1433;"
        "DATABASE=TransitIQ;"
        f"UID={os.getenv('DB_USER', 'airflow_user')};"
        f"PWD={os.getenv('DB_PASSWORD')};"
        "TrustServerCertificate=yes;"
    )
    sql = """
    DECLARE @sql NVARCHAR(MAX) = N'';

    SELECT @sql += N'TRUNCATE TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name) + N';' + CHAR(10)
    FROM sys.tables t
    JOIN sys.schemas s ON s.schema_id = t.schema_id
    WHERE (s.name = 'ods' AND t.name <> 'city')
       OR s.name IN ('dwh', 'stream', 'semantic');

    EXEC sp_executesql @sql;
    """
    conn = pyodbc.connect(conn_str, autocommit=True, timeout=15)
    cur = conn.cursor()
    cur.execute(sql)
    conn.close()
    print("All ODS (except ods.city), DWH, and stream tables truncated successfully.")


with DAG(
    dag_id="transitiq_batch_pipeline",
    description="Full initial load: Truncate -> GTFS .txt to ODS -> dbt staging & DWH",
    start_date=datetime(2026, 11, 27),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "hany",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["transitiq", "batch", "ingestion", "dbt"],
) as dag:

    truncate_tables = PythonOperator(
        task_id="truncate_all_tables",
        python_callable=truncate_all_tables,
    )

    load_gtfs_to_ods = BashOperator(
        task_id="load_gtfs_to_ods",
        bash_command=f"cd {PROJECT_DIR} && python -m ingestion.loader",
    )

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"cd {DBT_DIR} && dbt run --target docker --select staging --exclude stg_trip_updates",
    )

    dbt_test_staging = BashOperator(
        task_id="dbt_test_staging",
        bash_command=f"cd {DBT_DIR} && dbt test --target docker --select staging --exclude stg_trip_updates",
    )

    dbt_run_dimensions = BashOperator(
        task_id="dbt_run_dimensions",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --target docker --select dim_city dim_date dim_agency dim_route dim_stop dim_trip dim_service"
        ),
    )

    dbt_run_batch_facts = BashOperator(
        task_id="dbt_run_batch_facts",
        bash_command=f"cd {DBT_DIR} && dbt run --target docker --select fact_stop_times fact_trips",
    )

    dbt_test_marts = BashOperator(
        task_id="dbt_test_marts",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test --target docker --select marts --exclude fact_trip_updates agg_trip_delay_hourly"
        ),
    )

    (
        truncate_tables
        >> load_gtfs_to_ods
        >> dbt_run_staging
        >> dbt_test_staging
        >> dbt_run_dimensions
        >> dbt_run_batch_facts
        >> dbt_test_marts
    )