import os
from datetime import datetime, timedelta
import pyodbc
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT_DIR = "/opt/airflow/transitiq_dbt"


def get_conn():
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('DB_HOST', 'host.docker.internal')},1433;"
        "DATABASE=TransitIQ;"
        f"UID={os.getenv('DB_USER', 'airflow_user')};"
        f"PWD={os.getenv('DB_PASSWORD')};"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(conn_str, autocommit=True, timeout=30)


def check_upstream_fact_rows():
    """Fails fast with a clear message if dwh.fact_trip_updates has no rows to aggregate."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM dwh.fact_trip_updates;")
    fact_count = cur.fetchone()[0]
    conn.close()

    if fact_count == 0:
        raise ValueError(
            "dwh.fact_trip_updates has 0 rows! Run transitiq_streaming_microbatch or "
            "transitiq_manual_stream_batch first so there are events to aggregate."
        )
    print(f"Upstream check passed: dwh.fact_trip_updates has {fact_count} rows.")


def verify_agg_populated():
    """Verifies semantic.agg_trip_delay_hourly now contains aggregated rows."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM semantic.agg_trip_delay_hourly;")
    agg_count = cur.fetchone()[0]
    conn.close()

    if agg_count == 0:
        raise ValueError(
            "semantic.agg_trip_delay_hourly is still empty after dbt run. "
            "Check dim_route / dim_city join keys in agg_trip_delay_hourly.sql."
        )
    print(f"Success: semantic.agg_trip_delay_hourly now has {agg_count} rows.")


with DAG(
    dag_id="transitiq_fill_agg_trip_delay_hourly",
    description="Populates and tests semantic.agg_trip_delay_hourly from dwh.fact_trip_updates",
    start_date=datetime(2026, 11, 28),
    schedule=None,                       # manual backfill/repair tool; the streaming DAG already keeps the aggregate current,
    catchup=False,
    max_active_runs=1,
    params={
        "full_refresh": Param(
            False,
            type="boolean",
            title="Full Refresh (--full-refresh)",
            description="Rebuild semantic.agg_trip_delay_hourly from all rows in dwh.fact_trip_updates",
        ),
    },
    default_args={
        "owner": "hany",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["transitiq", "semantic", "aggregation", "dbt"],
) as dag:

    check_source = PythonOperator(
        task_id="check_fact_trip_updates_not_empty",
        python_callable=check_upstream_fact_rows,
    )

    build_agg_hourly = BashOperator(
        task_id="dbt_run_agg_trip_delay_hourly",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --target docker --select agg_trip_delay_hourly "
            "{% if params.full_refresh %}--full-refresh{% endif %}"
        ),
    )

    test_agg_hourly = BashOperator(
        task_id="dbt_test_agg_trip_delay_hourly",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test --target docker --select agg_trip_delay_hourly"
        ),
    )

    verify_target = PythonOperator(
        task_id="verify_agg_trip_delay_hourly_populated",
        python_callable=verify_agg_populated,
    )

    check_source >> build_agg_hourly >> test_agg_hourly >> verify_target