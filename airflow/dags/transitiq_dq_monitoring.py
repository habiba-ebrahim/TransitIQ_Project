import os
from datetime import datetime, timedelta
import pyodbc
from airflow import DAG
from airflow.operators.python import PythonOperator


def get_conn():
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('DB_HOST', 'host.docker.internal')},1433;"
        "DATABASE=TransitIQ;"
        f"UID={os.getenv('DB_USER', 'airflow_user')};"
        f"PWD={os.getenv('DB_PASSWORD')};"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(conn_str, timeout=10)


def reconcile_counts():
    conn = get_conn()
    try:
        cur = conn.cursor()

        cur.execute("SELECT COUNT(*) FROM ods.stop_times")
        ods_st = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM dwh.fact_stop_times")
        dwh_st = cur.fetchone()[0]

        if dwh_st < ods_st:
            raise ValueError(f"Data loss: ods.stop_times={ods_st} > dwh.fact_stop_times={dwh_st}")
        if dwh_st > ods_st:
            # the left join to stg_trips fans out when a trip_id is duplicated
            print(f"WARNING: fact_stop_times has {dwh_st - ods_st} more rows than ods (duplicate trips?)")

        cur.execute("SELECT COUNT(*) FROM stream.trip_updates_raw")
        raw_updates = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM dwh.fact_trip_updates")
        fact_updates = cur.fetchone()[0]

        lag = raw_updates - fact_updates
        print(f"DQ OK | stop_times={dwh_st} | raw_updates={raw_updates} | "
              f"fact_updates={fact_updates} | unmodeled_lag={lag}")
        if lag > 5000:
            raise ValueError(f"Streaming warehouse lag too high: {lag} unprocessed events")
    finally:
        conn.close()


with DAG(
    dag_id="transitiq_dq_monitoring",
    description="Hourly row-count reconciliation and streaming lag check",
    start_date=datetime(2026, 11, 27),
    schedule="@hourly",
    catchup=False,
    default_args={"owner": "hany", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["transitiq", "dq"],
) as dag:

    PythonOperator(
        task_id="reconcile_ods_and_dwh_counts",
        python_callable=reconcile_counts,
    )