import os
from datetime import datetime, timedelta

import pandas as pd
import pyodbc
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT_DIR = "/opt/airflow/transitiq_dbt"
CACHE_DIR = "/opt/airflow/data/analytics_cache"

# the semantic layer: built by dbt (models/semantic), exported here for the dashboard
SEMANTIC_MARTS = [
    "semantic.mart_city_transit_overview",
    "semantic.mart_route_performance",
    "semantic.mart_hourly_delay_trends",
    "semantic.mart_daily_delay_trends",
]


def get_sqlserver_conn():
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.getenv('DB_HOST', 'host.docker.internal')},1433;"
        "DATABASE=TransitIQ;"
        f"UID={os.getenv('DB_USER', 'airflow_user')};"
        f"PWD={os.getenv('DB_PASSWORD')};"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(conn_str, autocommit=True, timeout=30)


def export_parquet_cache():
    """Exports the semantic marts to Parquet (data/analytics_cache) for the Streamlit dashboard."""
    os.makedirs(CACHE_DIR, exist_ok=True)
    conn = get_sqlserver_conn()
    try:
        for tbl in SEMANTIC_MARTS:
            df = pd.read_sql(f"SELECT * FROM {tbl}", conn)
            name = tbl.split(".")[1]
            tmp = os.path.join(CACHE_DIR, f"{name}.parquet.tmp")
            out = os.path.join(CACHE_DIR, f"{name}.parquet")
            df.to_parquet(tmp, index=False)
            os.replace(tmp, out)                      # atomic swap: the dashboard never reads a half-written file
            print(f"Exported {len(df)} rows -> {out}")
    finally:
        conn.close()


with DAG(
    dag_id="transitiq_streamlit_plotly_dashboard",
    description="Rebuilds the semantic-layer BI marts with dbt and exports Parquet snapshots for the dashboard",
    start_date=datetime(2026, 11, 28),
    schedule=None,                      # triggered by the streaming DAGs
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "hany",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["transitiq", "semantic", "dashboard"],
) as dag:

    dbt_run_marts = BashOperator(
        task_id="dbt_run_semantic_marts",
        bash_command=f"cd {DBT_DIR} && dbt run --target docker --select tag:bi_mart",
    )

    dbt_test_marts = BashOperator(
        task_id="dbt_test_semantic_marts",
        bash_command=f"cd {DBT_DIR} && dbt test --target docker --select semantic",
    )

    export_cache = PythonOperator(
        task_id="export_parquet_cache",
        python_callable=export_parquet_cache,
    )

    dbt_run_marts >> dbt_test_marts >> export_cache
