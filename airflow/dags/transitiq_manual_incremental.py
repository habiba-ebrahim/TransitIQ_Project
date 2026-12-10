from datetime import datetime
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

PROJECT_DIR = "/opt/airflow"
DBT_DIR = "/opt/airflow/transitiq_dbt"

with DAG(
    dag_id="transitiq_manual_stream_batch",
    description="Manual GUI-configured streaming micro-batch with custom duplicate rate, late rate, and event count",
    start_date=datetime(2026, 11, 27),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "city_id": Param(
            2,
            type="integer",
            minimum=1,
            title="City ID",
            description="Target city_id from ods.city (e.g., 1=Dubai, 2=Cairo, 3=France)",
        ),
        "trips": Param(
            100,
            type="integer",
            minimum=1,
            title="Trips Count (--trips)",
            description="Number of trips sampled from ODS",
        ),
        "active": Param(
            20,
            type="integer",
            minimum=1,
            title="Active Vehicles (--active)",
            description="Number of concurrent simulated vehicles",
        ),
        "rate": Param(
            50.0,
            type="number",
            minimum=0.1,
            title="Rate (--rate)",
            description="Events emitted per second",
        ),
        "max_events": Param(
            200,
            type="integer",
            minimum=1,
            title="Max Events (--max-events)",
            description="Total events to emit in this micro-batch",
        ),
        "dup_rate": Param(
            0.05,
            type="number",
            minimum=0.0,
            maximum=1.0,
            title="Duplicate Rate (--dup-rate)",
            description="Probability of duplicate event_id (0.0 to 1.0)",
        ),
        "late_rate": Param(
            0.10,
            type="number",
            minimum=0.0,
            maximum=1.0,
            title="Late Arrival Rate (--late-rate)",
            description="Probability of out-of-order late events (0.0 to 1.0)",
        ),
    },
    default_args={
        "owner": "hany",
        "retries": 0,
    },
    tags=["transitiq", "streaming", "incremental", "manual"],
) as dag:

    produce_custom_stream_events = BashOperator(
        task_id="produce_custom_stream_events",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -m streaming.producer "
            "--city-id {{ params.city_id }} "
            "--trips {{ params.trips }} "
            "--active {{ params.active }} "
            "--rate {{ params.rate }} "
            "--max-events {{ params.max_events }} "
            "--dup-rate {{ params.dup_rate }} "
            "--late-rate {{ params.late_rate }}"
        ),
    )

    consume_to_raw_table = BashOperator(
        task_id="consume_to_raw_table",
        bash_command=f"cd {PROJECT_DIR} && python -m streaming.consumer --drain",
    )

    dbt_merge_incremental_stream = BashOperator(
        task_id="dbt_merge_incremental_stream",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --target docker --select stg_trip_updates fact_trip_updates agg_trip_delay_hourly"
        ),
    )

    dbt_test_stream_models = BashOperator(
        task_id="dbt_test_stream_models",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test --target docker --select stg_trip_updates fact_trip_updates agg_trip_delay_hourly"
        ),
    )

    trigger_dashboard_refresh = TriggerDagRunOperator(
        task_id="trigger_dashboard_refresh",
        trigger_dag_id="transitiq_streamlit_plotly_dashboard",
        wait_for_completion=False,
        reset_dag_run=True,
    )

    (
        produce_custom_stream_events
        >> consume_to_raw_table
        >> dbt_merge_incremental_stream
        >> dbt_test_stream_models
        >> trigger_dashboard_refresh
    )