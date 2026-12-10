from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

PROJECT_DIR = "/opt/airflow"
DBT_DIR = "/opt/airflow/transitiq_dbt"

with DAG(
    dag_id="transitiq_streaming_microbatch",
    description="Streaming micro-batch: Producer -> Kafka -> Consumer -> dbt -> Tests -> Dashboard refresh",
    start_date=datetime(2026, 11, 27),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "hany",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["transitiq", "streaming", "kafka", "dbt"],
) as dag:

    run_kafka_producer = BashOperator(
        task_id="run_kafka_producer",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -m streaming.producer --city-id 2 --trips 100 --active 20 --rate 50 --max-events 200"
        ),
    )

    run_kafka_consumer = BashOperator(
        task_id="run_kafka_consumer",
        bash_command=f"cd {PROJECT_DIR} && python -m streaming.consumer --drain",
    )

    dbt_run_streaming = BashOperator(
        task_id="dbt_run_streaming_models",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --target docker --select stg_trip_updates fact_trip_updates agg_trip_delay_hourly"
        ),
    )

    dbt_test_streaming = BashOperator(
        task_id="dbt_test_streaming_models",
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
        run_kafka_producer
        >> run_kafka_consumer
        >> dbt_run_streaming
        >> dbt_test_streaming
        >> trigger_dashboard_refresh
    )
