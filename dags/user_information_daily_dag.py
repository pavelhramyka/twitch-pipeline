from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="user_information_daily",
    description="Twitch channel attributes (Get Users): raw in S3, then the user_information change log in ClickHouse",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule="30 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["twitch", "user_information"],
) as dag:
    fetch = BashOperator(
        task_id="fetch_user_information_to_raw",
        bash_command="PYTHONPATH=/opt/airflow/src python /opt/airflow/src/api_data/ingest_user_information.py --date {{ ds }}",
        retries=2,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(hours=1),
    )
    load = BashOperator(
        task_id="load_user_information",
        bash_command="PYTHONPATH=/opt/airflow/src python /opt/airflow/src/data_processing/load_user_information.py --date {{ ds }}",
        trigger_rule="all_done",
        retries=2,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=15),
    )
    fetch >> load
