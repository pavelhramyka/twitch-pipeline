from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="followers_daily",
    description="Twitch followers per streamer: raw in S3, then streamer_followers in ClickHouse",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule="30 0 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["twitch", "followers"],
) as dag:
    fetch = BashOperator(
        task_id="fetch_followers_to_raw",
        bash_command="PYTHONPATH=/opt/airflow/src python /opt/airflow/src/api_data/ingest_followers.py --date {{ ds }}",
        retries=2,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(hours=6),
    )
    load = BashOperator(
        task_id="load_streamer_followers",
        bash_command="PYTHONPATH=/opt/airflow/src python /opt/airflow/src/data_processing/load_followers.py --date {{ ds }}",
        trigger_rule="all_done",
        retries=2,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=15),
    )
    fetch >> load