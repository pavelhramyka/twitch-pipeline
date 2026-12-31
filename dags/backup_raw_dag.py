from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="backup_raw",
    description="Daily backup of finished raw days from MinIO to Google Drive (tar.gz per day)",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule="53 0 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["twitch", "backup"],
) as dag:
    BashOperator(
        task_id="backup_raw_to_drive",
        bash_command="PYTHONPATH=/opt/airflow/src python /opt/airflow/src/backup_raw.py",
        execution_timeout=timedelta(hours=2),
    )