from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

BASE_DIR = "/opt/airflow"
SPARK_PACKAGES = "io.delta:delta-spark_2.12:3.0.0"

default_args = {
    "owner":            "kinshuk",
    "depends_on_past":  False,
    "start_date":       datetime(2026, 1, 1),
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="bronze_to_silver",
    default_args=default_args,
    description="Reads Bronze Delta layer, cleans data, writes to Silver",
    schedule_interval="@daily",
    catchup=False,
    tags=["retailflow", "etl", "silver"],
) as dag:

    start = BashOperator(
        task_id="start_notification",
        bash_command='echo "🚀 Bronze→Silver DAG started at $(date)"',
    )

    run_transform = BashOperator(
        task_id="run_bronze_to_silver",
        bash_command=(
            f"spark-submit "
            f"--packages {SPARK_PACKAGES} "
            f"{BASE_DIR}/spark_jobs/transform_silver.py"
        ),
    )

    end = BashOperator(
        task_id="end_notification",
        bash_command='echo "✅ Bronze→Silver DAG completed at $(date)"',
    )

    start >> run_transform >> end