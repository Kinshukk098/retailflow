from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor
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
    dag_id="silver_to_gold",
    default_args=default_args,
    description="Reads Silver Delta layer, builds 3 Gold analytics tables",
    schedule_interval="@daily",
    catchup=False,
    tags=["retailflow", "etl", "gold", "analytics"],
) as dag:

    wait_for_silver = ExternalTaskSensor(
        task_id="wait_for_bronze_to_silver",
        external_dag_id="bronze_to_silver",
        external_task_id="end_notification",
        timeout=3600,
        poke_interval=60,
        mode="poke",
    )

    start = BashOperator(
        task_id="start_notification",
        bash_command='echo "🚀 Silver→Gold DAG started at $(date)"',
    )

    run_gold = BashOperator(
        task_id="run_silver_to_gold",
        bash_command=(
            f"spark-submit "
            f"--packages {SPARK_PACKAGES} "
            f"{BASE_DIR}/spark_jobs/build_gold.py"
        ),
    )

    end = BashOperator(
        task_id="end_notification",
        bash_command='echo "✅ Silver→Gold DAG completed at $(date)"',
    )

    wait_for_silver >> start >> run_gold >> end