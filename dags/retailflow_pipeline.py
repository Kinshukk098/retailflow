from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'retailflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='retailflow_pipeline',
    default_args=default_args,
    description='End-to-end RetailFlow data pipeline: Bronze → Silver → Gold → Postgres',
    schedule_interval='@daily',
    start_date=datetime(2026, 5, 28),
    catchup=False,
    tags=['retailflow', 'spark', 'delta'],
) as dag:

    bronze = BashOperator(
        task_id='run_bronze_job',
        bash_command="""
        cd /opt/airflow && spark-submit \
          --packages "io.delta:delta-spark_2.12:3.0.0" \
          --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
          --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
          spark_jobs/bronze_job.py
        """,
    )

    silver = BashOperator(
        task_id='run_silver_job',
        bash_command="""
        cd /opt/airflow && spark-submit \
          --packages "io.delta:delta-spark_2.12:3.0.0" \
          --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
          --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
          spark_jobs/silver_job.py
        """,
    )

    gold = BashOperator(
        task_id='run_gold_job',
        bash_command="""
        cd /opt/airflow && spark-submit \
          --packages "io.delta:delta-spark_2.12:3.0.0" \
          --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
          --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
          spark_jobs/gold_job.py
        """,
    )

    sync_postgres = BashOperator(
        task_id='sync_gold_to_postgres',
        bash_command="""
        cd /opt/airflow && spark-submit \
          --packages "io.delta:delta-spark_2.12:3.0.0,org.postgresql:postgresql:42.7.1" \
          --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
          --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
          scripts/gold_to_postgres.py
        """,
    )

    # Pipeline order: Bronze → Silver → Gold → Postgres
    bronze >> silver >> gold >> sync_postgres

