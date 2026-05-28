from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import os

DELTA_BASE = os.path.join(os.path.expanduser("~"), "Projects/retailflow/delta_tables")
PG_URL = "jdbc:postgresql://localhost:5432/airflow"
PG_PROPS = {
    "user": "airflow",
    "password": os.getenv("POSTGRES_PASSWORD", "airflow"),
    "driver": "org.postgresql.Driver"
}

builder = SparkSession.builder.appName("GoldToPostgres") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.jars.packages",
            "org.postgresql:postgresql:42.7.1")

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

tables = {
    "gold_daily_revenue":       f"{DELTA_BASE}/gold/daily_revenue",
    "gold_top_products":        f"{DELTA_BASE}/gold/top_products",
    "gold_store_monthly_growth":f"{DELTA_BASE}/gold/store_monthly_growth",
}

for table_name, path in tables.items():
    df = spark.read.format("delta").load(path)
    df.write.jdbc(
        url=PG_URL,
        table=table_name,
        mode="overwrite",      # overwrites each run — fine for analytics
        properties=PG_PROPS
    )
    print(f"✅ Written {df.count()} rows → {table_name}")

spark.stop()
print("\n🏆 All Gold tables synced to Postgres!")