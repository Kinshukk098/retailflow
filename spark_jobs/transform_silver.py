import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, upper, trim, to_timestamp, when, lit

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_PATH = os.path.join(BASE_DIR, "delta_tables", "bronze", "orders")
SILVER_PATH = os.path.join(BASE_DIR, "delta_tables", "silver", "orders")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailFlow-BronzeToSilver")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def run_data_quality_checks(df, stage: str):
    total = df.count()
    print(f"\n📊 Data Quality Report — {stage}")
    print(f"   Total rows       : {total:,}")
    print(f"   Null order_ids   : {df.filter(col('order_id').isNull()).count():,}")
    print(f"   Null amounts     : {df.filter(col('total_amount').isNull()).count():,}")
    print(f"   Invalid amounts  : {df.filter(col('total_amount') <= 0).count():,}")
    print(f"   Distinct stores  : {df.select('store_id').distinct().count()}")
    print(f"   Distinct products: {df.select('product_name').distinct().count()}\n")


def main():
    print("🚀 Starting Bronze → Silver Transformation...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"📂 Reading from Bronze: {BRONZE_PATH}")
    bronze_df = spark.read.format("delta").load(BRONZE_PATH)
    run_data_quality_checks(bronze_df, "BRONZE (before cleaning)")

    silver_df = (
        bronze_df
        .filter(col("order_id").isNotNull())
        .filter(col("store_id").isNotNull())
        .filter(col("total_amount").isNotNull())
        .filter(col("total_amount") > 0)
        .withColumn("status",          upper(trim(col("status"))))
        .withColumn("category",        upper(trim(col("category"))))
        .withColumn("store_id",        upper(trim(col("store_id"))))
        .withColumn("payment_method",  trim(col("payment_method")))
        .withColumn("order_timestamp", to_timestamp(col("timestamp")))
        .withColumn("is_high_value",
                    when(col("total_amount") >= 500, lit(True)).otherwise(lit(False)))
        .dropDuplicates(["order_id"])
        .select(
            "order_id", "store_id", "customer_id",
            "product_name", "category",
            "quantity", "unit_price", "total_amount",
            "status", "payment_method",
            "order_timestamp", "is_high_value",
            "ingestion_time",
        )
    )

    run_data_quality_checks(silver_df, "SILVER (after cleaning)")

    print(f"💾 Writing to Silver layer: {SILVER_PATH}")
    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .save(SILVER_PATH)
    )

    count = spark.read.format("delta").load(SILVER_PATH).count()
    print(f"✅ Silver layer updated! Total records: {count:,}")

if __name__ == "__main__":
    main()