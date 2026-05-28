import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_PATH = os.path.join(BASE_DIR, "delta_tables", "bronze", "orders")
CHECKPOINT_PATH = os.path.join(BASE_DIR, "delta_tables", "bronze", "_checkpoint")
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC  = "orders"

ORDER_SCHEMA = StructType([
    StructField("order_id",       StringType(),  True),
    StructField("store_id",       StringType(),  True),
    StructField("product_name",   StringType(),  True),
    StructField("category",       StringType(),  True),
    StructField("quantity",       IntegerType(), True),
    StructField("unit_price",     DoubleType(),  True),
    StructField("total_amount",   DoubleType(),  True),
    StructField("status",         StringType(),  True),
    StructField("payment_method", StringType(),  True),
    StructField("customer_id",    StringType(),  True),
    StructField("timestamp",      StringType(),  True),
])



from pyspark.sql import SparkSession

def create_spark_session():
    spark = SparkSession.builder \
        .appName("KafkaToBronze") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    print("🚀 Starting Kafka → Bronze Streaming Job...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df
        .select(
            from_json(col("value").cast("string"), ORDER_SCHEMA).alias("data"),
            col("timestamp").alias("kafka_timestamp"),
            col("partition"),
            col("offset"),
        )
        .select(
            "data.*", "kafka_timestamp", "partition", "offset",
            current_timestamp().alias("ingestion_time"),
        )
    )

    print(f"📂 Writing to Bronze layer: {BRONZE_PATH}")
    query = (
        parsed_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .option("mergeSchema", "true")
        .start(BRONZE_PATH)
    )

    print("✅ Streaming job running! Press Ctrl+C to stop.")
    query.awaitTermination()

if __name__ == "__main__":
    main()