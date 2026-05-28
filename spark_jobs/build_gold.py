import os
from pyspark.sql import SparkSession

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SILVER_PATH     = os.path.join(BASE_DIR, "delta_tables", "silver", "orders")
GOLD_DAILY_REV  = os.path.join(BASE_DIR, "delta_tables", "gold", "daily_revenue")
GOLD_TOP_PRODS  = os.path.join(BASE_DIR, "delta_tables", "gold", "top_products")
GOLD_STORE_GROW = os.path.join(BASE_DIR, "delta_tables", "gold", "store_monthly_growth")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailFlow-SilverToGold")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def build_daily_revenue(spark, silver_df):
    print("  🏗️  Building gold/daily_revenue...")
    silver_df.createOrReplaceTempView("silver_orders")
    daily_rev = spark.sql("""
        SELECT
            store_id,
            DATE(order_timestamp)               AS order_date,
            COUNT(*)                            AS total_orders,
            SUM(total_amount)                   AS total_revenue,
            ROUND(AVG(total_amount), 2)         AS avg_order_value,
            SUM(quantity)                       AS total_units_sold,
            COUNT(DISTINCT customer_id)         AS unique_customers,
            SUM(CASE WHEN is_high_value = true THEN 1 ELSE 0 END) AS high_value_orders
        FROM silver_orders
        WHERE status IN ('DELIVERED', 'SHIPPED')
        GROUP BY store_id, DATE(order_timestamp)
        ORDER BY order_date DESC, total_revenue DESC
    """)
    daily_rev.write.format("delta").mode("overwrite").save(GOLD_DAILY_REV)
    print(f"     ✅ Written {daily_rev.count():,} rows to gold/daily_revenue")


def build_top_products(spark, silver_df):
    print("  🏗️  Building gold/top_products...")
    silver_df.createOrReplaceTempView("silver_orders")
    top_prods = spark.sql("""
        WITH product_stats AS (
            SELECT
                product_name, category,
                COUNT(*)                        AS total_orders,
                SUM(total_amount)               AS total_revenue,
                SUM(quantity)                   AS total_units_sold,
                ROUND(AVG(unit_price), 2)       AS avg_unit_price,
                COUNT(DISTINCT store_id)        AS stores_selling,
                COUNT(DISTINCT customer_id)     AS unique_buyers
            FROM silver_orders
            GROUP BY product_name, category
        )
        SELECT
            *,
            DENSE_RANK() OVER (ORDER BY total_revenue DESC)                       AS overall_rank,
            DENSE_RANK() OVER (PARTITION BY category ORDER BY total_revenue DESC) AS rank_in_category
        FROM product_stats
        ORDER BY overall_rank
    """)
    top_prods.write.format("delta").mode("overwrite").save(GOLD_TOP_PRODS)
    print(f"     ✅ Written {top_prods.count():,} rows to gold/top_products")


def build_store_monthly_growth(spark, silver_df):
    print("  🏗️  Building gold/store_monthly_growth...")
    silver_df.createOrReplaceTempView("silver_orders")
    monthly_growth = spark.sql("""
        WITH monthly_sales AS (
            SELECT
                store_id,
                DATE_FORMAT(order_timestamp, 'yyyy-MM') AS year_month,
                COUNT(*)                                AS total_orders,
                ROUND(SUM(total_amount), 2)             AS monthly_revenue
            FROM silver_orders
            GROUP BY store_id, DATE_FORMAT(order_timestamp, 'yyyy-MM')
        ),
        with_lag AS (
            SELECT *, LAG(monthly_revenue) OVER (
                PARTITION BY store_id ORDER BY year_month
            ) AS prev_month_revenue
            FROM monthly_sales
        )
        SELECT
            store_id, year_month, total_orders, monthly_revenue,
            COALESCE(prev_month_revenue, 0) AS prev_month_revenue,
            CASE
                WHEN prev_month_revenue IS NULL OR prev_month_revenue = 0 THEN NULL
                ELSE ROUND((monthly_revenue - prev_month_revenue) / prev_month_revenue * 100, 2)
            END AS mom_growth_pct
        FROM with_lag
        ORDER BY store_id, year_month
    """)
    monthly_growth.write.format("delta").mode("overwrite").save(GOLD_STORE_GROW)
    print(f"     ✅ Written {monthly_growth.count():,} rows to gold/store_monthly_growth")


def main():
    print("🚀 Starting Silver → Gold Transformation...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print(f"📂 Reading from Silver: {SILVER_PATH}")
    silver_df = spark.read.format("delta").load(SILVER_PATH)
    print(f"   Total silver records: {silver_df.count():,}\n")
    print("🏗️  Building Gold tables...")
    build_daily_revenue(spark, silver_df)
    build_top_products(spark, silver_df)
    build_store_monthly_growth(spark, silver_df)
    print("\n🏆 All Gold tables built successfully!")

if __name__ == "__main__":
    main()