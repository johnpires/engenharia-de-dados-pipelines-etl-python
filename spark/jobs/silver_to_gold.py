"""
PySpark job: Silver -> Gold aggregations
Builds analytical Gold layer tables from cleaned Silver data.

Usage:
    spark-submit silver_to_gold.py --job daily_revenue --date 2024-01-15
"""
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_session(app_name: str = "SilverToGold") -> SparkSession:
    try:
        from delta import configure_spark_with_delta_pip
        builder = (
            SparkSession.builder
            .appName(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
            .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
            .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
        )
        return configure_spark_with_delta_pip(builder).getOrCreate()
    except ImportError:
        return SparkSession.builder.appName(app_name).getOrCreate()


def build_daily_revenue(spark: SparkSession, run_date: str, bucket: str = "datalake"):
    """Aggregate daily revenue metrics."""
    orders = spark.read.format("delta").load(f"s3a://{bucket}/silver/orders_cleaned/")

    daily = (
        orders
        .filter(F.col("order_date") == run_date)
        .filter(F.col("status") == "completed")
        .groupBy("order_date")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("gross_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum(
                F.when(F.col("is_weekend"), F.col("total_amount"))
            ).alias("weekend_revenue"),
            F.min("total_amount").alias("min_order_value"),
            F.max("total_amount").alias("max_order_value"),
        )
        .withColumn("gold_created_at", F.current_timestamp())
    )

    gold_path = f"s3a://{bucket}/gold/daily_revenue/"
    daily.write.format("delta").mode("append").save(gold_path)
    print(f"Daily revenue built for {run_date}: {daily.count()} rows")


def build_customer_ltv(spark: SparkSession, bucket: str = "datalake"):
    """Build customer lifetime value table."""
    orders = spark.read.format("delta").load(f"s3a://{bucket}/silver/orders_cleaned/")
    customers = spark.read.format("delta").load(f"s3a://{bucket}/silver/customers_enriched/")

    order_stats = (
        orders
        .filter(F.col("status") == "completed")
        .groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_spent"),
            F.avg("total_amount").alias("avg_order_value"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
            F.datediff(
                F.max("order_date"), F.min("order_date")
            ).alias("customer_lifespan_days"),
        )
    )

    ltv = (
        customers
        .join(order_stats, "customer_id", "left")
        .withColumn("ltv_segment",
            F.when(F.col("total_spent") > 10000, "VIP")
            .when(F.col("total_spent") > 1000, "HIGH")
            .when(F.col("total_spent") > 100, "MED")
            .otherwise("LOW"))
        .withColumn("gold_created_at", F.current_timestamp())
    )

    gold_path = f"s3a://{bucket}/gold/customer_ltv/"
    ltv.write.format("delta").mode("overwrite").save(gold_path)
    print(f"Customer LTV built: {ltv.count()} customers")


def build_product_performance(spark: SparkSession, bucket: str = "datalake"):
    """Build product performance metrics."""
    items = spark.read.format("delta").load(f"s3a://{bucket}/silver/order_items_clean/")
    orders = spark.read.format("delta").load(f"s3a://{bucket}/silver/orders_cleaned/")
    products = spark.read.format("delta").load(f"s3a://{bucket}/silver/products_clean/")

    joined = (
        items
        .join(orders.filter(F.col("status") == "completed").select("order_id"), "order_id")
        .groupBy("product_id")
        .agg(
            F.count("item_id").alias("total_sales"),
            F.sum("quantity").alias("total_units_sold"),
            F.sum(F.col("quantity") * F.col("unit_price")).alias("total_revenue"),
            F.avg("unit_price").alias("avg_selling_price"),
        )
    )

    perf = (
        products
        .join(joined, "product_id", "left")
        .fillna(0, subset=["total_sales", "total_units_sold", "total_revenue"])
        .withColumn("gold_created_at", F.current_timestamp())
    )

    gold_path = f"s3a://{bucket}/gold/product_performance/"
    perf.write.format("delta").mode("overwrite").save(gold_path)
    print(f"Product performance built: {perf.count()} products")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", required=True,
                        choices=["daily_revenue", "customer_ltv", "product_performance"])
    parser.add_argument("--date", help="YYYY-MM-DD (required for daily_revenue)")
    parser.add_argument("--bucket", default="datalake")
    args = parser.parse_args()

    spark = create_spark_session()

    if args.job == "daily_revenue":
        build_daily_revenue(spark, args.date, args.bucket)
    elif args.job == "customer_ltv":
        build_customer_ltv(spark, args.bucket)
    elif args.job == "product_performance":
        build_product_performance(spark, args.bucket)

    spark.stop()
