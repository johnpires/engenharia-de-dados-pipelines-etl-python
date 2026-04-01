"""
PySpark job: Bronze -> Silver transformation
Cleans and enriches raw data from the Bronze layer.

Usage:
    spark-submit bronze_to_silver.py --table orders --date 2024-01-15
"""
import sys
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType


def create_spark_session(app_name: str = "BronzeToSilver") -> SparkSession:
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
            .config("spark.hadoop.fs.s3a.impl",
                    "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
        return configure_spark_with_delta_pip(builder).getOrCreate()
    except ImportError:
        return SparkSession.builder.appName(app_name).getOrCreate()


def process_orders(spark: SparkSession, run_date: str, bucket: str = "datalake"):
    year, month, day = run_date[:4], run_date[5:7], run_date[8:10]
    bronze_path = f"s3a://{bucket}/bronze/orders/year={year}/month={month}/day={day}/"

    df = spark.read.parquet(bronze_path)

    df_clean = (
        df
        .dropDuplicates(["order_id"])
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
        .withColumn("total_amount", F.col("total_amount").cast(DoubleType()))
        .withColumn("total_amount",
                    F.when(F.col("total_amount") < 0, None)
                    .otherwise(F.col("total_amount")))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("order_date", F.to_date(F.col("created_at")))
        .withColumn("order_month", F.date_format(F.col("created_at"), "yyyy-MM"))
        .withColumn("day_of_week", F.dayofweek(F.col("created_at")))
        .withColumn("is_weekend", F.col("day_of_week").isin([1, 7]))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    silver_path = f"s3a://{bucket}/silver/orders_cleaned/"

    (
        df_clean.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("order_month")
        .save(silver_path)
    )

    count = df_clean.count()
    print(f"Silver orders: {count} rows written to {silver_path}")
    return count


def process_customers(spark: SparkSession, bucket: str = "datalake"):
    df = spark.read.parquet(f"s3a://{bucket}/bronze/customers/")

    df_clean = (
        df
        .dropDuplicates(["customer_id"])
        .fillna({"phone": "N/A", "city": "Unknown", "state": "Unknown"})
        .withColumn("email", F.lower(F.col("email")))
        .withColumn("full_name",
                    F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
        .withColumn("customer_since", F.to_date(F.col("created_at")))
        .withColumn("days_as_customer",
                    F.datediff(F.current_date(), F.col("customer_since")))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    silver_path = f"s3a://{bucket}/silver/customers_enriched/"
    df_clean.write.format("delta").mode("overwrite").save(silver_path)

    count = df_clean.count()
    print(f"Silver customers: {count} rows written to {silver_path}")
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", required=True, choices=["orders", "customers", "products"])
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--bucket", default="datalake")
    args = parser.parse_args()

    spark = create_spark_session()

    if args.table == "orders":
        process_orders(spark, args.date, args.bucket)
    elif args.table == "customers":
        process_customers(spark, args.bucket)

    spark.stop()
