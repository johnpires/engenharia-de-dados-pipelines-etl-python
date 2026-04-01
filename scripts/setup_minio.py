"""
Setup MinIO buckets and folder structure for the Data Lake.
Run once after docker-compose up.
"""
import boto3
from botocore.exceptions import ClientError
import os

ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
BUCKET = os.getenv("MINIO_BUCKET", "datalake")

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=ACCESS_KEY,
    aws_secret_access_key=SECRET_KEY,
)


def create_bucket(bucket_name: str):
    try:
        s3.head_bucket(Bucket=bucket_name)
        print(f"✓ Bucket '{bucket_name}' already exists")
    except ClientError:
        s3.create_bucket(Bucket=bucket_name)
        print(f"✓ Created bucket: {bucket_name}")


def create_placeholder(bucket: str, prefix: str):
    """Create a .keep placeholder to establish a folder."""
    s3.put_object(Bucket=bucket, Key=f"{prefix}.keep", Body=b"")


if __name__ == "__main__":
    print("Setting up MinIO Data Lake structure...")

    create_bucket(BUCKET)

    folders = [
        "bronze/orders/",
        "bronze/customers/",
        "bronze/products/",
        "bronze/order_items/",
        "bronze/events/",
        "silver/orders_cleaned/",
        "silver/customers_enriched/",
        "silver/products_clean/",
        "silver/order_items_clean/",
        "gold/daily_revenue/",
        "gold/customer_ltv/",
        "gold/product_performance/",
        "dead_letter_queue/",
    ]

    for folder in folders:
        create_placeholder(BUCKET, folder)
        print(f"  ✓ {folder}")

    print(f"\nData Lake structure created in bucket '{BUCKET}'")
    print(f"Access MinIO Console at {ENDPOINT.replace(':9000', ':9001')}")
