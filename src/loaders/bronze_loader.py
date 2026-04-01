"""
Bronze layer loader: writes raw data as Parquet to MinIO/S3.
"""
import boto3
import pandas as pd
from io import BytesIO
from datetime import datetime
from typing import Optional
import logging

logger = logging.getLogger(__name__)


class BronzeLoader:
    def __init__(
        self,
        endpoint_url: str,
        access_key: str,
        secret_key: str,
        bucket: str
    ):
        self.s3 = boto3.client(
            's3',
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key
        )
        self.bucket = bucket
        self._ensure_bucket()

    def _ensure_bucket(self):
        """Create bucket if it doesn't exist."""
        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except Exception:
            self.s3.create_bucket(Bucket=self.bucket)
            logger.info(f"Created bucket: {self.bucket}")

    def load_parquet(
        self,
        df: pd.DataFrame,
        table: str,
        partition_date: datetime,
        suffix: Optional[str] = None
    ) -> Optional[str]:
        """Write DataFrame as Parquet to Bronze layer with date partitioning."""
        if df.empty:
            logger.warning(f"Empty DataFrame for {table}, skipping")
            return None

        ts = suffix or partition_date.strftime('%Y%m%d_%H%M%S')
        key = (
            f"bronze/{table}/"
            f"year={partition_date.year}/"
            f"month={partition_date.month:02d}/"
            f"day={partition_date.day:02d}/"
            f"{table}_{ts}.parquet"
        )

        buffer = BytesIO()
        df.to_parquet(buffer, index=False, compression='snappy')
        buffer.seek(0)

        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buffer.getvalue(),
            Metadata={
                'table': table,
                'row_count': str(len(df)),
                'loaded_at': datetime.utcnow().isoformat()
            }
        )

        path = f"s3://{self.bucket}/{key}"
        logger.info(f"Loaded {len(df)} rows to {path}")
        return path

    def list_partitions(self, table: str, year: int, month: int) -> list:
        """List all files for a given table/year/month partition."""
        prefix = f"bronze/{table}/year={year}/month={month:02d}/"
        response = self.s3.list_objects_v2(Bucket=self.bucket, Prefix=prefix)
        return [obj['Key'] for obj in response.get('Contents', [])]
