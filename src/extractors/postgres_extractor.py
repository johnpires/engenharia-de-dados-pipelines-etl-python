"""
PostgreSQL extractor with incremental load support using watermarks.
"""
import psycopg2
import pandas as pd
from datetime import datetime
from typing import Optional
import logging

logger = logging.getLogger(__name__)


class PostgresExtractor:
    def __init__(self, conn_string: str):
        self.conn_string = conn_string
        self.conn = psycopg2.connect(conn_string)

    def extract_incremental(
        self,
        table: str,
        watermark_col: str,
        last_watermark: Optional[datetime] = None,
        batch_size: int = 10_000
    ) -> pd.DataFrame:
        """Extract records newer than last_watermark."""
        where_clause = ""
        params = []

        if last_watermark:
            where_clause = f"WHERE {watermark_col} > %s"
            params = [last_watermark]

        query = f"""
            SELECT *
            FROM {table}
            {where_clause}
            ORDER BY {watermark_col}
            LIMIT {batch_size}
        """

        df = pd.read_sql(query, self.conn, params=params)
        logger.info(f"Extracted {len(df)} rows from {table}")
        return df

    def extract_full(self, table: str) -> pd.DataFrame:
        """Full extract of a table."""
        df = pd.read_sql(f"SELECT * FROM {table}", self.conn)
        logger.info(f"Full extract: {len(df)} rows from {table}")
        return df

    def get_max_watermark(self, table: str, col: str) -> Optional[datetime]:
        """Get the maximum value of the watermark column."""
        cursor = self.conn.cursor()
        cursor.execute(f"SELECT MAX({col}) FROM {table}")
        result = cursor.fetchone()[0]
        cursor.close()
        return result

    def get_row_count(self, table: str) -> int:
        """Get approximate row count for a table."""
        cursor = self.conn.cursor()
        cursor.execute(
            "SELECT reltuples::bigint FROM pg_class WHERE relname = %s",
            (table,)
        )
        result = cursor.fetchone()[0]
        cursor.close()
        return result

    def close(self):
        if self.conn and not self.conn.closed:
            self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
