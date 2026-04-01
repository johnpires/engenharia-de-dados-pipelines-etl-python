"""
DAG: ingestion_pipeline
Incrementally ingests data from PostgreSQL source into Bronze Data Lake layer.
Schedule: @daily
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'data-team',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
    'email': ['data-alerts@company.com'],
    'sla': timedelta(hours=1),
}

TABLES = [
    ('orders', 'updated_at'),
    ('order_items', 'created_at'),
    ('customers', 'updated_at'),
    ('products', 'updated_at'),
]


def ingest_table(table: str, watermark_col: str, **context):
    """Extract incremental data from source and load to Bronze."""
    import sys
    sys.path.insert(0, '/opt/airflow')

    from src.extractors.postgres_extractor import PostgresExtractor
    from src.loaders.bronze_loader import BronzeLoader

    var_key = f"watermark_{table}"
    last_wm_str = Variable.get(var_key, default_var=None)
    last_wm = datetime.fromisoformat(last_wm_str) if last_wm_str else None

    extractor = PostgresExtractor(Variable.get('POSTGRES_CONN_STRING'))
    loader = BronzeLoader(
        endpoint_url=Variable.get('MINIO_ENDPOINT'),
        access_key=Variable.get('MINIO_ACCESS_KEY'),
        secret_key=Variable.get('MINIO_SECRET_KEY'),
        bucket=Variable.get('MINIO_BUCKET', default_var='datalake')
    )

    try:
        df = extractor.extract_incremental(table, watermark_col, last_wm)

        if not df.empty:
            run_date = context['execution_date']
            path = loader.load_parquet(df, table, run_date)

            new_wm = extractor.get_max_watermark(table, watermark_col)
            if new_wm:
                Variable.set(var_key, new_wm.isoformat())

            logger.info(f"Ingested {len(df)} rows from {table} to {path}")
            return {'rows_ingested': len(df), 'path': path}
        else:
            logger.info(f"No new data for {table}")
            return {'rows_ingested': 0}
    finally:
        extractor.close()


with DAG(
    'ingestion_pipeline',
    default_args=default_args,
    description='Incremental ingestion from PostgreSQL to Bronze Data Lake',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ingestion', 'bronze', 'ecommerce'],
) as dag:

    tasks = [
        PythonOperator(
            task_id=f'ingest_{table}',
            python_callable=ingest_table,
            op_kwargs={'table': table, 'watermark_col': wm_col},
        )
        for table, wm_col in TABLES
    ]

    # All tasks run independently in parallel
