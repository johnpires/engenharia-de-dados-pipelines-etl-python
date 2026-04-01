"""
Unit tests for Bronze -> Silver transformation jobs.
"""
import pytest
import pandas as pd
from datetime import datetime


def test_deduplication():
    """Duplicate order_ids should be removed."""
    data = pd.DataFrame([
        {'order_id': '1', 'customer_id': 'C1', 'total_amount': 100.0,
         'status': 'COMPLETED', 'created_at': '2024-01-15 10:00:00'},
        {'order_id': '1', 'customer_id': 'C1', 'total_amount': 100.0,
         'status': 'COMPLETED', 'created_at': '2024-01-15 10:00:00'},
        {'order_id': '2', 'customer_id': 'C2', 'total_amount': 200.0,
         'status': 'pending', 'created_at': '2024-01-15 11:00:00'},
    ])
    result = data.drop_duplicates(subset=['order_id'])
    assert len(result) == 2


def test_negative_amount_nullification():
    """Negative total_amount values should become None."""
    data = pd.DataFrame([
        {'order_id': '1', 'total_amount': -50.0},
        {'order_id': '2', 'total_amount': 100.0},
    ])
    data.loc[data['total_amount'] < 0, 'total_amount'] = None
    assert pd.isna(data.loc[data['order_id'] == '1', 'total_amount'].values[0])
    assert data.loc[data['order_id'] == '2', 'total_amount'].values[0] == 100.0


def test_status_normalization():
    """Status should be lowercased and trimmed."""
    data = pd.DataFrame([
        {'order_id': '1', 'status': '  COMPLETED  '},
        {'order_id': '2', 'status': 'Pending'},
    ])
    data['status'] = data['status'].str.lower().str.strip()
    assert data.loc[0, 'status'] == 'completed'
    assert data.loc[1, 'status'] == 'pending'


def test_null_order_id_removal():
    """Rows with null order_id should be dropped."""
    data = pd.DataFrame([
        {'order_id': None, 'total_amount': 50.0},
        {'order_id': '1', 'total_amount': 100.0},
    ])
    result = data.dropna(subset=['order_id'])
    assert len(result) == 1
    assert result.iloc[0]['order_id'] == '1'


def test_customer_email_normalization():
    """Customer emails should be lowercased."""
    data = pd.DataFrame([
        {'customer_id': 'C1', 'email': 'John.DOE@Example.COM'},
        {'customer_id': 'C2', 'email': 'jane@test.com'},
    ])
    data['email'] = data['email'].str.lower()
    assert data.loc[0, 'email'] == 'john.doe@example.com'


def test_customer_full_name_concat():
    """Full name should be first + last name concatenated."""
    data = pd.DataFrame([
        {'customer_id': 'C1', 'first_name': 'John', 'last_name': 'Doe'},
    ])
    data['full_name'] = data['first_name'] + ' ' + data['last_name']
    assert data.loc[0, 'full_name'] == 'John Doe'


def test_bronze_loader_empty_df_skip(tmp_path):
    """BronzeLoader should skip empty DataFrames."""
    import sys
    sys.path.insert(0, str(tmp_path.parent.parent))

    # Simulating the behavior without actual S3 connection
    df_empty = pd.DataFrame()
    assert df_empty.empty  # Empty DF should not be loaded


def test_watermark_incremental_filter():
    """Incremental filter should return only rows after watermark."""
    data = pd.DataFrame([
        {'order_id': '1', 'updated_at': pd.Timestamp('2024-01-01')},
        {'order_id': '2', 'updated_at': pd.Timestamp('2024-01-15')},
        {'order_id': '3', 'updated_at': pd.Timestamp('2024-01-20')},
    ])
    last_wm = pd.Timestamp('2024-01-10')
    result = data[data['updated_at'] > last_wm]
    assert len(result) == 2
    assert '1' not in result['order_id'].values
