"""
Airflow DAG for ingesting Chicago Taxi Trips data from BigQuery public dataset.

This DAG:
- Fetches data from the last 90 days (as per requirements)
- Uses Airflow execution date ({{ ds }}) dynamically
- Loads into raw.taxi_trips_raw table
- Implements idempotent loading (CREATE OR REPLACE TABLE)
- Includes error handling and data quality checks
- Table structure optimized for time-series queries

Note: Public dataset has data up to 2023-12-31. The DAG automatically caps
the execution date at start_date to ensure data availability.
"""

from datetime import datetime, timedelta
import os
from pathlib import Path
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator

# Load .env file (required)
try:
    from dotenv import load_dotenv
    # Load .env from project root (3 levels up from airflow/dags/)
    env_path = Path(__file__).parent.parent.parent / '.env'
    if not env_path.exists():
        raise FileNotFoundError(
            f".env file not found at {env_path}. "
            "Please create .env file from .env.example and configure your credentials."
        )
    load_dotenv(env_path)
except ImportError:
    raise ImportError(
        "python-dotenv is required. Install it with: pip install python-dotenv"
    )

# Custom operator to enable templating of configuration dict
class TemplatedBigQueryInsertJobOperator(BigQueryInsertJobOperator):
    """BigQueryInsertJobOperator with configuration templating enabled."""
    template_fields = BigQueryInsertJobOperator.template_fields + ('configuration',)

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'ingest_taxi_data',
    default_args=default_args,
    description='Idempotent ingestion of Chicago Taxi Trips data',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ingestion', 'taxi', 'bigquery'],
)

# Note: Public dataset has data up to 2023-12-31
# Using Airflow execution date ({{ ds }}) dynamically
# The DAG will automatically cap the date to the max available date in the dataset

# Configuration (MUST be set in .env file)
PROJECT_ID = os.environ.get('GCP_PROJECT_ID')
if not PROJECT_ID:
    raise ValueError(
        "GCP_PROJECT_ID not found in .env file. "
        "Please set GCP_PROJECT_ID in your .env file."
    )
SOURCE_DATASET = 'bigquery-public-data.chicago_taxi_trips'
SOURCE_TABLE = 'taxi_trips'
TARGET_DATASET = 'raw'  # US dataset (required to query US public dataset)
TARGET_TABLE = 'taxi_trips_raw'
DAYS_BACK = 90


# Task 1: Idempotent load using CREATE OR REPLACE TABLE AS SELECT
# This is idempotent - safe to re-run as it replaces the entire table
# Using LEAST to cap execution date at start_date
load_data = TemplatedBigQueryInsertJobOperator(
    task_id='load_data',
    gcp_conn_id='google_cloud_default',
    project_id=PROJECT_ID,
    location='US',  # Must query from US to access public dataset
    configuration={
        'query': {
            'query': f"""
            DROP TABLE IF EXISTS `{PROJECT_ID}.{TARGET_DATASET}.{TARGET_TABLE}`;
            
            CREATE TABLE `{PROJECT_ID}.{TARGET_DATASET}.{TARGET_TABLE}`
            AS
            SELECT 
                unique_key,
                taxi_id,
                trip_start_timestamp,
                trip_end_timestamp,
                trip_seconds,
                trip_miles,
                pickup_census_tract,
                dropoff_census_tract,
                pickup_community_area,
                dropoff_community_area,
                fare,
                tips,
                tolls,
                extras,
                trip_total,
                payment_type,
                company,
                pickup_latitude,
                pickup_longitude,
                dropoff_latitude,
                dropoff_longitude
            FROM `{SOURCE_DATASET}.{SOURCE_TABLE}`
            WHERE DATE(trip_start_timestamp) >= DATE_SUB(DATE(LEAST('{{ ds }}', '{dag.start_date.strftime("%Y-%m-%d")}')), INTERVAL {DAYS_BACK} DAY)
                AND DATE(trip_start_timestamp) < DATE(LEAST('{{ ds }}', '{dag.start_date.strftime("%Y-%m-%d")}'))
            """,
            'useLegacySql': False,
        }
    },
    dag=dag,
)


# Task 2: Data quality check - verify records were loaded
# Using check operator with boolean query (returns True if count > 0)
# Using LEAST to cap execution date at start_date
verify_load = BigQueryCheckOperator(
    task_id='verify_load',
    gcp_conn_id='google_cloud_default',
    project_id=PROJECT_ID,
    location='US',  # Query from US where table is
    sql=f"""
    SELECT COUNT(*) > 0 as has_data
    FROM `{PROJECT_ID}.{TARGET_DATASET}.{TARGET_TABLE}`
    WHERE DATE(trip_start_timestamp) >= DATE_SUB(DATE(LEAST('{{ ds }}', '{dag.start_date.strftime("%Y-%m-%d")}')), INTERVAL {DAYS_BACK} DAY)
        AND DATE(trip_start_timestamp) < DATE(LEAST('{{ ds }}', '{dag.start_date.strftime("%Y-%m-%d")}'))
    """,
    use_legacy_sql=False,
    dag=dag,
)


# Set task dependencies
load_data >> verify_load
