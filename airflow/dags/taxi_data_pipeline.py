"""
End-to-end data pipeline DAG that orchestrates:
1. Data ingestion (triggers ingest_taxi_data DAG)
2. dbt transformations (runs dbt models)
3. Data quality tests (runs dbt tests)
"""

from datetime import datetime, timedelta
import os
from pathlib import Path
from airflow import DAG
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.operators.bash import BashOperator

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

# Configuration from .env
PROJECT_ROOT = os.environ.get('PROJECT_ROOT')
if not PROJECT_ROOT:
    raise ValueError(
        "PROJECT_ROOT not found in .env file. "
        "Please set PROJECT_ROOT in your .env file."
    )

CREDENTIALS_PATH = os.environ.get('GOOGLE_APPLICATION_CREDENTIALS')
if not CREDENTIALS_PATH:
    raise ValueError(
        "GOOGLE_APPLICATION_CREDENTIALS not found in .env file. "
        "Please set GOOGLE_APPLICATION_CREDENTIALS in your .env file."
    )

DBT_PROFILES_DIR = os.environ.get('DBT_PROFILES_DIR', os.path.expanduser('~/.dbt'))

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'taxi_data_pipeline',
    default_args=default_args,
    description='End-to-end taxi data pipeline: ingestion → transformation → testing',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['pipeline', 'taxi', 'dbt'],
)

# Task 1: Trigger ingestion DAG
ingest_data = TriggerDagRunOperator(
    task_id='ingest_data',
    trigger_dag_id='ingest_taxi_data',
    wait_for_completion=True,
    dag=dag,
)

# Task 2: Run dbt models
run_dbt_models = BashOperator(
    task_id='run_dbt_models',
    bash_command=f'''
export GOOGLE_APPLICATION_CREDENTIALS="{CREDENTIALS_PATH}"
export DBT_PROFILES_DIR="{DBT_PROFILES_DIR}"
cd {PROJECT_ROOT}/taxi_transformations && source ../venv/bin/activate && dbt run
''',
    dag=dag,
)

# Task 3: Run dbt tests
run_dbt_tests = BashOperator(
    task_id='run_dbt_tests',
    bash_command=f'''
export GOOGLE_APPLICATION_CREDENTIALS="{CREDENTIALS_PATH}"
export DBT_PROFILES_DIR="{DBT_PROFILES_DIR}"
cd {PROJECT_ROOT}/taxi_transformations && source ../venv/bin/activate && dbt test
''',
    dag=dag,
)

# Set task dependencies
ingest_data >> run_dbt_models >> run_dbt_tests

