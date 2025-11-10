"""Sample Airflow DAG for ETL pipeline orchestration."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import sys
from pathlib import Path

# Add src to Python path
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

from etl.config.config_loader import ConfigLoader
from etl.connectors.database.sql_connector import SQLConnector, SQLConnectorConfig
from etl.transform.transformers import SchemaMapper, DataCleaner, CompositeTransformer
from etl.load.loaders import ParquetLoader
from etl.core.base import ETLPipeline, ExtractionMode
from etl.monitoring.metrics import MetricsCollector

# Default DAG arguments
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email': ['data-team@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}


def extract_data(**context):
    """Extract data from source."""
    print("Starting data extraction...")

    # Initialize connector
    config = SQLConnectorConfig(
        name="postgres_source",
        connection_string="postgresql://user:pass@localhost:5432/db",
        extraction_mode=ExtractionMode.BATCH,
        batch_size=1000
    )

    connector = SQLConnector(config)

    with connector:
        query = {
            "table": "users",
            "columns": ["id", "name", "email", "created_at"]
        }
        data = list(connector.extract(query))

    # Push data to XCom
    context['ti'].xcom_push(key='extracted_data', value=data)
    print(f"Extracted {len(data)} records")

    return len(data)


def transform_data(**context):
    """Transform extracted data."""
    print("Starting data transformation...")

    # Pull data from XCom
    ti = context['ti']
    data = ti.xcom_pull(key='extracted_data', task_ids='extract')

    if not data:
        raise ValueError("No data to transform")

    # Define transformations
    schema_mapper = SchemaMapper(
        mapping={
            "id": "user_id",
            "name": {"field": "full_name", "type": "string"},
            "email": {"field": "email_address", "type": "string"},
            "created_at": {"field": "registration_date", "type": "datetime"}
        }
    )

    data_cleaner = DataCleaner(
        remove_duplicates=True,
        duplicate_keys=["user_id"],
        trim_strings=True,
        lowercase_fields=["email_address"]
    )

    # Composite transformer
    transformer = CompositeTransformer([schema_mapper, data_cleaner])

    # Transform data
    transformed = list(transformer.transform(data))

    # Push to XCom
    ti.xcom_push(key='transformed_data', value=transformed)
    print(f"Transformed {len(transformed)} records")

    return len(transformed)


def load_data(**context):
    """Load data to target."""
    print("Starting data loading...")

    # Pull data from XCom
    ti = context['ti']
    data = ti.xcom_pull(key='transformed_data', task_ids='transform')

    if not data:
        raise ValueError("No data to load")

    # Initialize loader
    loader = ParquetLoader(
        base_path="/data/output",
        compression="snappy"
    )

    # Load data
    count = loader.load(data, target="users_" + datetime.now().strftime("%Y%m%d"))
    print(f"Loaded {count} records")

    return count


def validate_pipeline(**context):
    """Validate pipeline execution."""
    ti = context['ti']

    extracted_count = ti.xcom_pull(task_ids='extract')
    transformed_count = ti.xcom_pull(task_ids='transform')
    loaded_count = ti.xcom_pull(task_ids='load')

    print(f"Pipeline validation:")
    print(f"  Extracted: {extracted_count}")
    print(f"  Transformed: {transformed_count}")
    print(f"  Loaded: {loaded_count}")

    # Check for data loss
    if loaded_count < extracted_count * 0.95:
        raise ValueError(f"Data loss detected: {extracted_count - loaded_count} records")

    print("Pipeline validation successful!")


# Define DAG
with DAG(
    'sample_etl_pipeline',
    default_args=default_args,
    description='Sample ETL pipeline with extraction, transformation, and loading',
    schedule_interval='@daily',
    catchup=False,
    tags=['etl', 'sample'],
) as dag:

    # Task 1: Extract data
    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract_data,
        provide_context=True,
    )

    # Task 2: Transform data
    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform_data,
        provide_context=True,
    )

    # Task 3: Load data
    load_task = PythonOperator(
        task_id='load',
        python_callable=load_data,
        provide_context=True,
    )

    # Task 4: Validate pipeline
    validate_task = PythonOperator(
        task_id='validate',
        python_callable=validate_pipeline,
        provide_context=True,
    )

    # Task 5: Send success notification
    notify_task = BashOperator(
        task_id='notify',
        bash_command='echo "ETL pipeline completed successfully"',
    )

    # Define task dependencies
    extract_task >> transform_task >> load_task >> validate_task >> notify_task
