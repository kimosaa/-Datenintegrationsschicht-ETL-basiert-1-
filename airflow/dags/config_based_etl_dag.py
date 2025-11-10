"""Configuration-based Airflow DAG for flexible ETL pipelines."""
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

from etl.config.config_loader import ConfigLoader
from etl.orchestration.pipeline_factory import PipelineFactory
from etl.monitoring.metrics import MetricsCollector


# Initialize components
config_loader = ConfigLoader(config_dir="/config/pipelines")
metrics_collector = MetricsCollector(
    enable_prometheus=True,
    prometheus_gateway="http://prometheus-pushgateway:9091"
)


def run_etl_pipeline(config_file: str, **context):
    """
    Run ETL pipeline based on configuration file.

    Args:
        config_file: Path to pipeline configuration file
    """
    print(f"Loading pipeline configuration: {config_file}")

    # Load configuration
    pipeline_config = config_loader.load_pipeline_config(config_file)
    print(f"Pipeline: {pipeline_config.name}")

    # Start metrics collection
    execution_id = metrics_collector.start_pipeline(
        pipeline_config.name,
        metadata=pipeline_config.metadata
    )

    try:
        # Create pipeline from configuration
        factory = PipelineFactory()
        pipeline = factory.create_from_config(pipeline_config)

        # Run pipeline
        print("Executing ETL pipeline...")
        result = pipeline.run()

        # Update metrics
        metrics_collector.update_metrics(
            execution_id,
            extracted=result.get("records_extracted", 0),
            transformed=result.get("records_transformed", 0),
            loaded=result.get("records_loaded", 0)
        )

        # Complete successfully
        final_metrics = metrics_collector.complete_pipeline(execution_id, status="success")

        print(f"Pipeline completed successfully!")
        print(f"Metrics: {final_metrics.to_dict()}")

        # Push to XCom
        context['ti'].xcom_push(key='metrics', value=final_metrics.to_dict())

        return final_metrics.to_dict()

    except Exception as e:
        print(f"Pipeline failed: {str(e)}")
        metrics_collector.record_error(execution_id, e)
        metrics_collector.complete_pipeline(execution_id, status="failed")
        raise


def create_dag_from_config(config_file: str):
    """
    Factory function to create DAG from configuration.

    Args:
        config_file: Path to pipeline configuration file

    Returns:
        Configured Airflow DAG
    """
    # Load config to get pipeline metadata
    pipeline_config = config_loader.load_pipeline_config(config_file)

    dag_id = f"etl_{pipeline_config.name}"
    schedule = pipeline_config.schedule or '@daily'

    default_args = {
        'owner': pipeline_config.metadata.get('owner', 'data_team'),
        'depends_on_past': False,
        'start_date': days_ago(1),
        'email': pipeline_config.metadata.get('email', []),
        'email_on_failure': True,
        'email_on_retry': False,
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
    }

    dag = DAG(
        dag_id,
        default_args=default_args,
        description=pipeline_config.description or f"ETL Pipeline: {pipeline_config.name}",
        schedule_interval=schedule,
        catchup=False,
        tags=pipeline_config.metadata.get('tags', ['etl']),
    )

    with dag:
        run_task = PythonOperator(
            task_id='run_pipeline',
            python_callable=run_etl_pipeline,
            op_kwargs={'config_file': config_file},
            provide_context=True,
        )

    return dag


# Create multiple DAGs from configuration files
# This allows dynamic DAG generation based on config files in a directory

# Example: Create DAG for a specific configuration
# Uncomment and modify the path to your configuration file
# user_pipeline_dag = create_dag_from_config('/config/pipelines/user_pipeline.yaml')
