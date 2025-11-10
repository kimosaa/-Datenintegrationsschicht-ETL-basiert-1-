# ETL Data Integration Layer

A scalable, production-ready ETL (Extract, Transform, Load) data integration layer for connecting heterogeneous data sources (databases, APIs, documents) through adapters, harmonizing and transforming data into target formats.

## 🚀 Features

### Data Source Connectors
- **SQL/NoSQL Databases**: MySQL, PostgreSQL, MongoDB with JDBC/ODBC drivers
- **REST/GraphQL APIs**: OAuth2, API-Key authentication
- **Document Parsers**: JSON, XML, CSV, PDF with structured/unstructured data support
- **Batch & Stream Extraction**: Support for incremental data extraction and Change Data Capture (CDC)

### ETL Pipeline
- **Extract**: Configurable queries/filters for incremental data extraction with connection retry logic
- **Transform**:
  - Schema mapping with JSONSchema/XSLT for XML
  - Data cleaning (duplicates, null values, format standardization)
  - Validation rules with Great Expectations integration
- **Load**:
  - Target systems: Data Warehouse (BigQuery, Redshift), Data Lake (S3, Azure Data Lake)
  - Idempotent write operations with upsert functionality

### Orchestration & Monitoring
- **Workflow Control**: Apache Airflow DAGs
- **Metrics Export**: Prometheus/Grafana integration
- **Alerting**: Pipeline failure notifications (Slack/Email ready)

## 📦 Installation

### Prerequisites
- Python 3.9+
- Docker & Docker Compose (for containerized deployment)
- Kubernetes (optional, for production deployment)

### Local Development

```bash
# Clone repository
git clone <repository-url>
cd etl-integration-layer

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Install package in development mode
pip install -e .
```

### Docker Deployment

```bash
# Build and start all services
docker-compose up -d

# View logs
docker-compose logs -f etl-app

# Stop services
docker-compose down
```

### Kubernetes Deployment

```bash
# Apply Kubernetes manifests
kubectl apply -f k8s/deployment.yaml

# Check deployment status
kubectl get pods -n etl-system

# View logs
kubectl logs -f deployment/etl-app -n etl-system
```

## 🔧 Configuration

### Pipeline Configuration (YAML)

Create a pipeline configuration file in `config/pipelines/`:

```yaml
name: user_data_pipeline
description: Extract user data from PostgreSQL, transform, and load to S3

connector:
  type: sql
  name: postgres_source
  extraction_mode: batch
  batch_size: 1000
  config:
    connection_string: ${DB_CONNECTION_STRING}

transformers:
  - type: schema_mapper
    name: map_user_schema
    config:
      mapping:
        user_id: id
        user_name: full_name
        user_email: email
        created_at: registration_date

  - type: data_cleaner
    name: clean_user_data
    config:
      remove_duplicates: true
      duplicate_keys: [id]
      trim_strings: true
      lowercase_fields: [email]

  - type: json_schema_validator
    name: validate_users
    config:
      schema:
        type: object
        required: [id, full_name, email]
        properties:
          id: {type: integer}
          full_name: {type: string}
          email: {type: string, format: email}

loader:
  type: s3
  name: s3_output
  target: users/daily
  config:
    bucket: my-data-lake
    aws_access_key_id: ${AWS_ACCESS_KEY_ID}
    aws_secret_access_key: ${AWS_SECRET_ACCESS_KEY}
    region_name: us-east-1

schedule: "0 2 * * *"  # Daily at 2 AM

metadata:
  owner: data_team
  tags: [users, daily, production]
```

### Environment Variables

Create a `.env` file:

```bash
# Database Connections
DB_CONNECTION_STRING=postgresql://user:password@localhost:5432/mydb
MONGODB_CONNECTION_STRING=mongodb://user:password@localhost:27017

# AWS Credentials
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key

# Azure Credentials
AZURE_STORAGE_CONNECTION_STRING=your_connection_string

# Monitoring
PROMETHEUS_GATEWAY=http://localhost:9091
LOG_LEVEL=INFO
```

## 📖 Usage

### Running a Pipeline

#### Command Line

```bash
# Run a specific pipeline
python -m etl.cli run --config config/pipelines/user_pipeline.yaml

# Run with custom parameters
python -m etl.cli run --config config/pipelines/user_pipeline.yaml --target custom_output
```

#### Programmatic Usage

```python
from etl.config.config_loader import ConfigLoader
from etl.orchestration.pipeline_factory import PipelineFactory
from etl.monitoring.metrics import MetricsCollector

# Load configuration
config_loader = ConfigLoader()
pipeline_config = config_loader.load_pipeline_config("config/pipelines/user_pipeline.yaml")

# Create pipeline
factory = PipelineFactory()
pipeline = factory.create_from_config(pipeline_config)

# Setup monitoring
metrics = MetricsCollector(enable_prometheus=True)
execution_id = metrics.start_pipeline(pipeline_config.name)

try:
    # Run pipeline
    result = pipeline.run()

    # Update metrics
    metrics.update_metrics(
        execution_id,
        extracted=result["records_extracted"],
        transformed=result["records_transformed"],
        loaded=result["records_loaded"]
    )

    metrics.complete_pipeline(execution_id, status="success")
    print(f"Pipeline completed: {result}")

except Exception as e:
    metrics.record_error(execution_id, e)
    metrics.complete_pipeline(execution_id, status="failed")
    raise
```

### Custom Connector Example

```python
from etl.core.base import DataConnector, ConnectorConfig
from typing import Dict, Any, Iterable, Optional

class CustomConnector(DataConnector):
    def __init__(self, config: ConnectorConfig):
        super().__init__(config)
        # Initialize your connector

    def connect(self) -> None:
        # Establish connection
        self._is_connected = True

    def disconnect(self) -> None:
        # Close connection
        self._is_connected = False

    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        # Extract data
        yield {"key": "value"}

    def validate_connection(self) -> bool:
        # Validate connection
        return self._is_connected
```

### Custom Transformer Example

```python
from etl.transform.transformers import CustomTransformer

def my_transform_function(record: Dict[str, Any]) -> Dict[str, Any]:
    # Custom transformation logic
    record["processed"] = True
    record["timestamp"] = datetime.now().isoformat()
    return record

transformer = CustomTransformer(
    transform_func=my_transform_function,
    name="custom_transformer"
)
```

## 🧪 Testing

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=src/etl --cov-report=html

# Run specific test file
pytest tests/unit/test_transformers.py

# Run integration tests only
pytest tests/integration/
```

## 📊 Monitoring

### Prometheus Metrics

The framework exposes the following metrics:

- `etl_pipeline_runs_total`: Total number of pipeline runs
- `etl_pipeline_duration_seconds`: Pipeline execution duration
- `etl_records_extracted_total`: Total records extracted
- `etl_records_transformed_total`: Total records transformed
- `etl_records_loaded_total`: Total records loaded
- `etl_errors_total`: Total errors by type
- `etl_active_pipelines`: Currently running pipelines

### Grafana Dashboards

Access Grafana at `http://localhost:3000` (default credentials: admin/admin)

Pre-configured dashboards available in `docker/grafana/dashboards/`

### Airflow UI

Access Airflow at `http://localhost:8080`

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        ETL Pipeline                              │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐             │
│  │ Extract  │ ───▶ │Transform │ ───▶ │  Load    │             │
│  └──────────┘      └──────────┘      └──────────┘             │
│       │                  │                  │                    │
│       ▼                  ▼                  ▼                    │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐             │
│  │Connectors│      │Transformers│     │ Loaders  │             │
│  ├──────────┤      ├──────────┤      ├──────────┤             │
│  │- SQL/NoSQL│     │- Schema   │     │- SQL     │             │
│  │- REST API│      │  Mapping  │     │- Parquet │             │
│  │- Documents│     │- Cleaning │     │- S3      │             │
│  └──────────┘      │- Validation│    │- Azure   │             │
│                    └──────────┘      └──────────┘             │
│                                                                  │
├─────────────────────────────────────────────────────────────────┤
│                     Orchestration Layer                          │
│              (Apache Airflow / Dagster)                          │
├─────────────────────────────────────────────────────────────────┤
│                   Monitoring & Logging                           │
│            (Prometheus / Grafana / ELK Stack)                    │
└─────────────────────────────────────────────────────────────────┘
```

## 📁 Project Structure

```
etl-integration-layer/
├── src/etl/
│   ├── core/               # Base classes and interfaces
│   ├── connectors/         # Data source adapters
│   │   ├── database/       # SQL/NoSQL connectors
│   │   ├── api/            # REST/GraphQL connectors
│   │   └── document/       # Document parsers
│   ├── transform/          # Transformation logic
│   ├── load/               # Data loaders
│   ├── orchestration/      # Pipeline orchestration
│   ├── monitoring/         # Metrics and logging
│   └── config/             # Configuration management
├── tests/
│   ├── unit/               # Unit tests
│   └── integration/        # Integration tests
├── airflow/
│   └── dags/               # Airflow DAG definitions
├── config/
│   └── pipelines/          # Pipeline configurations
├── k8s/                    # Kubernetes manifests
├── docker/                 # Docker configurations
├── docs/                   # Documentation
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── setup.py
```

## 🛠️ Development

### Code Quality

```bash
# Format code
black src/ tests/

# Lint code
flake8 src/ tests/

# Type checking
mypy src/
```

### Pre-commit Hooks

```bash
# Install pre-commit hooks
pre-commit install

# Run manually
pre-commit run --all-files
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- Apache Airflow for workflow orchestration
- SQLAlchemy for database abstraction
- Pandas & PyArrow for efficient data processing
- Prometheus & Grafana for monitoring

## 📧 Support

For issues, questions, or contributions, please open an issue on GitHub.

## ✅ Success Criteria

- ✅ Support for 3+ data source types (SQL, NoSQL, REST API, Documents)
- ✅ End-to-end integration tests with 95%+ success rate
- ✅ Complete documentation of all connector APIs and configuration options
- ✅ Containerized deployment with Docker & Kubernetes
- ✅ Monitoring with Prometheus/Grafana
- ✅ Unit test coverage ≥80%
- ✅ Production-ready error handling and retry logic
