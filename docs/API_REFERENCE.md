# API Reference

## Core Components

### DataConnector

Base class for all data source connectors.

```python
from etl.core.base import DataConnector, ConnectorConfig

class DataConnector(ABC):
    def __init__(self, config: ConnectorConfig): ...

    @abstractmethod
    def connect(self) -> None:
        """Establish connection to data source."""

    @abstractmethod
    def disconnect(self) -> None:
        """Close connection to data source."""

    @abstractmethod
    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """Extract data from source."""

    @abstractmethod
    def validate_connection(self) -> bool:
        """Validate connection to data source."""
```

### Transformer

Base class for data transformers.

```python
from etl.core.base import Transformer

class Transformer(ABC):
    @abstractmethod
    def transform(self, data: Iterable[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        """Transform data according to defined rules."""

    @abstractmethod
    def validate(self, data: Dict[str, Any]) -> bool:
        """Validate data against schema or rules."""
```

### DataLoader

Base class for data loaders.

```python
from etl.core.base import DataLoader

class DataLoader(ABC):
    @abstractmethod
    def load(self, data: Iterable[Dict[str, Any]], target: str) -> int:
        """Load data to target system."""

    @abstractmethod
    def upsert(self, data: Iterable[Dict[str, Any]], target: str, key_fields: List[str]) -> int:
        """Upsert data to target system."""
```

## Connectors

### SQL Connector

Connect to SQL databases (PostgreSQL, MySQL, SQLite, etc.).

```python
from etl.connectors.database.sql_connector import SQLConnector, SQLConnectorConfig
from etl.core.base import ExtractionMode

config = SQLConnectorConfig(
    name="my_postgres",
    connection_string="postgresql://user:password@localhost:5432/mydb",
    extraction_mode=ExtractionMode.BATCH,
    batch_size=1000,
    pool_size=5,
    max_overflow=10
)

connector = SQLConnector(config)

with connector:
    # Extract all records from table
    query = {
        "table": "users",
        "columns": ["id", "name", "email"]
    }
    data = connector.extract(query)

    # Extract with filters
    query = {
        "table": "users",
        "filters": {"status": "active"}
    }
    data = connector.extract(query)

    # Raw SQL query
    query = {
        "sql": "SELECT * FROM users WHERE created_at > :date",
        "params": {"date": "2023-01-01"}
    }
    data = connector.extract(query)
```

### MongoDB Connector

Connect to MongoDB databases.

```python
from etl.connectors.database.mongodb_connector import MongoDBConnector, MongoDBConnectorConfig

config = MongoDBConnectorConfig(
    name="my_mongodb",
    connection_string="mongodb://user:password@localhost:27017",
    database="mydb",
    extraction_mode=ExtractionMode.BATCH,
    batch_size=1000
)

connector = MongoDBConnector(config)

with connector:
    query = {
        "collection": "users",
        "filter": {"status": "active"},
        "projection": {"_id": 1, "name": 1, "email": 1}
    }
    data = connector.extract(query)
```

### REST API Connector

Connect to REST APIs with multiple authentication methods.

```python
from etl.connectors.api.rest_connector import RESTConnector, RESTConnectorConfig

# Bearer Token Authentication
config = RESTConnectorConfig(
    name="my_api",
    base_url="https://api.example.com",
    extraction_mode=ExtractionMode.BATCH,
    auth_type="bearer",
    auth_credentials={"token": "your_token_here"}
)

connector = RESTConnector(config)

with connector:
    # Simple GET request
    query = {
        "endpoint": "/users",
        "method": "GET"
    }
    data = connector.extract(query)

    # Paginated request
    query = {
        "endpoint": "/users",
        "method": "GET",
        "pagination": {
            "type": "offset",
            "limit_param": "limit",
            "page_param": "offset",
            "data_path": "results"
        }
    }
    data = connector.extract(query)
```

### Document Parsers

Parse various document formats.

```python
from etl.connectors.document.parsers import JSONParser, CSVParser, DocumentConnectorConfig

# JSON Parser
json_config = DocumentConnectorConfig(
    name="json_source",
    file_path="/path/to/data.json",
    file_type="json",
    extraction_mode=ExtractionMode.BATCH
)

json_parser = JSONParser(json_config)
data = json_parser.extract()

# CSV Parser
csv_config = DocumentConnectorConfig(
    name="csv_source",
    file_path="/path/to/data.csv",
    file_type="csv",
    extraction_mode=ExtractionMode.BATCH
)

csv_parser = CSVParser(csv_config)
query = {
    "delimiter": ",",
    "has_header": True
}
data = csv_parser.extract(query)
```

## Transformers

### Schema Mapper

Map fields between different schemas.

```python
from etl.transform.transformers import SchemaMapper

mapper = SchemaMapper(
    mapping={
        "old_field": "new_field",
        "nested.field": "flat_field",
        "user_id": {"field": "id", "type": "integer"},
        "created_at": {"field": "registration_date", "type": "datetime"}
    },
    strict=False
)

transformed_data = mapper.transform(raw_data)
```

### Data Cleaner

Clean and normalize data.

```python
from etl.transform.transformers import DataCleaner

cleaner = DataCleaner(
    remove_duplicates=True,
    duplicate_keys=["id"],
    fill_nulls={"status": "active", "role": "user"},
    trim_strings=True,
    lowercase_fields=["email"],
    uppercase_fields=["country_code"],
    remove_fields=["password", "secret_key"]
)

cleaned_data = cleaner.transform(raw_data)
```

### JSON Schema Validator

Validate data against JSON Schema.

```python
from etl.transform.transformers import JSONSchemaValidator

schema = {
    "type": "object",
    "required": ["id", "name", "email"],
    "properties": {
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "email": {"type": "string", "format": "email"}
    }
}

validator = JSONSchemaValidator(schema=schema, strict=True)
validated_data = validator.transform(data)
```

## Loaders

### SQL Loader

Load data to SQL databases.

```python
from etl.load.loaders import SQLLoader

loader = SQLLoader(
    connection_string="postgresql://user:password@localhost:5432/mydb",
    batch_size=1000
)

# Simple load
count = loader.load(data, target="users")

# Upsert
count = loader.upsert(data, target="users", key_fields=["id"])
```

### S3 Loader

Load data to AWS S3.

```python
from etl.load.loaders import S3Loader

loader = S3Loader(
    bucket="my-data-lake",
    aws_access_key_id="your_key",
    aws_secret_access_key="your_secret",
    region_name="us-east-1"
)

count = loader.load(data, target="users/2024/01/data")
```

### Parquet Loader

Load data to Parquet files.

```python
from etl.load.loaders import ParquetLoader

loader = ParquetLoader(
    base_path="/data/output",
    compression="snappy"
)

count = loader.load(data, target="users_20240101")
```

## Configuration

### Pipeline Configuration

```python
from etl.config.config_loader import ConfigLoader

loader = ConfigLoader(config_dir="config/pipelines")
pipeline_config = loader.load_pipeline_config("user_pipeline.yaml")

# Load multiple configs
configs = loader.load_multiple_configs("*.yaml")
```

### Pipeline Factory

```python
from etl.orchestration.pipeline_factory import PipelineFactory

factory = PipelineFactory()
pipeline = factory.create_from_config(pipeline_config)
result = pipeline.run()
```

## Monitoring

### Metrics Collector

```python
from etl.monitoring.metrics import MetricsCollector

metrics = MetricsCollector(
    enable_prometheus=True,
    prometheus_gateway="http://localhost:9091"
)

# Start pipeline tracking
execution_id = metrics.start_pipeline("my_pipeline")

# Update metrics
metrics.update_metrics(execution_id, extracted=100, transformed=95, loaded=95)

# Record error
try:
    # pipeline execution
    pass
except Exception as e:
    metrics.record_error(execution_id, e)

# Complete pipeline
final_metrics = metrics.complete_pipeline(execution_id, status="success")
```

## ETL Pipeline

### Complete Pipeline Example

```python
from etl.core.base import ETLPipeline
from etl.connectors.database.sql_connector import SQLConnector, SQLConnectorConfig
from etl.transform.transformers import SchemaMapper, DataCleaner, CompositeTransformer
from etl.load.loaders import ParquetLoader

# Configure components
extractor_config = SQLConnectorConfig(
    name="source_db",
    connection_string="postgresql://...",
    extraction_mode=ExtractionMode.BATCH
)
extractor = SQLConnector(extractor_config)

transformer = CompositeTransformer([
    SchemaMapper(mapping={"old": "new"}),
    DataCleaner(trim_strings=True)
])

loader = ParquetLoader(base_path="/data/output")

# Create and run pipeline
pipeline = ETLPipeline(
    extractor=extractor,
    transformer=transformer,
    loader=loader,
    pipeline_name="my_etl_pipeline"
)

metrics = pipeline.run(
    extract_query={"table": "users"},
    target="users_output"
)
```

## Error Handling

All components raise specific exceptions:

```python
from etl.core.exceptions import (
    ETLError,
    ConnectionError,
    ExtractionError,
    TransformationError,
    ValidationError,
    LoadError,
    ConfigurationError,
    AuthenticationError
)

try:
    pipeline.run()
except ConnectionError as e:
    # Handle connection issues
    pass
except ExtractionError as e:
    # Handle extraction failures
    pass
except TransformationError as e:
    # Handle transformation failures
    pass
except LoadError as e:
    # Handle loading failures
    pass
```
