# Quick Start Guide

Get started with the ETL Data Integration Layer in 5 minutes!

## Prerequisites

- Python 3.9+
- Docker & Docker Compose (optional)

## Installation

```bash
# Clone the repository
git clone <repository-url>
cd etl-integration-layer

# Create virtual environment
python -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Install package
pip install -e .
```

## Your First Pipeline

### Step 1: Create Sample Data

Create a sample JSON file `data/users.json`:

```json
[
  {"id": 1, "name": "  Alice  ", "email": "ALICE@EXAMPLE.COM", "age": 30},
  {"id": 2, "name": "  Bob  ", "email": "BOB@EXAMPLE.COM", "age": 25},
  {"id": 3, "name": "  Charlie  ", "email": "CHARLIE@EXAMPLE.COM", "age": 35}
]
```

### Step 2: Create Pipeline Configuration

Create `config/pipelines/my_first_pipeline.yaml`:

```yaml
name: my_first_pipeline
description: My first ETL pipeline

connector:
  type: json
  name: json_source
  extraction_mode: batch
  config:
    file_path: data/users.json

transformers:
  - type: schema_mapper
    name: map_fields
    config:
      mapping:
        id: user_id
        name: full_name
        email: email_address
        age: user_age

  - type: data_cleaner
    name: clean_data
    config:
      trim_strings: true
      lowercase_fields: [email_address]

loader:
  type: parquet
  name: parquet_output
  target: users_output
  config:
    base_path: output/
    compression: snappy
```

### Step 3: Run the Pipeline

```bash
# Validate configuration
python -m etl.cli validate --config config/pipelines/my_first_pipeline.yaml

# Run pipeline
python -m etl.cli run --config config/pipelines/my_first_pipeline.yaml
```

You should see:

```
Loading configuration: config/pipelines/my_first_pipeline.yaml
Pipeline: my_first_pipeline
Description: My first ETL pipeline
Starting pipeline execution...

✅ Pipeline completed successfully!
  Records extracted: 3
  Records transformed: 3
  Records loaded: 3
```

### Step 4: Verify Output

```bash
# Check output file
ls output/

# Read parquet file with pandas
python -c "import pandas as pd; print(pd.read_parquet('output/users_output.parquet'))"
```

## Next Steps

### Try Different Connectors

#### SQL Database

```yaml
connector:
  type: sql
  name: postgres_source
  extraction_mode: batch
  config:
    connection_string: postgresql://user:pass@localhost:5432/db

# Extract query
# python -m etl.cli run --config config.yaml --extract-query '{"table": "users"}'
```

#### REST API

```yaml
connector:
  type: rest
  name: api_source
  extraction_mode: batch
  config:
    base_url: https://jsonplaceholder.typicode.com
    auth_type: none

# Extract query
# {"endpoint": "/users", "method": "GET"}
```

### Add Validation

```yaml
transformers:
  - type: json_schema_validator
    name: validate
    config:
      schema:
        type: object
        required: [user_id, full_name, email_address]
        properties:
          user_id: {type: integer}
          full_name: {type: string}
          email_address: {type: string, format: email}
```

### Load to S3

```yaml
loader:
  type: s3
  name: s3_output
  target: my-bucket/users/
  config:
    bucket: my-data-lake
    aws_access_key_id: ${AWS_ACCESS_KEY_ID}
    aws_secret_access_key: ${AWS_SECRET_ACCESS_KEY}
    region_name: us-east-1
```

## Docker Quick Start

```bash
# Start all services
docker-compose up -d

# Check services
docker-compose ps

# View Airflow UI
open http://localhost:8080

# View Grafana
open http://localhost:3000

# Run pipeline in container
docker-compose exec etl-app python -m etl.cli run --config /app/config/pipelines/my_first_pipeline.yaml
```

## Common CLI Commands

```bash
# List available pipelines
python -m etl.cli list

# Create new pipeline configuration
python -m etl.cli init --output my_pipeline.yaml

# Validate configuration
python -m etl.cli validate --config my_pipeline.yaml

# Run pipeline
python -m etl.cli run --config my_pipeline.yaml

# Run with custom target
python -m etl.cli run --config my_pipeline.yaml --target custom_output

# Show version
python -m etl.cli version
```

## Programmatic Usage

```python
from etl.core.base import ETLPipeline, ExtractionMode
from etl.connectors.document.parsers import JSONParser, DocumentConnectorConfig
from etl.transform.transformers import SchemaMapper
from etl.load.loaders import ParquetLoader

# Configure components
extractor_config = DocumentConnectorConfig(
    name="json_source",
    file_path="data/users.json",
    file_type="json",
    extraction_mode=ExtractionMode.BATCH
)
extractor = JSONParser(extractor_config)

transformer = SchemaMapper(mapping={
    "id": "user_id",
    "name": "full_name"
})

loader = ParquetLoader(base_path="output/")

# Create and run pipeline
pipeline = ETLPipeline(
    extractor=extractor,
    transformer=transformer,
    loader=loader,
    pipeline_name="my_pipeline"
)

result = pipeline.run(target="users_output")
print(f"Loaded {result['records_loaded']} records")
```

## Troubleshooting

### Connection Issues

```bash
# Test database connection
python -c "from sqlalchemy import create_engine; engine = create_engine('your_connection_string'); engine.connect()"

# Test MongoDB connection
python -c "from pymongo import MongoClient; client = MongoClient('your_connection_string'); client.admin.command('ping')"
```

### Missing Dependencies

```bash
# Reinstall all dependencies
pip install -r requirements.txt --force-reinstall

# Install specific extras
pip install -e ".[all]"
```

### Configuration Errors

```bash
# Validate configuration syntax
python -m etl.cli validate --config your_config.yaml

# Check environment variables
python -c "import os; print(os.getenv('DB_CONNECTION_STRING'))"
```

## Learn More

- [API Reference](API_REFERENCE.md)
- [Configuration Guide](CONFIGURATION.md)
- [Examples](../config/connectors/)
- [Contributing](../CONTRIBUTING.md)

## Need Help?

- Open an issue on GitHub
- Check the documentation
- Review example configurations in `config/connectors/`
