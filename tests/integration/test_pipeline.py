"""Integration tests for complete ETL pipeline."""
import pytest
import tempfile
import json
from pathlib import Path
from etl.core.base import ETLPipeline, ExtractionMode
from etl.connectors.document.parsers import JSONParser, DocumentConnectorConfig
from etl.transform.transformers import SchemaMapper, DataCleaner, CompositeTransformer
from etl.load.loaders import ParquetLoader
import pandas as pd


class TestETLPipeline:
    """Test complete ETL pipeline."""

    @pytest.fixture
    def sample_json_file(self):
        """Create a temporary JSON file with sample data."""
        data = [
            {"id": 1, "name": "  Alice  ", "email": "ALICE@EXAMPLE.COM", "age": 30},
            {"id": 2, "name": "  Bob  ", "email": "BOB@EXAMPLE.COM", "age": 25},
            {"id": 1, "name": "  Alice  ", "email": "ALICE@EXAMPLE.COM", "age": 30},  # Duplicate
        ]

        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump(data, f)
            return f.name

    @pytest.fixture
    def output_dir(self):
        """Create a temporary output directory."""
        with tempfile.TemporaryDirectory() as tmpdir:
            yield tmpdir

    def test_complete_pipeline(self, sample_json_file, output_dir):
        """Test complete ETL pipeline execution."""
        # Configure extractor
        extractor_config = DocumentConnectorConfig(
            name="json_source",
            file_path=sample_json_file,
            file_type="json",
            extraction_mode=ExtractionMode.BATCH
        )
        extractor = JSONParser(extractor_config)

        # Configure transformers
        schema_mapper = SchemaMapper(mapping={
            "id": "user_id",
            "name": "full_name",
            "email": "email_address",
            "age": "user_age"
        })

        data_cleaner = DataCleaner(
            remove_duplicates=True,
            duplicate_keys=["user_id"],
            trim_strings=True,
            lowercase_fields=["email_address"]
        )

        transformer = CompositeTransformer([schema_mapper, data_cleaner])

        # Configure loader
        loader = ParquetLoader(base_path=output_dir)

        # Create and run pipeline
        pipeline = ETLPipeline(
            extractor=extractor,
            transformer=transformer,
            loader=loader,
            pipeline_name="test_pipeline"
        )

        # Execute pipeline
        metrics = pipeline.run(target="test_output")

        # Verify metrics
        assert metrics["status"] == "success"
        assert metrics["records_extracted"] == 3
        assert metrics["records_transformed"] == 2  # One duplicate removed
        assert metrics["records_loaded"] == 2

        # Verify output file
        output_file = Path(output_dir) / "test_output.parquet"
        assert output_file.exists()

        # Verify output data
        df = pd.read_parquet(output_file)
        assert len(df) == 2
        assert "user_id" in df.columns
        assert "full_name" in df.columns
        assert "email_address" in df.columns

        # Verify transformations
        assert df["full_name"].iloc[0] == "Alice"  # Trimmed
        assert df["email_address"].iloc[0] == "alice@example.com"  # Lowercase

        # Cleanup
        Path(sample_json_file).unlink()

    def test_pipeline_error_handling(self, sample_json_file, output_dir):
        """Test pipeline error handling."""
        # Configure with invalid transformer
        extractor_config = DocumentConnectorConfig(
            name="json_source",
            file_path=sample_json_file,
            file_type="json",
            extraction_mode=ExtractionMode.BATCH
        )
        extractor = JSONParser(extractor_config)

        # Transformer with strict validation that will fail
        from etl.transform.transformers import JSONSchemaValidator
        validator = JSONSchemaValidator(
            schema={
                "type": "object",
                "properties": {
                    "missing_field": {"type": "string"}
                },
                "required": ["missing_field"]
            },
            strict=True
        )

        loader = ParquetLoader(base_path=output_dir)

        pipeline = ETLPipeline(
            extractor=extractor,
            transformer=validator,
            loader=loader,
            pipeline_name="failing_pipeline"
        )

        # Pipeline should raise an error
        with pytest.raises(Exception):
            pipeline.run(target="test_output")

        # Cleanup
        Path(sample_json_file).unlink()


class TestConfigBasedPipeline:
    """Test configuration-based pipeline creation."""

    @pytest.fixture
    def sample_config(self, tmp_path):
        """Create a sample pipeline configuration."""
        config = {
            "name": "test_pipeline",
            "description": "Test ETL pipeline",
            "connector": {
                "type": "json",
                "name": "json_source",
                "extraction_mode": "batch",
                "config": {
                    "file_path": str(tmp_path / "test.json")
                }
            },
            "transformers": [
                {
                    "type": "schema_mapper",
                    "name": "map_fields",
                    "config": {
                        "mapping": {
                            "id": "user_id",
                            "name": "full_name"
                        }
                    }
                }
            ],
            "loader": {
                "type": "parquet",
                "name": "parquet_output",
                "target": "output",
                "config": {
                    "base_path": str(tmp_path / "output")
                }
            }
        }

        config_file = tmp_path / "pipeline_config.yaml"
        import yaml
        with open(config_file, 'w') as f:
            yaml.dump(config, f)

        # Create test data file
        test_data = [{"id": 1, "name": "Test"}]
        with open(tmp_path / "test.json", 'w') as f:
            json.dump(test_data, f)

        return str(config_file)

    def test_create_pipeline_from_config(self, sample_config):
        """Test creating pipeline from configuration file."""
        from etl.config.config_loader import ConfigLoader
        from etl.orchestration.pipeline_factory import PipelineFactory

        # Load configuration
        config_loader = ConfigLoader()
        pipeline_config = config_loader.load_pipeline_config(sample_config)

        # Create pipeline
        factory = PipelineFactory()
        pipeline = factory.create_from_config(pipeline_config)

        assert pipeline is not None
        assert pipeline.pipeline_name == "test_pipeline"
