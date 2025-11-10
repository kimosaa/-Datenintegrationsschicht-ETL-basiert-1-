"""Factory for creating ETL pipelines from configuration."""
from typing import Dict, Any
import structlog

from etl.config.config_loader import PipelineConfig
from etl.core.base import ETLPipeline, DataConnector, Transformer, DataLoader, ExtractionMode
from etl.connectors.database.sql_connector import SQLConnector, SQLConnectorConfig
from etl.connectors.database.mongodb_connector import MongoDBConnector, MongoDBConnectorConfig
from etl.connectors.api.rest_connector import RESTConnector, RESTConnectorConfig
from etl.connectors.document.parsers import JSONParser, XMLParser, CSVParser, PDFParser, DocumentConnectorConfig
from etl.transform.transformers import SchemaMapper, DataCleaner, JSONSchemaValidator, CompositeTransformer
from etl.load.loaders import SQLLoader, ParquetLoader, S3Loader, AzureBlobLoader
from etl.core.exceptions import ConfigurationError

logger = structlog.get_logger()


class PipelineFactory:
    """
    Factory for creating ETL pipeline components from configuration.

    Supports dynamic instantiation of connectors, transformers, and loaders.
    """

    def __init__(self):
        """Initialize pipeline factory."""
        self.logger = logger.bind(component="pipeline_factory")

    def create_from_config(self, config: PipelineConfig) -> ETLPipeline:
        """
        Create complete ETL pipeline from configuration.

        Args:
            config: Pipeline configuration

        Returns:
            Configured ETL pipeline

        Raises:
            ConfigurationError: If pipeline creation fails
        """
        try:
            self.logger.info("Creating pipeline from configuration", pipeline=config.name)

            # Create connector
            connector = self.create_connector(config.connector)

            # Create transformers
            transformer = self.create_transformer_chain(config.transformers)

            # Create loader
            loader = self.create_loader(config.loader)

            # Create pipeline
            pipeline = ETLPipeline(
                extractor=connector,
                transformer=transformer,
                loader=loader,
                pipeline_name=config.name
            )

            self.logger.info("Pipeline created successfully", pipeline=config.name)
            return pipeline

        except Exception as e:
            self.logger.error("Failed to create pipeline", error=str(e))
            raise ConfigurationError(f"Failed to create pipeline: {str(e)}")

    def create_connector(self, config: Dict[str, Any]) -> DataConnector:
        """
        Create data connector from configuration.

        Args:
            config: Connector configuration

        Returns:
            Configured data connector

        Raises:
            ConfigurationError: If connector type is not supported
        """
        connector_type = config.type.lower()
        extraction_mode = ExtractionMode(config.extraction_mode)

        if connector_type == "sql":
            connector_config = SQLConnectorConfig(
                name=config.name,
                connection_string=config.config.get("connection_string"),
                extraction_mode=extraction_mode,
                batch_size=config.batch_size,
                pool_size=config.config.get("pool_size", 5),
                max_overflow=config.config.get("max_overflow", 10)
            )
            return SQLConnector(connector_config)

        elif connector_type == "mongodb":
            connector_config = MongoDBConnectorConfig(
                name=config.name,
                connection_string=config.config.get("connection_string"),
                database=config.config.get("database"),
                extraction_mode=extraction_mode,
                batch_size=config.batch_size
            )
            return MongoDBConnector(connector_config)

        elif connector_type == "rest":
            connector_config = RESTConnectorConfig(
                name=config.name,
                base_url=config.config.get("base_url"),
                extraction_mode=extraction_mode,
                auth_type=config.config.get("auth_type", "none"),
                auth_credentials=config.config.get("auth_credentials", {}),
                headers=config.config.get("headers", {}),
                rate_limit=config.config.get("rate_limit")
            )
            return RESTConnector(connector_config)

        elif connector_type in ["json", "xml", "csv", "pdf"]:
            connector_config = DocumentConnectorConfig(
                name=config.name,
                file_path=config.config.get("file_path"),
                file_type=connector_type,
                extraction_mode=extraction_mode,
                encoding=config.config.get("encoding", "utf-8")
            )

            if connector_type == "json":
                return JSONParser(connector_config)
            elif connector_type == "xml":
                return XMLParser(connector_config)
            elif connector_type == "csv":
                return CSVParser(connector_config)
            elif connector_type == "pdf":
                return PDFParser(connector_config)

        else:
            raise ConfigurationError(f"Unsupported connector type: {connector_type}")

    def create_transformer_chain(self, configs: list) -> Transformer:
        """
        Create chain of transformers from configuration.

        Args:
            configs: List of transformer configurations

        Returns:
            Composite transformer or single transformer

        Raises:
            ConfigurationError: If transformer type is not supported
        """
        if not configs:
            # Return pass-through transformer if no transformations configured
            return PassThroughTransformer()

        transformers = []

        for config in configs:
            transformer = self.create_transformer(config)
            transformers.append(transformer)

        if len(transformers) == 1:
            return transformers[0]
        else:
            return CompositeTransformer(transformers)

    def create_transformer(self, config: Dict[str, Any]) -> Transformer:
        """
        Create single transformer from configuration.

        Args:
            config: Transformer configuration

        Returns:
            Configured transformer

        Raises:
            ConfigurationError: If transformer type is not supported
        """
        transformer_type = config.type.lower()
        transformer_config = config.config

        if transformer_type == "schema_mapper":
            return SchemaMapper(
                mapping=transformer_config.get("mapping", {}),
                name=config.name,
                strict=transformer_config.get("strict", False)
            )

        elif transformer_type == "data_cleaner":
            return DataCleaner(
                name=config.name,
                remove_duplicates=transformer_config.get("remove_duplicates", True),
                duplicate_keys=transformer_config.get("duplicate_keys"),
                fill_nulls=transformer_config.get("fill_nulls"),
                trim_strings=transformer_config.get("trim_strings", True),
                lowercase_fields=transformer_config.get("lowercase_fields"),
                uppercase_fields=transformer_config.get("uppercase_fields"),
                remove_fields=transformer_config.get("remove_fields")
            )

        elif transformer_type == "json_schema_validator":
            return JSONSchemaValidator(
                schema=transformer_config.get("schema", {}),
                name=config.name,
                strict=transformer_config.get("strict", True)
            )

        else:
            raise ConfigurationError(f"Unsupported transformer type: {transformer_type}")

    def create_loader(self, config: Dict[str, Any]) -> DataLoader:
        """
        Create data loader from configuration.

        Args:
            config: Loader configuration

        Returns:
            Configured data loader

        Raises:
            ConfigurationError: If loader type is not supported
        """
        loader_type = config.type.lower()
        loader_config = config.config

        if loader_type == "sql":
            return SQLLoader(
                connection_string=loader_config.get("connection_string"),
                name=config.name,
                batch_size=loader_config.get("batch_size", 1000)
            )

        elif loader_type == "parquet":
            return ParquetLoader(
                base_path=loader_config.get("base_path", "/data/output"),
                name=config.name,
                compression=loader_config.get("compression", "snappy")
            )

        elif loader_type == "s3":
            return S3Loader(
                bucket=loader_config.get("bucket"),
                aws_access_key_id=loader_config.get("aws_access_key_id"),
                aws_secret_access_key=loader_config.get("aws_secret_access_key"),
                region_name=loader_config.get("region_name", "us-east-1"),
                name=config.name
            )

        elif loader_type == "azure_blob":
            return AzureBlobLoader(
                connection_string=loader_config.get("connection_string"),
                container=loader_config.get("container"),
                name=config.name
            )

        else:
            raise ConfigurationError(f"Unsupported loader type: {loader_type}")


class PassThroughTransformer(Transformer):
    """Pass-through transformer that does no transformation."""

    def transform(self, data):
        """Pass through data unchanged."""
        yield from data

    def validate(self, data):
        """Always valid."""
        return True
