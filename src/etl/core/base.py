"""Base classes and interfaces for ETL connectors."""
from abc import ABC, abstractmethod
from typing import Dict, Iterable, Any, Optional, List
from enum import Enum
from dataclasses import dataclass
from datetime import datetime


class ExtractionMode(Enum):
    """Extraction mode for data sources."""
    BATCH = "batch"
    STREAM = "stream"
    INCREMENTAL = "incremental"


class ConnectorType(Enum):
    """Type of data connector."""
    DATABASE = "database"
    API = "api"
    DOCUMENT = "document"
    STREAM = "stream"


@dataclass
class ConnectorConfig:
    """Base configuration for connectors."""
    name: str
    connector_type: ConnectorType
    extraction_mode: ExtractionMode
    batch_size: int = 1000
    retry_attempts: int = 3
    timeout: int = 30
    metadata: Optional[Dict[str, Any]] = None


@dataclass
class DataBatch:
    """Container for a batch of extracted data."""
    data: List[Dict[str, Any]]
    source: str
    extracted_at: datetime
    batch_id: str
    record_count: int
    metadata: Optional[Dict[str, Any]] = None


class DataConnector(ABC):
    """
    Abstract base class for all data connectors.

    This defines the interface that all data source adapters must implement.
    Supports Extract, Transform, and Load operations.
    """

    def __init__(self, config: ConnectorConfig):
        """Initialize connector with configuration.

        Args:
            config: Connector configuration
        """
        self.config = config
        self._connection = None
        self._is_connected = False

    @abstractmethod
    def connect(self) -> None:
        """Establish connection to data source.

        Raises:
            ConnectionError: If connection fails
        """
        pass

    @abstractmethod
    def disconnect(self) -> None:
        """Close connection to data source."""
        pass

    @abstractmethod
    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from source.

        Args:
            query: Query parameters or filters for extraction

        Returns:
            Iterable of data records as dictionaries

        Raises:
            ExtractionError: If extraction fails
        """
        pass

    @abstractmethod
    def validate_connection(self) -> bool:
        """
        Validate that connection to data source is working.

        Returns:
            True if connection is valid, False otherwise
        """
        pass

    def __enter__(self):
        """Context manager entry."""
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.disconnect()


class Transformer(ABC):
    """
    Abstract base class for data transformers.

    Handles schema mapping, data cleaning, and validation.
    """

    @abstractmethod
    def transform(self, data: Iterable[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        """
        Transform data according to defined rules.

        Args:
            data: Input data to transform

        Returns:
            Transformed data

        Raises:
            TransformationError: If transformation fails
        """
        pass

    @abstractmethod
    def validate(self, data: Dict[str, Any]) -> bool:
        """
        Validate data against schema or rules.

        Args:
            data: Data record to validate

        Returns:
            True if valid, False otherwise
        """
        pass


class DataLoader(ABC):
    """
    Abstract base class for data loaders.

    Handles loading data to target systems (Data Warehouse, Data Lake, etc.).
    """

    @abstractmethod
    def load(self, data: Iterable[Dict[str, Any]], target: str) -> int:
        """
        Load data to target system.

        Args:
            data: Data to load
            target: Target location (table, bucket, etc.)

        Returns:
            Number of records loaded

        Raises:
            LoadError: If loading fails
        """
        pass

    @abstractmethod
    def upsert(self, data: Iterable[Dict[str, Any]], target: str, key_fields: List[str]) -> int:
        """
        Upsert (insert or update) data to target system.

        Args:
            data: Data to upsert
            target: Target location
            key_fields: Fields to use as unique keys

        Returns:
            Number of records upserted

        Raises:
            LoadError: If upsert fails
        """
        pass


class ETLPipeline:
    """
    Orchestrates Extract, Transform, Load operations.

    Manages the complete ETL workflow with error handling and monitoring.
    """

    def __init__(
        self,
        extractor: DataConnector,
        transformer: Transformer,
        loader: DataLoader,
        pipeline_name: str = "default_pipeline"
    ):
        """
        Initialize ETL pipeline.

        Args:
            extractor: Data connector for extraction
            transformer: Data transformer
            loader: Data loader
            pipeline_name: Name of the pipeline for logging
        """
        self.extractor = extractor
        self.transformer = transformer
        self.loader = loader
        self.pipeline_name = pipeline_name

    def run(
        self,
        extract_query: Optional[Dict[str, Any]] = None,
        target: str = "default",
        validate: bool = True
    ) -> Dict[str, Any]:
        """
        Execute the complete ETL pipeline.

        Args:
            extract_query: Query for extraction
            target: Target location for loading
            validate: Whether to validate data during transformation

        Returns:
            Pipeline execution metrics

        Raises:
            ETLError: If pipeline execution fails
        """
        metrics = {
            "pipeline": self.pipeline_name,
            "started_at": datetime.now(),
            "records_extracted": 0,
            "records_transformed": 0,
            "records_loaded": 0,
            "errors": []
        }

        try:
            # Extract
            raw_data = list(self.extractor.extract(extract_query))
            metrics["records_extracted"] = len(raw_data)

            # Transform
            transformed_data = list(self.transformer.transform(raw_data))
            metrics["records_transformed"] = len(transformed_data)

            # Load
            loaded_count = self.loader.load(transformed_data, target)
            metrics["records_loaded"] = loaded_count

            metrics["completed_at"] = datetime.now()
            metrics["status"] = "success"

        except Exception as e:
            metrics["status"] = "failed"
            metrics["errors"].append(str(e))
            metrics["completed_at"] = datetime.now()
            raise

        return metrics
