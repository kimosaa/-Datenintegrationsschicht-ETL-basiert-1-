"""MongoDB connector implementation."""
from typing import Dict, Any, Iterable, Optional
from pymongo import MongoClient
from pymongo.errors import PyMongoError, ConnectionFailure
import structlog
from tenacity import retry, stop_after_attempt, wait_exponential

from etl.core.base import DataConnector, ConnectorConfig
from etl.core.exceptions import ConnectionError, ExtractionError

logger = structlog.get_logger()


class MongoDBConnectorConfig(ConnectorConfig):
    """Configuration for MongoDB connector."""

    def __init__(
        self,
        name: str,
        connection_string: str,
        database: str,
        extraction_mode,
        batch_size: int = 1000,
        **kwargs
    ):
        super().__init__(name=name, connector_type="database", extraction_mode=extraction_mode,
                         batch_size=batch_size, **kwargs)
        self.connection_string = connection_string
        self.database = database


class MongoDBConnector(DataConnector):
    """
    MongoDB NoSQL database connector.

    Supports document extraction with flexible querying.
    """

    def __init__(self, config: MongoDBConnectorConfig):
        """
        Initialize MongoDB connector.

        Args:
            config: MongoDB connector configuration
        """
        super().__init__(config)
        self.config: MongoDBConnectorConfig = config
        self.client: Optional[MongoClient] = None
        self.db = None
        self.logger = logger.bind(connector=config.name)

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    def connect(self) -> None:
        """
        Establish connection to MongoDB.

        Raises:
            ConnectionError: If connection fails
        """
        try:
            self.logger.info("Connecting to MongoDB")
            self.client = MongoClient(
                self.config.connection_string,
                serverSelectionTimeoutMS=self.config.timeout * 1000
            )
            # Test connection
            self.client.admin.command('ping')
            self.db = self.client[self.config.database]
            self._is_connected = True
            self.logger.info("Successfully connected to MongoDB")
        except (PyMongoError, ConnectionFailure) as e:
            self.logger.error("Failed to connect to MongoDB", error=str(e))
            raise ConnectionError(f"Failed to connect to MongoDB: {str(e)}")

    def disconnect(self) -> None:
        """Close MongoDB connection."""
        if self.client:
            self.client.close()
            self._is_connected = False
            self.logger.info("Disconnected from MongoDB")

    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from MongoDB collection.

        Args:
            query: Dictionary containing:
                - collection: Collection name (required)
                - filter: MongoDB filter query (optional)
                - projection: Fields to include/exclude (optional)
                - sort: Sort specification (optional)
                - limit: Maximum number of documents (optional)

        Returns:
            Iterator of documents

        Raises:
            ExtractionError: If extraction fails
        """
        if not self._is_connected or not self.db:
            raise ExtractionError("Not connected to MongoDB")

        if not query or "collection" not in query:
            raise ExtractionError("Collection name is required")

        try:
            collection_name = query["collection"]
            filter_query = query.get("filter", {})
            projection = query.get("projection")
            sort = query.get("sort")
            limit = query.get("limit")

            self.logger.info("Extracting data from MongoDB", collection=collection_name)

            collection = self.db[collection_name]
            cursor = collection.find(filter_query, projection)

            if sort:
                cursor = cursor.sort(sort)
            if limit:
                cursor = cursor.limit(limit)

            # Yield documents in batches
            batch = []
            for doc in cursor:
                # Convert ObjectId to string
                if "_id" in doc:
                    doc["_id"] = str(doc["_id"])

                batch.append(doc)
                if len(batch) >= self.config.batch_size:
                    yield from batch
                    batch = []

            # Yield remaining documents
            if batch:
                yield from batch

            self.logger.info("Extraction completed")

        except PyMongoError as e:
            self.logger.error("Extraction failed", error=str(e))
            raise ExtractionError(f"Failed to extract data: {str(e)}")

    def extract_incremental(
        self,
        collection: str,
        timestamp_field: str,
        last_extracted: Optional[Any] = None
    ) -> Iterable[Dict[str, Any]]:
        """
        Extract documents incrementally based on timestamp.

        Args:
            collection: Collection name
            timestamp_field: Field name for timestamp tracking
            last_extracted: Last extraction timestamp

        Returns:
            Iterator of new/updated documents
        """
        filter_query = {}
        if last_extracted:
            filter_query[timestamp_field] = {"$gt": last_extracted}

        query = {
            "collection": collection,
            "filter": filter_query,
            "sort": [(timestamp_field, 1)]
        }

        return self.extract(query)

    def validate_connection(self) -> bool:
        """
        Validate MongoDB connection.

        Returns:
            True if connection is valid
        """
        try:
            if not self.client:
                return False
            self.client.admin.command('ping')
            return True
        except PyMongoError:
            return False

    def get_collection_stats(self, collection_name: str) -> Dict[str, Any]:
        """
        Get statistics for a collection.

        Args:
            collection_name: Name of the collection

        Returns:
            Dictionary with collection statistics
        """
        if not self.db:
            raise ExtractionError("Not connected to MongoDB")

        stats = self.db.command("collStats", collection_name)
        return {
            "collection": collection_name,
            "count": stats.get("count", 0),
            "size": stats.get("size", 0),
            "avgObjSize": stats.get("avgObjSize", 0),
            "storageSize": stats.get("storageSize", 0),
            "indexes": stats.get("nindexes", 0)
        }
