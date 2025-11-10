"""SQL Database connector implementation."""
from typing import Dict, Any, Iterable, Optional, List
from sqlalchemy import create_engine, text, MetaData, Table
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
import structlog
from tenacity import retry, stop_after_attempt, wait_exponential

from etl.core.base import DataConnector, ConnectorConfig
from etl.core.exceptions import ConnectionError, ExtractionError

logger = structlog.get_logger()


class SQLConnectorConfig(ConnectorConfig):
    """Configuration for SQL database connectors."""

    def __init__(
        self,
        name: str,
        connection_string: str,
        extraction_mode,
        batch_size: int = 1000,
        pool_size: int = 5,
        max_overflow: int = 10,
        **kwargs
    ):
        super().__init__(name=name, connector_type="database", extraction_mode=extraction_mode,
                         batch_size=batch_size, **kwargs)
        self.connection_string = connection_string
        self.pool_size = pool_size
        self.max_overflow = max_overflow


class SQLConnector(DataConnector):
    """
    Generic SQL database connector using SQLAlchemy.

    Supports MySQL, PostgreSQL, SQLite, and other SQL databases.
    Implements connection pooling and retry logic for resilience.
    """

    def __init__(self, config: SQLConnectorConfig):
        """
        Initialize SQL connector.

        Args:
            config: SQL connector configuration
        """
        super().__init__(config)
        self.config: SQLConnectorConfig = config
        self.engine: Optional[Engine] = None
        self.metadata = MetaData()
        self.logger = logger.bind(connector=config.name)

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    def connect(self) -> None:
        """
        Establish connection to SQL database.

        Raises:
            ConnectionError: If connection fails
        """
        try:
            self.logger.info("Connecting to SQL database")
            self.engine = create_engine(
                self.config.connection_string,
                pool_size=self.config.pool_size,
                max_overflow=self.config.max_overflow,
                pool_pre_ping=True  # Verify connections before using
            )
            # Test connection
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            self._is_connected = True
            self.logger.info("Successfully connected to SQL database")
        except SQLAlchemyError as e:
            self.logger.error("Failed to connect to SQL database", error=str(e))
            raise ConnectionError(f"Failed to connect to database: {str(e)}")

    def disconnect(self) -> None:
        """Close database connection."""
        if self.engine:
            self.engine.dispose()
            self._is_connected = False
            self.logger.info("Disconnected from SQL database")

    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from SQL database.

        Args:
            query: Dictionary containing:
                - sql: SQL query string
                - params: Query parameters (optional)
                - table: Table name (alternative to sql)
                - filters: WHERE clause filters (optional)

        Returns:
            Iterator of data records

        Raises:
            ExtractionError: If extraction fails
        """
        if not self._is_connected or not self.engine:
            raise ExtractionError("Not connected to database")

        try:
            sql_query = self._build_query(query)
            params = query.get("params", {}) if query else {}

            self.logger.info("Extracting data", query=sql_query)

            with self.engine.connect() as conn:
                result = conn.execute(text(sql_query), params)

                # Yield results in batches
                batch = []
                for row in result:
                    batch.append(dict(row._mapping))
                    if len(batch) >= self.config.batch_size:
                        yield from batch
                        batch = []

                # Yield remaining records
                if batch:
                    yield from batch

            self.logger.info("Extraction completed")

        except SQLAlchemyError as e:
            self.logger.error("Extraction failed", error=str(e))
            raise ExtractionError(f"Failed to extract data: {str(e)}")

    def extract_incremental(
        self,
        table: str,
        timestamp_column: str,
        last_extracted: Optional[str] = None
    ) -> Iterable[Dict[str, Any]]:
        """
        Extract data incrementally based on timestamp.

        Args:
            table: Table name
            timestamp_column: Column name for timestamp tracking
            last_extracted: Last extraction timestamp (ISO format)

        Returns:
            Iterator of new/updated records
        """
        query = {
            "table": table,
            "filters": {}
        }

        if last_extracted:
            query["filters"][timestamp_column] = {">": last_extracted}

        return self.extract(query)

    def validate_connection(self) -> bool:
        """
        Validate database connection.

        Returns:
            True if connection is valid
        """
        try:
            if not self.engine:
                return False
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except SQLAlchemyError:
            return False

    def get_table_schema(self, table_name: str) -> Dict[str, Any]:
        """
        Get schema information for a table.

        Args:
            table_name: Name of the table

        Returns:
            Dictionary with column information
        """
        if not self.engine:
            raise ExtractionError("Not connected to database")

        self.metadata.reflect(bind=self.engine, only=[table_name])
        table = Table(table_name, self.metadata, autoload_with=self.engine)

        schema = {
            "table": table_name,
            "columns": [
                {
                    "name": col.name,
                    "type": str(col.type),
                    "nullable": col.nullable,
                    "primary_key": col.primary_key
                }
                for col in table.columns
            ]
        }
        return schema

    def _build_query(self, query: Optional[Dict[str, Any]]) -> str:
        """
        Build SQL query from configuration.

        Args:
            query: Query configuration

        Returns:
            SQL query string
        """
        if not query:
            raise ExtractionError("No query provided")

        # If raw SQL is provided, use it
        if "sql" in query:
            return query["sql"]

        # Build query from table and filters
        if "table" not in query:
            raise ExtractionError("Either 'sql' or 'table' must be provided")

        table = query["table"]
        filters = query.get("filters", {})
        columns = query.get("columns", ["*"])

        sql = f"SELECT {', '.join(columns)} FROM {table}"

        if filters:
            where_clauses = []
            for col, condition in filters.items():
                if isinstance(condition, dict):
                    for op, val in condition.items():
                        where_clauses.append(f"{col} {op} '{val}'")
                else:
                    where_clauses.append(f"{col} = '{condition}'")

            if where_clauses:
                sql += " WHERE " + " AND ".join(where_clauses)

        return sql
