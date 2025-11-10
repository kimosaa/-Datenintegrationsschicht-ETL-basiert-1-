"""Unit tests for connectors."""
import pytest
from unittest.mock import Mock, patch, MagicMock
from etl.connectors.database.sql_connector import SQLConnector, SQLConnectorConfig
from etl.connectors.database.mongodb_connector import MongoDBConnector, MongoDBConnectorConfig
from etl.connectors.api.rest_connector import RESTConnector, RESTConnectorConfig
from etl.core.base import ExtractionMode


class TestSQLConnector:
    """Test SQLConnector functionality."""

    @pytest.fixture
    def mock_engine(self):
        """Mock SQLAlchemy engine."""
        with patch('etl.connectors.database.sql_connector.create_engine') as mock:
            engine = Mock()
            connection = Mock()
            engine.connect.return_value.__enter__.return_value = connection
            connection.execute.return_value = []
            mock.return_value = engine
            yield mock

    def test_connection(self, mock_engine):
        """Test database connection."""
        config = SQLConnectorConfig(
            name="test_db",
            connection_string="sqlite:///:memory:",
            extraction_mode=ExtractionMode.BATCH
        )

        connector = SQLConnector(config)
        connector.connect()

        assert connector._is_connected
        mock_engine.assert_called_once()

    def test_build_query_from_table(self):
        """Test SQL query building from table name."""
        config = SQLConnectorConfig(
            name="test_db",
            connection_string="sqlite:///:memory:",
            extraction_mode=ExtractionMode.BATCH
        )

        connector = SQLConnector(config)

        query = connector._build_query({
            "table": "users",
            "columns": ["id", "name"]
        })

        assert "SELECT id, name FROM users" in query

    def test_build_query_with_filters(self):
        """Test SQL query building with filters."""
        config = SQLConnectorConfig(
            name="test_db",
            connection_string="sqlite:///:memory:",
            extraction_mode=ExtractionMode.BATCH
        )

        connector = SQLConnector(config)

        query = connector._build_query({
            "table": "users",
            "filters": {"status": "active"}
        })

        assert "WHERE" in query
        assert "status = 'active'" in query


class TestMongoDBConnector:
    """Test MongoDBConnector functionality."""

    @pytest.fixture
    def mock_mongo_client(self):
        """Mock MongoDB client."""
        with patch('etl.connectors.database.mongodb_connector.MongoClient') as mock:
            client = Mock()
            db = Mock()
            collection = Mock()

            client.admin.command.return_value = {"ok": 1}
            client.__getitem__.return_value = db
            db.__getitem__.return_value = collection
            collection.find.return_value = []

            mock.return_value = client
            yield mock

    def test_connection(self, mock_mongo_client):
        """Test MongoDB connection."""
        config = MongoDBConnectorConfig(
            name="test_mongo",
            connection_string="mongodb://localhost:27017",
            database="test_db",
            extraction_mode=ExtractionMode.BATCH
        )

        connector = MongoDBConnector(config)
        connector.connect()

        assert connector._is_connected
        mock_mongo_client.assert_called_once()


class TestRESTConnector:
    """Test RESTConnector functionality."""

    @pytest.fixture
    def mock_requests(self):
        """Mock requests library."""
        with patch('etl.connectors.api.rest_connector.requests') as mock:
            session = Mock()
            response = Mock()
            response.json.return_value = [{"id": 1, "name": "test"}]
            response.status_code = 200
            session.request.return_value = response
            mock.Session.return_value = session
            yield mock

    def test_connection_setup(self, mock_requests):
        """Test REST API connection setup."""
        config = RESTConnectorConfig(
            name="test_api",
            base_url="https://api.example.com",
            extraction_mode=ExtractionMode.BATCH,
            auth_type="none"
        )

        connector = RESTConnector(config)
        connector.connect()

        assert connector._is_connected
        assert connector.session is not None

    def test_bearer_auth(self, mock_requests):
        """Test Bearer token authentication."""
        config = RESTConnectorConfig(
            name="test_api",
            base_url="https://api.example.com",
            extraction_mode=ExtractionMode.BATCH,
            auth_type="bearer",
            auth_credentials={"token": "test_token"}
        )

        connector = RESTConnector(config)
        connector.connect()

        assert "Authorization" in connector.session.headers
        assert connector.session.headers["Authorization"] == "Bearer test_token"

    def test_api_key_auth(self, mock_requests):
        """Test API key authentication."""
        config = RESTConnectorConfig(
            name="test_api",
            base_url="https://api.example.com",
            extraction_mode=ExtractionMode.BATCH,
            auth_type="api_key",
            auth_credentials={"key": "test_key", "header": "X-API-Key"}
        )

        connector = RESTConnector(config)
        connector.connect()

        assert "X-API-Key" in connector.session.headers
        assert connector.session.headers["X-API-Key"] == "test_key"
