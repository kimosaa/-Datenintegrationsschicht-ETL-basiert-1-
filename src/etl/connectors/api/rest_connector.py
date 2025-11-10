"""REST API connector implementation."""
from typing import Dict, Any, Iterable, Optional, List
import requests
from requests.adapters import HTTPAdapter
from requests.packages.urllib3.util.retry import Retry
from requests_oauthlib import OAuth2Session
import structlog
from tenacity import retry, stop_after_attempt, wait_exponential

from etl.core.base import DataConnector, ConnectorConfig
from etl.core.exceptions import ConnectionError, ExtractionError, AuthenticationError

logger = structlog.get_logger()


class RESTConnectorConfig(ConnectorConfig):
    """Configuration for REST API connector."""

    def __init__(
        self,
        name: str,
        base_url: str,
        extraction_mode,
        auth_type: str = "none",  # none, basic, bearer, oauth2, api_key
        auth_credentials: Optional[Dict[str, str]] = None,
        headers: Optional[Dict[str, str]] = None,
        rate_limit: Optional[int] = None,
        **kwargs
    ):
        super().__init__(name=name, connector_type="api", extraction_mode=extraction_mode, **kwargs)
        self.base_url = base_url.rstrip('/')
        self.auth_type = auth_type
        self.auth_credentials = auth_credentials or {}
        self.headers = headers or {}
        self.rate_limit = rate_limit


class RESTConnector(DataConnector):
    """
    REST API connector with OAuth2 support.

    Supports multiple authentication methods and automatic retries.
    """

    def __init__(self, config: RESTConnectorConfig):
        """
        Initialize REST API connector.

        Args:
            config: REST connector configuration
        """
        super().__init__(config)
        self.config: RESTConnectorConfig = config
        self.session: Optional[requests.Session] = None
        self.logger = logger.bind(connector=config.name)

    def connect(self) -> None:
        """
        Setup HTTP session with authentication.

        Raises:
            ConnectionError: If connection setup fails
        """
        try:
            self.logger.info("Setting up REST API session")

            # Create session based on auth type
            if self.config.auth_type == "oauth2":
                self.session = self._create_oauth2_session()
            else:
                self.session = requests.Session()

            # Configure retries
            retry_strategy = Retry(
                total=self.config.retry_attempts,
                backoff_factor=1,
                status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=["HEAD", "GET", "OPTIONS", "POST"]
            )
            adapter = HTTPAdapter(max_retries=retry_strategy)
            self.session.mount("http://", adapter)
            self.session.mount("https://", adapter)

            # Set default headers
            self.session.headers.update(self.config.headers)

            # Configure authentication
            self._setup_authentication()

            self._is_connected = True
            self.logger.info("REST API session setup complete")

        except Exception as e:
            self.logger.error("Failed to setup REST API session", error=str(e))
            raise ConnectionError(f"Failed to setup REST API connection: {str(e)}")

    def disconnect(self) -> None:
        """Close HTTP session."""
        if self.session:
            self.session.close()
            self._is_connected = False
            self.logger.info("REST API session closed")

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from REST API endpoint.

        Args:
            query: Dictionary containing:
                - endpoint: API endpoint path (required)
                - method: HTTP method (default: GET)
                - params: Query parameters (optional)
                - body: Request body for POST/PUT (optional)
                - pagination: Pagination configuration (optional)

        Returns:
            Iterator of API response data

        Raises:
            ExtractionError: If extraction fails
        """
        if not self._is_connected or not self.session:
            raise ExtractionError("REST API session not initialized")

        if not query or "endpoint" not in query:
            raise ExtractionError("API endpoint is required")

        try:
            endpoint = query["endpoint"]
            method = query.get("method", "GET").upper()
            params = query.get("params", {})
            body = query.get("body")
            pagination = query.get("pagination")

            url = f"{self.config.base_url}/{endpoint.lstrip('/')}"

            self.logger.info("Extracting data from REST API", endpoint=endpoint, method=method)

            if pagination:
                yield from self._extract_paginated(url, method, params, body, pagination)
            else:
                response = self._make_request(url, method, params, body)
                yield from self._parse_response(response)

            self.logger.info("Extraction completed")

        except requests.RequestException as e:
            self.logger.error("Extraction failed", error=str(e))
            raise ExtractionError(f"Failed to extract data from API: {str(e)}")

    def _make_request(
        self,
        url: str,
        method: str,
        params: Optional[Dict] = None,
        body: Optional[Dict] = None
    ) -> requests.Response:
        """Make HTTP request."""
        if not self.session:
            raise ExtractionError("Session not initialized")

        response = self.session.request(
            method=method,
            url=url,
            params=params,
            json=body,
            timeout=self.config.timeout
        )
        response.raise_for_status()
        return response

    def _extract_paginated(
        self,
        url: str,
        method: str,
        params: Dict,
        body: Optional[Dict],
        pagination: Dict[str, Any]
    ) -> Iterable[Dict[str, Any]]:
        """
        Extract data with pagination support.

        Args:
            url: API endpoint URL
            method: HTTP method
            params: Query parameters
            body: Request body
            pagination: Pagination configuration
                - type: offset, page, cursor
                - limit_param: Parameter name for page size
                - page_param: Parameter name for page/offset
                - data_path: JSON path to data array
        """
        page = 1
        offset = 0
        has_more = True

        pagination_type = pagination.get("type", "page")
        limit_param = pagination.get("limit_param", "limit")
        page_param = pagination.get("page_param", "page")
        data_path = pagination.get("data_path", "data")

        while has_more:
            page_params = params.copy()

            if pagination_type == "offset":
                page_params[page_param] = offset
                page_params[limit_param] = self.config.batch_size
                offset += self.config.batch_size
            elif pagination_type == "page":
                page_params[page_param] = page
                page_params[limit_param] = self.config.batch_size
                page += 1
            else:  # cursor-based
                # Cursor-based pagination would be handled differently
                # based on API-specific implementation
                pass

            response = self._make_request(url, method, page_params, body)
            data = response.json()

            # Extract data array from response
            if data_path:
                for key in data_path.split('.'):
                    data = data.get(key, [])

            if not data or (isinstance(data, list) and len(data) == 0):
                has_more = False
            else:
                if isinstance(data, list):
                    yield from data
                else:
                    yield data

                if isinstance(data, list) and len(data) < self.config.batch_size:
                    has_more = False

    def _parse_response(self, response: requests.Response) -> Iterable[Dict[str, Any]]:
        """Parse API response and yield data."""
        data = response.json()

        if isinstance(data, list):
            yield from data
        elif isinstance(data, dict):
            yield data
        else:
            raise ExtractionError(f"Unexpected response type: {type(data)}")

    def validate_connection(self) -> bool:
        """
        Validate API connection.

        Returns:
            True if connection is valid
        """
        try:
            if not self.session:
                return False
            # Try to access base URL or health endpoint
            response = self.session.get(self.config.base_url, timeout=10)
            return response.status_code < 500
        except requests.RequestException:
            return False

    def _setup_authentication(self) -> None:
        """Setup authentication based on configuration."""
        if not self.session:
            return

        auth_type = self.config.auth_type

        if auth_type == "basic":
            username = self.config.auth_credentials.get("username")
            password = self.config.auth_credentials.get("password")
            if username and password:
                self.session.auth = (username, password)

        elif auth_type == "bearer":
            token = self.config.auth_credentials.get("token")
            if token:
                self.session.headers["Authorization"] = f"Bearer {token}"

        elif auth_type == "api_key":
            key = self.config.auth_credentials.get("key")
            header_name = self.config.auth_credentials.get("header", "X-API-Key")
            if key:
                self.session.headers[header_name] = key

    def _create_oauth2_session(self) -> OAuth2Session:
        """Create OAuth2 session."""
        client_id = self.config.auth_credentials.get("client_id")
        token = self.config.auth_credentials.get("token")

        if not client_id:
            raise AuthenticationError("OAuth2 client_id is required")

        return OAuth2Session(client_id=client_id, token=token)
