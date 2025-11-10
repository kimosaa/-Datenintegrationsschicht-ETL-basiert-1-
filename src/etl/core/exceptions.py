"""Custom exceptions for ETL framework."""


class ETLError(Exception):
    """Base exception for ETL operations."""
    pass


class ConnectionError(ETLError):
    """Raised when connection to data source fails."""
    pass


class ExtractionError(ETLError):
    """Raised when data extraction fails."""
    pass


class TransformationError(ETLError):
    """Raised when data transformation fails."""
    pass


class ValidationError(ETLError):
    """Raised when data validation fails."""
    pass


class LoadError(ETLError):
    """Raised when data loading fails."""
    pass


class ConfigurationError(ETLError):
    """Raised when configuration is invalid."""
    pass


class AuthenticationError(ETLError):
    """Raised when authentication fails."""
    pass
