"""Data transformation implementations."""
from typing import Dict, Any, Iterable, List, Optional, Callable
from datetime import datetime
import re
import structlog
from jsonschema import validate as json_validate, ValidationError as JsonValidationError

from etl.core.base import Transformer
from etl.core.exceptions import TransformationError, ValidationError

logger = structlog.get_logger()


class SchemaMapper(Transformer):
    """
    Schema mapper for transforming data between different schemas.

    Supports field renaming, type conversion, nested field extraction,
    and computed fields.
    """

    def __init__(
        self,
        mapping: Dict[str, Any],
        name: str = "schema_mapper",
        strict: bool = False
    ):
        """
        Initialize schema mapper.

        Args:
            mapping: Schema mapping configuration
                {
                    "source_field": "target_field",
                    "nested.field": "flat_field",
                    "computed_field": {"expr": "field1 + field2"},
                    ...
                }
            name: Name of the transformer
            strict: If True, raise error on missing fields
        """
        self.mapping = mapping
        self.name = name
        self.strict = strict
        self.logger = logger.bind(transformer=name)

    def transform(self, data: Iterable[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        """
        Transform data according to schema mapping.

        Args:
            data: Input data records

        Returns:
            Transformed data records

        Raises:
            TransformationError: If transformation fails
        """
        for record in data:
            try:
                transformed = self._transform_record(record)
                yield transformed
            except Exception as e:
                self.logger.error("Transformation failed", record=record, error=str(e))
                if self.strict:
                    raise TransformationError(f"Failed to transform record: {str(e)}")

    def _transform_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Transform a single record."""
        result = {}

        for source_key, target_config in self.mapping.items():
            if isinstance(target_config, str):
                # Simple field mapping
                value = self._get_nested_value(record, source_key)
                if value is not None:
                    result[target_config] = value
                elif self.strict:
                    raise TransformationError(f"Missing field: {source_key}")

            elif isinstance(target_config, dict):
                # Complex mapping with transformations
                target_field = target_config.get("field")
                transform_type = target_config.get("type")
                default = target_config.get("default")

                value = self._get_nested_value(record, source_key)

                if value is None:
                    value = default

                if value is not None and transform_type:
                    value = self._convert_type(value, transform_type)

                if target_field:
                    result[target_field] = value

        return result

    def _get_nested_value(self, data: Dict[str, Any], path: str) -> Any:
        """Get value from nested dictionary using dot notation."""
        keys = path.split('.')
        value = data

        for key in keys:
            if isinstance(value, dict):
                value = value.get(key)
                if value is None:
                    return None
            else:
                return None

        return value

    def _convert_type(self, value: Any, target_type: str) -> Any:
        """Convert value to target type."""
        try:
            if target_type == "string":
                return str(value)
            elif target_type == "integer":
                return int(value)
            elif target_type == "float":
                return float(value)
            elif target_type == "boolean":
                if isinstance(value, str):
                    return value.lower() in ('true', '1', 'yes')
                return bool(value)
            elif target_type == "date":
                if isinstance(value, str):
                    return datetime.fromisoformat(value).date()
                return value
            elif target_type == "datetime":
                if isinstance(value, str):
                    return datetime.fromisoformat(value)
                return value
            else:
                return value
        except Exception as e:
            raise TransformationError(f"Type conversion failed: {str(e)}")

    def validate(self, data: Dict[str, Any]) -> bool:
        """Validate that data can be transformed."""
        try:
            self._transform_record(data)
            return True
        except Exception:
            return False


class DataCleaner(Transformer):
    """
    Data cleaner for handling duplicates, nulls, and formatting.

    Provides various data quality improvements.
    """

    def __init__(
        self,
        name: str = "data_cleaner",
        remove_duplicates: bool = True,
        duplicate_keys: Optional[List[str]] = None,
        fill_nulls: Optional[Dict[str, Any]] = None,
        trim_strings: bool = True,
        lowercase_fields: Optional[List[str]] = None,
        uppercase_fields: Optional[List[str]] = None,
        remove_fields: Optional[List[str]] = None
    ):
        """
        Initialize data cleaner.

        Args:
            name: Name of the transformer
            remove_duplicates: Remove duplicate records
            duplicate_keys: Keys to identify duplicates
            fill_nulls: Dictionary mapping fields to default values
            trim_strings: Trim whitespace from string fields
            lowercase_fields: Fields to convert to lowercase
            uppercase_fields: Fields to convert to uppercase
            remove_fields: Fields to remove from records
        """
        self.name = name
        self.remove_duplicates = remove_duplicates
        self.duplicate_keys = duplicate_keys or []
        self.fill_nulls = fill_nulls or {}
        self.trim_strings = trim_strings
        self.lowercase_fields = lowercase_fields or []
        self.uppercase_fields = uppercase_fields or []
        self.remove_fields = remove_fields or []
        self.logger = logger.bind(transformer=name)
        self._seen_keys = set()

    def transform(self, data: Iterable[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        """
        Clean data according to configured rules.

        Args:
            data: Input data records

        Returns:
            Cleaned data records
        """
        for record in data:
            # Check for duplicates
            if self.remove_duplicates and self.duplicate_keys:
                key = tuple(record.get(k) for k in self.duplicate_keys)
                if key in self._seen_keys:
                    continue
                self._seen_keys.add(key)

            cleaned = self._clean_record(record)
            yield cleaned

    def _clean_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """Clean a single record."""
        result = record.copy()

        # Fill null values
        for field, default_value in self.fill_nulls.items():
            if field in result and result[field] is None:
                result[field] = default_value

        # Trim strings
        if self.trim_strings:
            for key, value in result.items():
                if isinstance(value, str):
                    result[key] = value.strip()

        # Convert to lowercase
        for field in self.lowercase_fields:
            if field in result and isinstance(result[field], str):
                result[field] = result[field].lower()

        # Convert to uppercase
        for field in self.uppercase_fields:
            if field in result and isinstance(result[field], str):
                result[field] = result[field].upper()

        # Remove fields
        for field in self.remove_fields:
            result.pop(field, None)

        return result

    def validate(self, data: Dict[str, Any]) -> bool:
        """Validate data."""
        return True  # Cleaning always succeeds


class JSONSchemaValidator(Transformer):
    """
    Validates data against JSON Schema.

    Ensures data quality and conformance to expected schema.
    """

    def __init__(
        self,
        schema: Dict[str, Any],
        name: str = "json_schema_validator",
        strict: bool = True
    ):
        """
        Initialize JSON schema validator.

        Args:
            schema: JSON Schema specification
            name: Name of the transformer
            strict: If True, raise error on validation failure
        """
        self.schema = schema
        self.name = name
        self.strict = strict
        self.logger = logger.bind(transformer=name)

    def transform(self, data: Iterable[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        """
        Validate and pass through data.

        Args:
            data: Input data records

        Returns:
            Validated data records

        Raises:
            ValidationError: If validation fails and strict mode is enabled
        """
        for record in data:
            if self.validate(record):
                yield record
            elif self.strict:
                raise ValidationError(f"Record does not match schema: {record}")
            else:
                self.logger.warning("Record failed validation", record=record)

    def validate(self, data: Dict[str, Any]) -> bool:
        """
        Validate data against JSON schema.

        Args:
            data: Data record to validate

        Returns:
            True if valid, False otherwise
        """
        try:
            json_validate(instance=data, schema=self.schema)
            return True
        except JsonValidationError as e:
            self.logger.debug("Validation failed", error=str(e))
            return False


class CompositeTransformer(Transformer):
    """
    Composite transformer that applies multiple transformers in sequence.

    Enables building complex transformation pipelines.
    """

    def __init__(self, transformers: List[Transformer], name: str = "composite"):
        """
        Initialize composite transformer.

        Args:
            transformers: List of transformers to apply in order
            name: Name of the composite transformer
        """
        self.transformers = transformers
        self.name = name
        self.logger = logger.bind(transformer=name)

    def transform(self, data: Iterable[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        """
        Apply all transformers in sequence.

        Args:
            data: Input data records

        Returns:
            Transformed data records
        """
        result = data

        for transformer in self.transformers:
            self.logger.debug(f"Applying transformer: {transformer.name}")
            result = transformer.transform(result)

        yield from result

    def validate(self, data: Dict[str, Any]) -> bool:
        """
        Validate data through all transformers.

        Args:
            data: Data record to validate

        Returns:
            True if all validations pass
        """
        for transformer in self.transformers:
            if not transformer.validate(data):
                return False
        return True


class CustomTransformer(Transformer):
    """
    Custom transformer using user-defined function.

    Allows for flexible, custom transformation logic.
    """

    def __init__(
        self,
        transform_func: Callable[[Dict[str, Any]], Dict[str, Any]],
        name: str = "custom_transformer",
        validate_func: Optional[Callable[[Dict[str, Any]], bool]] = None
    ):
        """
        Initialize custom transformer.

        Args:
            transform_func: Function to transform each record
            name: Name of the transformer
            validate_func: Optional validation function
        """
        self.transform_func = transform_func
        self.name = name
        self.validate_func = validate_func
        self.logger = logger.bind(transformer=name)

    def transform(self, data: Iterable[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        """Apply custom transformation function."""
        for record in data:
            try:
                transformed = self.transform_func(record)
                yield transformed
            except Exception as e:
                self.logger.error("Custom transformation failed", error=str(e))
                raise TransformationError(f"Custom transformation failed: {str(e)}")

    def validate(self, data: Dict[str, Any]) -> bool:
        """Validate using custom function if provided."""
        if self.validate_func:
            return self.validate_func(data)
        return True
