"""Unit tests for transformers."""
import pytest
from etl.transform.transformers import SchemaMapper, DataCleaner, JSONSchemaValidator


class TestSchemaMapper:
    """Test SchemaMapper functionality."""

    def test_simple_field_mapping(self):
        """Test simple field name mapping."""
        mapper = SchemaMapper(mapping={"old_field": "new_field"})

        data = [{"old_field": "value"}]
        result = list(mapper.transform(data))

        assert len(result) == 1
        assert result[0]["new_field"] == "value"
        assert "old_field" not in result[0]

    def test_nested_field_extraction(self):
        """Test extraction of nested fields."""
        mapper = SchemaMapper(mapping={"nested.field": "flat_field"})

        data = [{"nested": {"field": "value"}}]
        result = list(mapper.transform(data))

        assert result[0]["flat_field"] == "value"

    def test_type_conversion(self):
        """Test type conversion."""
        mapper = SchemaMapper(mapping={
            "number": {"field": "converted", "type": "string"}
        })

        data = [{"number": 123}]
        result = list(mapper.transform(data))

        assert result[0]["converted"] == "123"
        assert isinstance(result[0]["converted"], str)

    def test_default_values(self):
        """Test default values for missing fields."""
        mapper = SchemaMapper(mapping={
            "missing": {"field": "with_default", "default": "default_value"}
        })

        data = [{"other": "value"}]
        result = list(mapper.transform(data))

        assert result[0]["with_default"] == "default_value"


class TestDataCleaner:
    """Test DataCleaner functionality."""

    def test_remove_duplicates(self):
        """Test duplicate removal."""
        cleaner = DataCleaner(
            remove_duplicates=True,
            duplicate_keys=["id"]
        )

        data = [
            {"id": 1, "name": "Alice"},
            {"id": 1, "name": "Alice"},
            {"id": 2, "name": "Bob"}
        ]

        result = list(cleaner.transform(data))
        assert len(result) == 2

    def test_trim_strings(self):
        """Test string trimming."""
        cleaner = DataCleaner(trim_strings=True)

        data = [{"name": "  Alice  "}]
        result = list(cleaner.transform(data))

        assert result[0]["name"] == "Alice"

    def test_lowercase_fields(self):
        """Test lowercase conversion."""
        cleaner = DataCleaner(lowercase_fields=["email"])

        data = [{"email": "USER@EXAMPLE.COM"}]
        result = list(cleaner.transform(data))

        assert result[0]["email"] == "user@example.com"

    def test_fill_nulls(self):
        """Test null value filling."""
        cleaner = DataCleaner(fill_nulls={"status": "active"})

        data = [{"id": 1, "status": None}]
        result = list(cleaner.transform(data))

        assert result[0]["status"] == "active"

    def test_remove_fields(self):
        """Test field removal."""
        cleaner = DataCleaner(remove_fields=["password"])

        data = [{"id": 1, "password": "secret", "name": "Alice"}]
        result = list(cleaner.transform(data))

        assert "password" not in result[0]
        assert "name" in result[0]


class TestJSONSchemaValidator:
    """Test JSONSchemaValidator functionality."""

    def test_valid_data(self):
        """Test validation of valid data."""
        schema = {
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "age": {"type": "number"}
            },
            "required": ["name", "age"]
        }

        validator = JSONSchemaValidator(schema=schema, strict=True)

        data = [{"name": "Alice", "age": 30}]
        result = list(validator.transform(data))

        assert len(result) == 1
        assert result[0]["name"] == "Alice"

    def test_invalid_data_strict(self):
        """Test validation failure in strict mode."""
        schema = {
            "type": "object",
            "properties": {
                "name": {"type": "string"}
            },
            "required": ["name"]
        }

        validator = JSONSchemaValidator(schema=schema, strict=True)

        data = [{"other": "value"}]

        with pytest.raises(Exception):
            list(validator.transform(data))

    def test_invalid_data_non_strict(self):
        """Test validation failure in non-strict mode."""
        schema = {
            "type": "object",
            "properties": {
                "name": {"type": "string"}
            },
            "required": ["name"]
        }

        validator = JSONSchemaValidator(schema=schema, strict=False)

        data = [{"name": "Alice"}, {"other": "value"}]
        result = list(validator.transform(data))

        # Only valid record passes through
        assert len(result) == 1
        assert result[0]["name"] == "Alice"
