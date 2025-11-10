"""Configuration loader for ETL pipelines."""
from typing import Dict, Any, Optional
from pathlib import Path
import yaml
import json
from pydantic import BaseModel, Field, validator
import structlog
from dotenv import load_dotenv
import os

from etl.core.exceptions import ConfigurationError

logger = structlog.get_logger()


class ConnectorConfig(BaseModel):
    """Base connector configuration model."""
    type: str
    name: str
    extraction_mode: str = "batch"
    batch_size: int = 1000
    retry_attempts: int = 3
    timeout: int = 30

    class Config:
        extra = "allow"


class TransformerConfig(BaseModel):
    """Transformer configuration model."""
    type: str
    name: str
    config: Dict[str, Any] = Field(default_factory=dict)


class LoaderConfig(BaseModel):
    """Loader configuration model."""
    type: str
    name: str
    target: str
    config: Dict[str, Any] = Field(default_factory=dict)


class PipelineConfig(BaseModel):
    """Complete ETL pipeline configuration."""
    name: str
    description: Optional[str] = None
    connector: ConnectorConfig
    transformers: list[TransformerConfig] = Field(default_factory=list)
    loader: LoaderConfig
    schedule: Optional[str] = None  # Cron expression for scheduling
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @validator('schedule')
    def validate_schedule(cls, v):
        """Validate cron expression format."""
        if v is not None:
            # Basic validation - could be enhanced with croniter
            if not isinstance(v, str) or len(v) == 0:
                raise ValueError("Schedule must be a non-empty string")
        return v


class ConfigLoader:
    """
    Configuration loader for ETL pipelines.

    Supports YAML and JSON configuration files with environment variable substitution.
    """

    def __init__(self, config_dir: Optional[str] = None, load_env: bool = True):
        """
        Initialize configuration loader.

        Args:
            config_dir: Directory containing configuration files
            load_env: Whether to load .env file
        """
        self.config_dir = Path(config_dir) if config_dir else Path.cwd() / "config"
        self.logger = logger.bind(component="config_loader")

        if load_env:
            load_dotenv()

    def load_pipeline_config(self, config_path: str) -> PipelineConfig:
        """
        Load pipeline configuration from file.

        Args:
            config_path: Path to configuration file (YAML or JSON)

        Returns:
            Parsed pipeline configuration

        Raises:
            ConfigurationError: If configuration is invalid
        """
        try:
            config_file = Path(config_path)

            if not config_file.exists():
                # Try relative to config_dir
                config_file = self.config_dir / config_path

            if not config_file.exists():
                raise ConfigurationError(f"Configuration file not found: {config_path}")

            self.logger.info("Loading pipeline configuration", path=str(config_file))

            # Load configuration
            if config_file.suffix in ['.yaml', '.yml']:
                config_data = self._load_yaml(config_file)
            elif config_file.suffix == '.json':
                config_data = self._load_json(config_file)
            else:
                raise ConfigurationError(f"Unsupported file format: {config_file.suffix}")

            # Substitute environment variables
            config_data = self._substitute_env_vars(config_data)

            # Validate and parse configuration
            pipeline_config = PipelineConfig(**config_data)

            self.logger.info("Configuration loaded successfully", pipeline=pipeline_config.name)
            return pipeline_config

        except Exception as e:
            self.logger.error("Failed to load configuration", error=str(e))
            raise ConfigurationError(f"Failed to load configuration: {str(e)}")

    def load_multiple_configs(self, pattern: str = "*.yaml") -> list[PipelineConfig]:
        """
        Load multiple pipeline configurations from directory.

        Args:
            pattern: File pattern to match (e.g., "*.yaml", "pipelines/*.yml")

        Returns:
            List of pipeline configurations
        """
        configs = []

        for config_file in self.config_dir.glob(pattern):
            try:
                config = self.load_pipeline_config(str(config_file))
                configs.append(config)
            except Exception as e:
                self.logger.warning(
                    "Failed to load configuration",
                    file=str(config_file),
                    error=str(e)
                )

        return configs

    def _load_yaml(self, file_path: Path) -> Dict[str, Any]:
        """Load YAML configuration file."""
        with open(file_path, 'r', encoding='utf-8') as f:
            return yaml.safe_load(f)

    def _load_json(self, file_path: Path) -> Dict[str, Any]:
        """Load JSON configuration file."""
        with open(file_path, 'r', encoding='utf-8') as f:
            return json.load(f)

    def _substitute_env_vars(self, config: Any) -> Any:
        """
        Recursively substitute environment variables in configuration.

        Supports ${VAR_NAME} and ${VAR_NAME:default_value} syntax.
        """
        if isinstance(config, dict):
            return {k: self._substitute_env_vars(v) for k, v in config.items()}
        elif isinstance(config, list):
            return [self._substitute_env_vars(item) for item in config]
        elif isinstance(config, str):
            return self._expand_env_var(config)
        else:
            return config

    def _expand_env_var(self, value: str) -> str:
        """
        Expand environment variables in string.

        Supports:
        - ${VAR_NAME}
        - ${VAR_NAME:default_value}
        """
        import re

        pattern = r'\$\{([^}:]+)(?::([^}]+))?\}'

        def replace(match):
            var_name = match.group(1)
            default_value = match.group(2)

            env_value = os.getenv(var_name)

            if env_value is not None:
                return env_value
            elif default_value is not None:
                return default_value
            else:
                self.logger.warning(f"Environment variable not found: {var_name}")
                return match.group(0)  # Return original if not found

        return re.sub(pattern, replace, value)

    def validate_config(self, config: PipelineConfig) -> bool:
        """
        Validate pipeline configuration.

        Args:
            config: Pipeline configuration to validate

        Returns:
            True if valid

        Raises:
            ConfigurationError: If configuration is invalid
        """
        try:
            # Check connector type is valid
            valid_connector_types = ['sql', 'mongodb', 'rest', 'graphql', 'json', 'xml', 'csv', 'pdf']
            if config.connector.type not in valid_connector_types:
                raise ConfigurationError(f"Invalid connector type: {config.connector.type}")

            # Check transformer types
            valid_transformer_types = ['schema_mapper', 'data_cleaner', 'json_schema_validator', 'custom']
            for transformer in config.transformers:
                if transformer.type not in valid_transformer_types:
                    raise ConfigurationError(f"Invalid transformer type: {transformer.type}")

            # Check loader type
            valid_loader_types = ['sql', 'parquet', 's3', 'azure_blob', 'gcs']
            if config.loader.type not in valid_loader_types:
                raise ConfigurationError(f"Invalid loader type: {config.loader.type}")

            return True

        except Exception as e:
            raise ConfigurationError(f"Configuration validation failed: {str(e)}")


def create_sample_config(output_path: str) -> None:
    """
    Create a sample configuration file.

    Args:
        output_path: Path where to save the sample configuration
    """
    sample_config = {
        "name": "sample_pipeline",
        "description": "Sample ETL pipeline configuration",
        "connector": {
            "type": "sql",
            "name": "postgres_source",
            "extraction_mode": "batch",
            "connection_string": "${DB_CONNECTION_STRING}",
            "batch_size": 1000
        },
        "transformers": [
            {
                "type": "schema_mapper",
                "name": "map_fields",
                "config": {
                    "mapping": {
                        "old_field": "new_field",
                        "nested.value": "flat_value"
                    }
                }
            },
            {
                "type": "data_cleaner",
                "name": "clean_data",
                "config": {
                    "remove_duplicates": True,
                    "trim_strings": True
                }
            }
        ],
        "loader": {
            "type": "parquet",
            "name": "parquet_output",
            "target": "output/data",
            "config": {
                "compression": "snappy"
            }
        },
        "schedule": "0 2 * * *",  # Daily at 2 AM
        "metadata": {
            "owner": "data_team",
            "tags": ["sample", "test"]
        }
    }

    output_file = Path(output_path)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    if output_path.endswith('.json'):
        with open(output_path, 'w') as f:
            json.dump(sample_config, f, indent=2)
    else:
        with open(output_path, 'w') as f:
            yaml.dump(sample_config, f, default_flow_style=False)

    logger.info("Sample configuration created", path=output_path)
