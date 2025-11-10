"""Setup configuration for ETL Data Integration Layer."""
from setuptools import setup, find_packages

setup(
    name="etl-integration-layer",
    version="1.0.0",
    description="Scalable ETL-based Data Integration Layer for heterogeneous data sources",
    author="ETL Team",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    python_requires=">=3.9",
    install_requires=[
        "pydantic>=2.0.0",
        "pyyaml>=6.0",
        "sqlalchemy>=2.0.0",
        "requests>=2.31.0",
        "pandas>=2.0.0",
        "pyarrow>=12.0.0",
        "prometheus-client>=0.17.0",
        "structlog>=23.1.0",
        "tenacity>=8.2.0",
        "click>=8.1.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.3.0",
            "pytest-cov>=4.1.0",
            "black>=23.3.0",
            "flake8>=6.0.0",
            "mypy>=1.3.0",
        ],
        "all": [
            "apache-airflow>=2.6.0",
            "dagster>=1.3.0",
            "boto3>=1.26.0",
            "azure-storage-blob>=12.16.0",
            "google-cloud-storage>=2.9.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "etl-cli=etl.cli:main",
        ],
    },
)
