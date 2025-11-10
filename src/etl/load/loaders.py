"""Data loaders for various target systems."""
from typing import Dict, Any, Iterable, List, Optional
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine, Table, MetaData, Column, inspect
from sqlalchemy.dialects.postgresql import insert as pg_insert
import structlog
import boto3
from azure.storage.blob import BlobServiceClient
from google.cloud import storage as gcs_storage

from etl.core.base import DataLoader
from etl.core.exceptions import LoadError

logger = structlog.get_logger()


class SQLLoader(DataLoader):
    """
    SQL database loader.

    Loads data to SQL databases with upsert capability.
    """

    def __init__(
        self,
        connection_string: str,
        name: str = "sql_loader",
        batch_size: int = 1000
    ):
        """
        Initialize SQL loader.

        Args:
            connection_string: Database connection string
            name: Name of the loader
            batch_size: Number of records to load in each batch
        """
        self.connection_string = connection_string
        self.name = name
        self.batch_size = batch_size
        self.engine = None
        self.metadata = MetaData()
        self.logger = logger.bind(loader=name)

    def connect(self) -> None:
        """Establish database connection."""
        self.engine = create_engine(self.connection_string)
        self.logger.info("SQL loader connected")

    def disconnect(self) -> None:
        """Close database connection."""
        if self.engine:
            self.engine.dispose()
            self.logger.info("SQL loader disconnected")

    def load(self, data: Iterable[Dict[str, Any]], target: str) -> int:
        """
        Load data to SQL table.

        Args:
            data: Data records to load
            target: Target table name

        Returns:
            Number of records loaded

        Raises:
            LoadError: If loading fails
        """
        if not self.engine:
            self.connect()

        try:
            self.logger.info("Loading data to SQL table", table=target)

            df = pd.DataFrame(data)
            count = len(df)

            df.to_sql(
                name=target,
                con=self.engine,
                if_exists='append',
                index=False,
                chunksize=self.batch_size,
                method='multi'
            )

            self.logger.info("Data loaded successfully", count=count)
            return count

        except Exception as e:
            self.logger.error("Failed to load data", error=str(e))
            raise LoadError(f"Failed to load data to SQL: {str(e)}")

    def upsert(self, data: Iterable[Dict[str, Any]], target: str, key_fields: List[str]) -> int:
        """
        Upsert data to SQL table (PostgreSQL only).

        Args:
            data: Data records to upsert
            target: Target table name
            key_fields: Fields to use as unique keys

        Returns:
            Number of records upserted

        Raises:
            LoadError: If upsert fails
        """
        if not self.engine:
            self.connect()

        try:
            self.logger.info("Upserting data to SQL table", table=target)

            records = list(data)
            count = len(records)

            if count == 0:
                return 0

            # Reflect table schema
            self.metadata.reflect(bind=self.engine, only=[target])
            table = Table(target, self.metadata, autoload_with=self.engine)

            # Build upsert statement (PostgreSQL)
            stmt = pg_insert(table).values(records)

            # Define update columns (all except key fields)
            update_cols = {
                col.name: col
                for col in stmt.excluded
                if col.name not in key_fields
            }

            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=key_fields,
                set_=update_cols
            )

            with self.engine.connect() as conn:
                conn.execute(upsert_stmt)
                conn.commit()

            self.logger.info("Data upserted successfully", count=count)
            return count

        except Exception as e:
            self.logger.error("Failed to upsert data", error=str(e))
            raise LoadError(f"Failed to upsert data: {str(e)}")


class ParquetLoader(DataLoader):
    """
    Parquet file loader for Data Lakes.

    Writes data in efficient columnar format.
    """

    def __init__(
        self,
        base_path: str,
        name: str = "parquet_loader",
        compression: str = "snappy"
    ):
        """
        Initialize Parquet loader.

        Args:
            base_path: Base directory for Parquet files
            name: Name of the loader
            compression: Compression algorithm (snappy, gzip, etc.)
        """
        self.base_path = Path(base_path)
        self.name = name
        self.compression = compression
        self.logger = logger.bind(loader=name)

    def load(self, data: Iterable[Dict[str, Any]], target: str) -> int:
        """
        Load data to Parquet file.

        Args:
            data: Data records to load
            target: Target file name (without extension)

        Returns:
            Number of records loaded

        Raises:
            LoadError: If loading fails
        """
        try:
            self.logger.info("Loading data to Parquet", target=target)

            df = pd.DataFrame(data)
            count = len(df)

            if count == 0:
                return 0

            # Create target directory if needed
            self.base_path.mkdir(parents=True, exist_ok=True)

            # Write to Parquet
            output_path = self.base_path / f"{target}.parquet"
            table = pa.Table.from_pandas(df)

            pq.write_table(
                table,
                output_path,
                compression=self.compression
            )

            self.logger.info("Data loaded to Parquet", count=count, path=str(output_path))
            return count

        except Exception as e:
            self.logger.error("Failed to load Parquet", error=str(e))
            raise LoadError(f"Failed to load Parquet: {str(e)}")

    def upsert(self, data: Iterable[Dict[str, Any]], target: str, key_fields: List[str]) -> int:
        """
        Parquet doesn't support native upsert - performs full overwrite.

        Args:
            data: Data records
            target: Target file name
            key_fields: Key fields (used for deduplication)

        Returns:
            Number of records loaded
        """
        records = list(data)

        # Deduplicate based on key fields
        if key_fields:
            df = pd.DataFrame(records)
            df = df.drop_duplicates(subset=key_fields, keep='last')
            records = df.to_dict('records')

        return self.load(records, target)


class S3Loader(DataLoader):
    """
    AWS S3 loader for cloud data lakes.

    Uploads data to S3 buckets in Parquet format.
    """

    def __init__(
        self,
        bucket: str,
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        region_name: str = "us-east-1",
        name: str = "s3_loader"
    ):
        """
        Initialize S3 loader.

        Args:
            bucket: S3 bucket name
            aws_access_key_id: AWS access key (optional if using IAM roles)
            aws_secret_access_key: AWS secret key
            region_name: AWS region
            name: Name of the loader
        """
        self.bucket = bucket
        self.name = name
        self.logger = logger.bind(loader=name)

        # Initialize S3 client
        self.s3_client = boto3.client(
            's3',
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region_name=region_name
        )

    def load(self, data: Iterable[Dict[str, Any]], target: str) -> int:
        """
        Load data to S3 as Parquet.

        Args:
            data: Data records to load
            target: S3 key (path within bucket)

        Returns:
            Number of records loaded

        Raises:
            LoadError: If loading fails
        """
        try:
            self.logger.info("Loading data to S3", bucket=self.bucket, key=target)

            df = pd.DataFrame(data)
            count = len(df)

            if count == 0:
                return 0

            # Convert to Parquet in memory
            table = pa.Table.from_pandas(df)
            import io
            buf = io.BytesIO()
            pq.write_table(table, buf, compression='snappy')

            # Upload to S3
            buf.seek(0)
            s3_key = f"{target}.parquet" if not target.endswith('.parquet') else target

            self.s3_client.upload_fileobj(buf, self.bucket, s3_key)

            self.logger.info("Data loaded to S3", count=count, key=s3_key)
            return count

        except Exception as e:
            self.logger.error("Failed to load to S3", error=str(e))
            raise LoadError(f"Failed to load to S3: {str(e)}")

    def upsert(self, data: Iterable[Dict[str, Any]], target: str, key_fields: List[str]) -> int:
        """
        S3 doesn't support native upsert - performs full overwrite.

        Args:
            data: Data records
            target: S3 key
            key_fields: Key fields (used for deduplication)

        Returns:
            Number of records loaded
        """
        records = list(data)

        # Deduplicate based on key fields
        if key_fields:
            df = pd.DataFrame(records)
            df = df.drop_duplicates(subset=key_fields, keep='last')
            records = df.to_dict('records')

        return self.load(records, target)


class AzureBlobLoader(DataLoader):
    """
    Azure Blob Storage loader for Azure Data Lake.

    Uploads data to Azure Blob Storage in Parquet format.
    """

    def __init__(
        self,
        connection_string: str,
        container: str,
        name: str = "azure_blob_loader"
    ):
        """
        Initialize Azure Blob loader.

        Args:
            connection_string: Azure Storage connection string
            container: Blob container name
            name: Name of the loader
        """
        self.container = container
        self.name = name
        self.logger = logger.bind(loader=name)

        # Initialize Blob Service Client
        self.blob_service_client = BlobServiceClient.from_connection_string(connection_string)

    def load(self, data: Iterable[Dict[str, Any]], target: str) -> int:
        """
        Load data to Azure Blob Storage as Parquet.

        Args:
            data: Data records to load
            target: Blob name (path within container)

        Returns:
            Number of records loaded

        Raises:
            LoadError: If loading fails
        """
        try:
            self.logger.info("Loading data to Azure Blob", container=self.container, blob=target)

            df = pd.DataFrame(data)
            count = len(df)

            if count == 0:
                return 0

            # Convert to Parquet in memory
            table = pa.Table.from_pandas(df)
            import io
            buf = io.BytesIO()
            pq.write_table(table, buf, compression='snappy')

            # Upload to Azure Blob
            buf.seek(0)
            blob_name = f"{target}.parquet" if not target.endswith('.parquet') else target

            blob_client = self.blob_service_client.get_blob_client(
                container=self.container,
                blob=blob_name
            )
            blob_client.upload_blob(buf, overwrite=True)

            self.logger.info("Data loaded to Azure Blob", count=count, blob=blob_name)
            return count

        except Exception as e:
            self.logger.error("Failed to load to Azure Blob", error=str(e))
            raise LoadError(f"Failed to load to Azure Blob: {str(e)}")

    def upsert(self, data: Iterable[Dict[str, Any]], target: str, key_fields: List[str]) -> int:
        """Azure Blob doesn't support native upsert - performs full overwrite."""
        records = list(data)

        if key_fields:
            df = pd.DataFrame(records)
            df = df.drop_duplicates(subset=key_fields, keep='last')
            records = df.to_dict('records')

        return self.load(records, target)
