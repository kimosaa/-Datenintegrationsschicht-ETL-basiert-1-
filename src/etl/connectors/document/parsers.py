"""Document parsers for various file formats."""
from typing import Dict, Any, Iterable, Optional, List
import json
import csv
from pathlib import Path
import pandas as pd
import xmltodict
from PyPDF2 import PdfReader
import pdfplumber
import structlog

from etl.core.base import DataConnector, ConnectorConfig
from etl.core.exceptions import ExtractionError

logger = structlog.get_logger()


class DocumentConnectorConfig(ConnectorConfig):
    """Configuration for document connectors."""

    def __init__(
        self,
        name: str,
        file_path: str,
        file_type: str,  # json, xml, csv, pdf
        extraction_mode,
        encoding: str = "utf-8",
        **kwargs
    ):
        super().__init__(name=name, connector_type="document", extraction_mode=extraction_mode, **kwargs)
        self.file_path = file_path
        self.file_type = file_type.lower()
        self.encoding = encoding


class JSONParser(DataConnector):
    """
    JSON document parser.

    Supports both single JSON objects and JSON Lines format.
    """

    def __init__(self, config: DocumentConnectorConfig):
        super().__init__(config)
        self.config: DocumentConnectorConfig = config
        self.logger = logger.bind(connector=config.name)

    def connect(self) -> None:
        """Validate file exists."""
        if not Path(self.config.file_path).exists():
            raise ExtractionError(f"File not found: {self.config.file_path}")
        self._is_connected = True
        self.logger.info("JSON parser ready")

    def disconnect(self) -> None:
        """No-op for file-based connector."""
        self._is_connected = False

    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from JSON file.

        Args:
            query: Dictionary containing:
                - json_path: JSONPath expression for nested data (optional)
                - is_json_lines: Whether file is JSON Lines format (optional)

        Returns:
            Iterator of JSON objects

        Raises:
            ExtractionError: If parsing fails
        """
        try:
            self.logger.info("Parsing JSON file", file=self.config.file_path)

            is_json_lines = query.get("is_json_lines", False) if query else False

            with open(self.config.file_path, 'r', encoding=self.config.encoding) as f:
                if is_json_lines:
                    # Parse JSON Lines format
                    for line in f:
                        if line.strip():
                            yield json.loads(line)
                else:
                    # Parse standard JSON
                    data = json.load(f)

                    if isinstance(data, list):
                        yield from data
                    elif isinstance(data, dict):
                        # If json_path is specified, navigate to nested data
                        if query and "json_path" in query:
                            for key in query["json_path"].split('.'):
                                data = data.get(key, [])

                        if isinstance(data, list):
                            yield from data
                        else:
                            yield data

            self.logger.info("JSON parsing completed")

        except json.JSONDecodeError as e:
            raise ExtractionError(f"Invalid JSON format: {str(e)}")
        except Exception as e:
            raise ExtractionError(f"Failed to parse JSON: {str(e)}")

    def validate_connection(self) -> bool:
        """Validate file is accessible and valid JSON."""
        try:
            with open(self.config.file_path, 'r', encoding=self.config.encoding) as f:
                json.load(f)
            return True
        except Exception:
            return False


class XMLParser(DataConnector):
    """XML document parser."""

    def __init__(self, config: DocumentConnectorConfig):
        super().__init__(config)
        self.config: DocumentConnectorConfig = config
        self.logger = logger.bind(connector=config.name)

    def connect(self) -> None:
        """Validate file exists."""
        if not Path(self.config.file_path).exists():
            raise ExtractionError(f"File not found: {self.config.file_path}")
        self._is_connected = True
        self.logger.info("XML parser ready")

    def disconnect(self) -> None:
        """No-op for file-based connector."""
        self._is_connected = False

    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from XML file.

        Args:
            query: Dictionary containing:
                - xpath: XPath expression for element selection (optional)
                - root_element: Root element to start parsing (optional)

        Returns:
            Iterator of parsed XML elements as dictionaries

        Raises:
            ExtractionError: If parsing fails
        """
        try:
            self.logger.info("Parsing XML file", file=self.config.file_path)

            with open(self.config.file_path, 'r', encoding=self.config.encoding) as f:
                xml_content = f.read()

            # Parse XML to dictionary
            data = xmltodict.parse(xml_content)

            # Navigate to specified root element
            if query and "root_element" in query:
                for key in query["root_element"].split('.'):
                    data = data.get(key, {})

            # Flatten and yield elements
            if isinstance(data, dict):
                yield data
            elif isinstance(data, list):
                yield from data

            self.logger.info("XML parsing completed")

        except Exception as e:
            raise ExtractionError(f"Failed to parse XML: {str(e)}")

    def validate_connection(self) -> bool:
        """Validate file is accessible and valid XML."""
        try:
            with open(self.config.file_path, 'r', encoding=self.config.encoding) as f:
                xmltodict.parse(f.read())
            return True
        except Exception:
            return False


class CSVParser(DataConnector):
    """CSV document parser with pandas."""

    def __init__(self, config: DocumentConnectorConfig):
        super().__init__(config)
        self.config: DocumentConnectorConfig = config
        self.logger = logger.bind(connector=config.name)

    def connect(self) -> None:
        """Validate file exists."""
        if not Path(self.config.file_path).exists():
            raise ExtractionError(f"File not found: {self.config.file_path}")
        self._is_connected = True
        self.logger.info("CSV parser ready")

    def disconnect(self) -> None:
        """No-op for file-based connector."""
        self._is_connected = False

    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from CSV file.

        Args:
            query: Dictionary containing:
                - delimiter: CSV delimiter (default: ,)
                - has_header: Whether CSV has header row (default: True)
                - columns: Column names if no header (optional)
                - dtype: Data types for columns (optional)

        Returns:
            Iterator of CSV rows as dictionaries

        Raises:
            ExtractionError: If parsing fails
        """
        try:
            self.logger.info("Parsing CSV file", file=self.config.file_path)

            delimiter = query.get("delimiter", ",") if query else ","
            has_header = query.get("has_header", True) if query else True
            columns = query.get("columns") if query else None
            dtype = query.get("dtype") if query else None

            # Read CSV in chunks for memory efficiency
            chunk_size = self.config.batch_size

            reader_kwargs = {
                "filepath_or_buffer": self.config.file_path,
                "encoding": self.config.encoding,
                "sep": delimiter,
                "chunksize": chunk_size,
            }

            if not has_header:
                reader_kwargs["header"] = None
                if columns:
                    reader_kwargs["names"] = columns

            if dtype:
                reader_kwargs["dtype"] = dtype

            for chunk in pd.read_csv(**reader_kwargs):
                # Convert DataFrame chunk to dictionaries
                records = chunk.to_dict('records')
                yield from records

            self.logger.info("CSV parsing completed")

        except Exception as e:
            raise ExtractionError(f"Failed to parse CSV: {str(e)}")

    def validate_connection(self) -> bool:
        """Validate file is accessible and valid CSV."""
        try:
            pd.read_csv(self.config.file_path, nrows=1)
            return True
        except Exception:
            return False


class PDFParser(DataConnector):
    """
    PDF document parser.

    Extracts text and structured data from PDF files.
    """

    def __init__(self, config: DocumentConnectorConfig):
        super().__init__(config)
        self.config: DocumentConnectorConfig = config
        self.logger = logger.bind(connector=config.name)

    def connect(self) -> None:
        """Validate file exists."""
        if not Path(self.config.file_path).exists():
            raise ExtractionError(f"File not found: {self.config.file_path}")
        self._is_connected = True
        self.logger.info("PDF parser ready")

    def disconnect(self) -> None:
        """No-op for file-based connector."""
        self._is_connected = False

    def extract(self, query: Optional[Dict[str, Any]] = None) -> Iterable[Dict[str, Any]]:
        """
        Extract data from PDF file.

        Args:
            query: Dictionary containing:
                - extract_tables: Whether to extract tables (default: False)
                - pages: List of page numbers to extract (optional)

        Returns:
            Iterator of extracted content (text and/or tables)

        Raises:
            ExtractionError: If parsing fails
        """
        try:
            self.logger.info("Parsing PDF file", file=self.config.file_path)

            extract_tables = query.get("extract_tables", False) if query else False
            pages = query.get("pages") if query else None

            if extract_tables:
                yield from self._extract_with_tables(pages)
            else:
                yield from self._extract_text_only(pages)

            self.logger.info("PDF parsing completed")

        except Exception as e:
            raise ExtractionError(f"Failed to parse PDF: {str(e)}")

    def _extract_text_only(self, pages: Optional[List[int]] = None) -> Iterable[Dict[str, Any]]:
        """Extract text content from PDF."""
        reader = PdfReader(self.config.file_path)

        page_numbers = pages if pages else range(len(reader.pages))

        for page_num in page_numbers:
            if page_num < len(reader.pages):
                page = reader.pages[page_num]
                text = page.extract_text()
                yield {
                    "page": page_num + 1,
                    "text": text,
                    "type": "text"
                }

    def _extract_with_tables(self, pages: Optional[List[int]] = None) -> Iterable[Dict[str, Any]]:
        """Extract text and tables from PDF using pdfplumber."""
        with pdfplumber.open(self.config.file_path) as pdf:
            page_numbers = pages if pages else range(len(pdf.pages))

            for page_num in page_numbers:
                if page_num < len(pdf.pages):
                    page = pdf.pages[page_num]

                    # Extract text
                    text = page.extract_text()
                    if text:
                        yield {
                            "page": page_num + 1,
                            "text": text,
                            "type": "text"
                        }

                    # Extract tables
                    tables = page.extract_tables()
                    for idx, table in enumerate(tables):
                        if table:
                            yield {
                                "page": page_num + 1,
                                "table_index": idx,
                                "data": table,
                                "type": "table"
                            }

    def validate_connection(self) -> bool:
        """Validate file is accessible and valid PDF."""
        try:
            reader = PdfReader(self.config.file_path)
            return len(reader.pages) > 0
        except Exception:
            return False
