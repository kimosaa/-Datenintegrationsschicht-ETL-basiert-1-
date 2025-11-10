"""Monitoring and metrics for ETL pipelines."""
from typing import Dict, Any, Optional
from datetime import datetime
from dataclasses import dataclass, field
import structlog
from prometheus_client import Counter, Gauge, Histogram, Summary, CollectorRegistry, push_to_gateway
import time

logger = structlog.get_logger()


@dataclass
class PipelineMetrics:
    """Container for pipeline execution metrics."""
    pipeline_name: str
    started_at: datetime
    completed_at: Optional[datetime] = None
    status: str = "running"  # running, success, failed
    records_extracted: int = 0
    records_transformed: int = 0
    records_loaded: int = 0
    errors: list = field(default_factory=list)
    duration_seconds: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Convert metrics to dictionary."""
        return {
            "pipeline_name": self.pipeline_name,
            "started_at": self.started_at.isoformat(),
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "status": self.status,
            "records_extracted": self.records_extracted,
            "records_transformed": self.records_transformed,
            "records_loaded": self.records_loaded,
            "errors": self.errors,
            "duration_seconds": self.duration_seconds,
            "metadata": self.metadata
        }


class PrometheusMetrics:
    """
    Prometheus metrics for ETL pipelines.

    Exports metrics for monitoring via Prometheus and Grafana.
    """

    def __init__(self, registry: Optional[CollectorRegistry] = None):
        """
        Initialize Prometheus metrics.

        Args:
            registry: Prometheus registry (creates new if not provided)
        """
        self.registry = registry or CollectorRegistry()

        # Pipeline execution metrics
        self.pipeline_runs_total = Counter(
            'etl_pipeline_runs_total',
            'Total number of pipeline runs',
            ['pipeline', 'status'],
            registry=self.registry
        )

        self.pipeline_duration_seconds = Histogram(
            'etl_pipeline_duration_seconds',
            'Pipeline execution duration in seconds',
            ['pipeline'],
            registry=self.registry
        )

        # Data processing metrics
        self.records_extracted_total = Counter(
            'etl_records_extracted_total',
            'Total number of records extracted',
            ['pipeline', 'source'],
            registry=self.registry
        )

        self.records_transformed_total = Counter(
            'etl_records_transformed_total',
            'Total number of records transformed',
            ['pipeline'],
            registry=self.registry
        )

        self.records_loaded_total = Counter(
            'etl_records_loaded_total',
            'Total number of records loaded',
            ['pipeline', 'target'],
            registry=self.registry
        )

        # Error metrics
        self.errors_total = Counter(
            'etl_errors_total',
            'Total number of errors',
            ['pipeline', 'error_type'],
            registry=self.registry
        )

        # Current state metrics
        self.active_pipelines = Gauge(
            'etl_active_pipelines',
            'Number of currently running pipelines',
            registry=self.registry
        )

        self.logger = logger.bind(component="prometheus_metrics")

    def record_pipeline_start(self, pipeline_name: str) -> None:
        """Record pipeline start."""
        self.active_pipelines.inc()
        self.logger.info("Pipeline started", pipeline=pipeline_name)

    def record_pipeline_completion(
        self,
        pipeline_name: str,
        status: str,
        duration: float,
        metrics: PipelineMetrics
    ) -> None:
        """
        Record pipeline completion.

        Args:
            pipeline_name: Name of the pipeline
            status: Completion status (success/failed)
            duration: Execution duration in seconds
            metrics: Pipeline metrics
        """
        self.active_pipelines.dec()
        self.pipeline_runs_total.labels(pipeline=pipeline_name, status=status).inc()
        self.pipeline_duration_seconds.labels(pipeline=pipeline_name).observe(duration)

        self.records_extracted_total.labels(
            pipeline=pipeline_name,
            source=metrics.metadata.get('source', 'unknown')
        ).inc(metrics.records_extracted)

        self.records_transformed_total.labels(pipeline=pipeline_name).inc(
            metrics.records_transformed
        )

        self.records_loaded_total.labels(
            pipeline=pipeline_name,
            target=metrics.metadata.get('target', 'unknown')
        ).inc(metrics.records_loaded)

        self.logger.info(
            "Pipeline completed",
            pipeline=pipeline_name,
            status=status,
            duration=duration
        )

    def record_error(self, pipeline_name: str, error_type: str) -> None:
        """Record an error."""
        self.errors_total.labels(pipeline=pipeline_name, error_type=error_type).inc()
        self.logger.error("Error recorded", pipeline=pipeline_name, error_type=error_type)

    def push_to_gateway(self, gateway_url: str, job_name: str = "etl_pipeline") -> None:
        """
        Push metrics to Prometheus Pushgateway.

        Args:
            gateway_url: URL of Prometheus Pushgateway
            job_name: Job name for grouping metrics
        """
        try:
            push_to_gateway(gateway_url, job=job_name, registry=self.registry)
            self.logger.info("Metrics pushed to gateway", url=gateway_url)
        except Exception as e:
            self.logger.error("Failed to push metrics", error=str(e))


class MetricsCollector:
    """
    Centralized metrics collector for ETL pipelines.

    Collects and aggregates metrics from all pipeline components.
    """

    def __init__(
        self,
        enable_prometheus: bool = True,
        prometheus_gateway: Optional[str] = None
    ):
        """
        Initialize metrics collector.

        Args:
            enable_prometheus: Enable Prometheus metrics
            prometheus_gateway: URL of Prometheus Pushgateway (optional)
        """
        self.enable_prometheus = enable_prometheus
        self.prometheus_gateway = prometheus_gateway
        self.prometheus_metrics = PrometheusMetrics() if enable_prometheus else None
        self.active_pipelines: Dict[str, PipelineMetrics] = {}
        self.logger = logger.bind(component="metrics_collector")

    def start_pipeline(self, pipeline_name: str, metadata: Optional[Dict[str, Any]] = None) -> str:
        """
        Start tracking a pipeline execution.

        Args:
            pipeline_name: Name of the pipeline
            metadata: Additional metadata

        Returns:
            Pipeline execution ID
        """
        execution_id = f"{pipeline_name}_{int(time.time())}"

        metrics = PipelineMetrics(
            pipeline_name=pipeline_name,
            started_at=datetime.now(),
            metadata=metadata or {}
        )

        self.active_pipelines[execution_id] = metrics

        if self.prometheus_metrics:
            self.prometheus_metrics.record_pipeline_start(pipeline_name)

        self.logger.info("Started tracking pipeline", execution_id=execution_id)
        return execution_id

    def update_metrics(
        self,
        execution_id: str,
        extracted: int = 0,
        transformed: int = 0,
        loaded: int = 0
    ) -> None:
        """
        Update pipeline metrics.

        Args:
            execution_id: Pipeline execution ID
            extracted: Number of records extracted
            transformed: Number of records transformed
            loaded: Number of records loaded
        """
        if execution_id in self.active_pipelines:
            metrics = self.active_pipelines[execution_id]
            metrics.records_extracted += extracted
            metrics.records_transformed += transformed
            metrics.records_loaded += loaded

    def record_error(self, execution_id: str, error: Exception) -> None:
        """
        Record an error for a pipeline.

        Args:
            execution_id: Pipeline execution ID
            error: Exception that occurred
        """
        if execution_id in self.active_pipelines:
            metrics = self.active_pipelines[execution_id]
            metrics.errors.append({
                "type": type(error).__name__,
                "message": str(error),
                "timestamp": datetime.now().isoformat()
            })

            if self.prometheus_metrics:
                self.prometheus_metrics.record_error(
                    metrics.pipeline_name,
                    type(error).__name__
                )

    def complete_pipeline(self, execution_id: str, status: str = "success") -> PipelineMetrics:
        """
        Complete pipeline tracking.

        Args:
            execution_id: Pipeline execution ID
            status: Completion status (success/failed)

        Returns:
            Final pipeline metrics
        """
        if execution_id not in self.active_pipelines:
            raise ValueError(f"Unknown execution ID: {execution_id}")

        metrics = self.active_pipelines[execution_id]
        metrics.completed_at = datetime.now()
        metrics.status = status
        metrics.duration_seconds = (
            metrics.completed_at - metrics.started_at
        ).total_seconds()

        if self.prometheus_metrics:
            self.prometheus_metrics.record_pipeline_completion(
                metrics.pipeline_name,
                status,
                metrics.duration_seconds,
                metrics
            )

            if self.prometheus_gateway:
                self.prometheus_metrics.push_to_gateway(self.prometheus_gateway)

        # Remove from active pipelines
        del self.active_pipelines[execution_id]

        self.logger.info(
            "Pipeline completed",
            execution_id=execution_id,
            status=status,
            duration=metrics.duration_seconds
        )

        return metrics

    def get_active_pipelines(self) -> Dict[str, PipelineMetrics]:
        """Get all active pipeline metrics."""
        return self.active_pipelines.copy()
