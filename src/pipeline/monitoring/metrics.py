"""Prometheus metrics instrumentation for the ingestion pipeline."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server


class PipelineMetrics:
    """Encapsulates Prometheus counters, gauges, and histograms."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry(auto_describe=True)

        self.records_consumed = Counter(
            "pipeline_records_consumed_total",
            "Total messages consumed from the streaming broker",
            labelnames=["topic"],
            registry=self.registry,
        )
        self.records_transformed = Counter(
            "pipeline_records_transformed_total",
            "Total records processed by status and schema version",
            labelnames=["dq_status", "schema_version"],
            registry=self.registry,
        )
        self.schema_drift_events = Counter(
            "pipeline_schema_drift_events_total",
            "Total schema drift events observed",
            labelnames=["drift_type", "compatible"],
            registry=self.registry,
        )
        self.dlq_records = Counter(
            "pipeline_dlq_records_total",
            "Total records routed to the Dead Letter Queue",
            labelnames=["error_code"],
            registry=self.registry,
        )
        self.alerts_emitted = Counter(
            "pipeline_alerts_emitted_total",
            "Total alerts emitted by severity and category",
            labelnames=["severity", "category"],
            registry=self.registry,
        )
        self.batch_flush_duration_seconds = Histogram(
            "pipeline_batch_flush_duration_seconds",
            "Micro-batch processing and sink commit latency in seconds",
            registry=self.registry,
        )
        self.batch_size_records = Histogram(
            "pipeline_batch_size_records",
            "Number of records processed per micro-batch",
            buckets=(1, 5, 10, 25, 50, 100, 250, 500),
            registry=self.registry,
        )
        self.consumer_lag_records = Gauge(
            "pipeline_consumer_lag_records",
            "Uncommitted streaming consumer lag in records",
            registry=self.registry,
        )
        self.active_schema_version = Gauge(
            "pipeline_active_schema_version",
            "Latest registered schema version for IoT telemetry",
            registry=self.registry,
        )

    def start_http_endpoint(self, port: int) -> None:
        if port > 0:
            start_http_server(port, registry=self.registry)
