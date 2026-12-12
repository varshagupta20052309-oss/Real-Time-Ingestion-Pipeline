"""Real-time micro-batch streaming pipeline orchestrator."""

from __future__ import annotations

import json
import logging
import signal
import time
import uuid
from dataclasses import asdict
from typing import Any

from pipeline.config import PipelineConfig
from pipeline.models import BatchReport, DeadLetterRecord, DriftType, StreamMessage, TransformedRecord
from pipeline.monitoring.alerts import AlertManager
from pipeline.monitoring.metrics import PipelineMetrics
from pipeline.schema.drift_detector import SchemaDriftDetector
from pipeline.schema.registry import SchemaRegistry
from pipeline.storage.lakehouse import LakehouseSink
from pipeline.streaming.base import StreamingConsumer, StreamingProducer
from pipeline.streaming.factory import create_consumer, create_producer
from pipeline.transform.engine import TransformEngine

logger = logging.getLogger(__name__)


class StreamingPipelineRunner:
    """Coordinates consume -> drift check -> transform -> sink -> DLQ -> offset commit."""

    def __init__(
        self,
        config: PipelineConfig,
        consumer: StreamingConsumer | None = None,
        producer: StreamingProducer | None = None,
        registry: SchemaRegistry | None = None,
        sink: LakehouseSink | None = None,
        metrics: PipelineMetrics | None = None,
        alert_manager: AlertManager | None = None,
    ) -> None:
        self.config = config
        self._owns_consumer = consumer is None
        self._owns_producer = producer is None

        self.consumer = consumer or create_consumer(config.broker)
        self.dlq_producer = producer or create_producer(config.broker)

        self.registry = registry or SchemaRegistry(
            db_path=config.schema_registry.registry_db_path,
            initial_schemas_dir=config.schema_registry.initial_schemas_dir,
            default_compatibility=config.schema_registry.compatibility_mode,
        )
        self.drift_detector = SchemaDriftDetector(
            registry=self.registry,
            subject=config.schema_registry.subject,
            allow_auto_evolution=config.schema_registry.allow_auto_evolution,
        )
        self.transform_engine = TransformEngine(
            registry=self.registry,
            drift_detector=self.drift_detector,
            devices_file=config.transform.devices_file,
            quarantine_out_of_range=config.transform.quarantine_out_of_range,
            subject=config.schema_registry.subject,
        )
        self.sink = sink or LakehouseSink(
            lakehouse_dir=config.storage.lakehouse_dir,
            warehouse_db_path=config.storage.warehouse_db_path,
            enable_online_ddl=config.storage.enable_online_ddl,
            compress_bronze=config.storage.compress_bronze,
        )
        self.metrics = metrics or PipelineMetrics()
        self.alert_manager = alert_manager or AlertManager(
            alerts_log_path=config.monitoring.alerts_log_path,
            dq_failure_rate_threshold=config.monitoring.dq_failure_rate_alert_threshold,
            sink=self.sink,
            metrics=self.metrics,
        )
        self._stop_requested = False

    def request_stop(self) -> None:
        self._stop_requested = True

    def _publish_dlq(self, dlq: DeadLetterRecord) -> None:
        payload = json.dumps(asdict(dlq), separators=(",", ":"))
        self.dlq_producer.publish(
            topic=self.config.broker.dlq_topic,
            value=payload,
            key=dlq.key or f"{dlq.partition}:{dlq.offset}",
            headers={"error_code": dlq.error_code},
        )

    def _write_with_retries(
        self,
        batch_id: str,
        raw_messages: list[StreamMessage],
        records: list[TransformedRecord],
        dlq_records: list[DeadLetterRecord],
    ) -> Any:
        attempts = max(1, self.config.max_retries)
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                return self.sink.write_batch(
                    batch_id=batch_id,
                    raw_messages=raw_messages,
                    records=records,
                    dlq_records=dlq_records,
                )
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "Sink write attempt %d/%d failed for batch %s: %s",
                    attempt + 1,
                    attempts,
                    batch_id,
                    exc,
                )
                if attempt + 1 < attempts:
                    time.sleep(self.config.retry_backoff_seconds * (2**attempt))

        raise RuntimeError(f"Sink write failed after {attempts} attempts: {last_exc}") from last_exc

    def process_batch(self, messages: list[StreamMessage]) -> BatchReport:
        t0 = time.monotonic()
        batch_id = str(uuid.uuid4())[:12]

        transformed_records: list[TransformedRecord] = []
        dlq_records: list[DeadLetterRecord] = []
        valid_count = 0
        warning_count = 0
        drift_record_count = 0
        schema_versions: set[int] = set()

        for msg in messages:
            self.metrics.records_consumed.labels(topic=msg.topic).inc()
            outcome = self.transform_engine.process_message(msg)

            if outcome.schema_analysis is not None:
                schema_versions.add(outcome.schema_analysis.schema_version)
                self.metrics.active_schema_version.set(outcome.schema_analysis.schema_version)
                if outcome.schema_analysis.evolved:
                    self.alert_manager.notify_schema_evolution(
                        new_version=outcome.schema_analysis.schema_version,
                        added_fields=outcome.schema_analysis.added_fields,
                    )

            for ev in outcome.drift_events:
                self.metrics.schema_drift_events.labels(
                    drift_type=ev.drift_type.value,
                    compatible=str(ev.compatible).lower(),
                ).inc()

            if outcome.success and outcome.record is not None:
                rec = outcome.record
                transformed_records.append(rec)
                if rec.dq_status == "WARNING":
                    warning_count += 1
                else:
                    valid_count += 1
                if rec.drift_detected:
                    drift_record_count += 1
                self.metrics.records_transformed.labels(
                    dq_status=rec.dq_status,
                    schema_version=str(rec.schema_version),
                ).inc()
            else:
                dlq = outcome.dlq_record
                if dlq is not None:
                    dlq_records.append(dlq)
                    self._publish_dlq(dlq)
                    self.metrics.dlq_records.labels(error_code=dlq.error_code).inc()
                    if dlq.error_code == "SCHEMA_INCOMPATIBILITY":
                        self.alert_manager.notify_schema_incompatibility(
                            topic=dlq.topic,
                            partition=dlq.partition,
                            offset=dlq.offset,
                            reason=dlq.error_message,
                            drift_events=outcome.drift_events,
                        )

        self.dlq_producer.flush()

        sink_result = self._write_with_retries(
            batch_id=batch_id,
            raw_messages=messages,
            records=transformed_records,
            dlq_records=dlq_records,
        )

        # Commit offsets only after durable sink write succeeds (at-least-once semantics)
        committed_offsets = self.consumer.commit(messages)

        duration_ms = round((time.monotonic() - t0) * 1000.0, 2)
        self.metrics.batch_flush_duration_seconds.observe(duration_ms / 1000.0)
        self.metrics.batch_size_records.observe(len(messages))
        self.metrics.consumer_lag_records.set(self.consumer.get_lag())

        report = BatchReport(
            batch_id=batch_id,
            total_consumed=len(messages),
            valid_count=valid_count,
            warning_count=warning_count,
            dlq_count=len(dlq_records),
            duplicate_skipped_count=sink_result.duplicates_skipped,
            drift_record_count=drift_record_count,
            schema_versions_seen=sorted(schema_versions),
            duration_ms=duration_ms,
            committed_offsets=committed_offsets,
        )
        self.sink.record_batch_report(report)
        self.alert_manager.evaluate_batch(report)

        logger.info(
            "Processed micro-batch %s: consumed=%d inserted=%d dupes=%d warnings=%d dlq=%d drift=%d",
            batch_id,
            report.total_consumed,
            sink_result.records_inserted,
            report.duplicate_skipped_count,
            report.warning_count,
            report.dlq_count,
            report.drift_record_count,
        )
        return report

    def run_until_idle(
        self,
        max_idle_polls: int = 2,
        max_batches: int | None = None,
    ) -> list[BatchReport]:
        """Consume and process batches until topic is drained for max_idle_polls consecutive polls."""
        self.consumer.subscribe([self.config.broker.topic])
        if self.config.monitoring.metrics_port > 0:
            self.metrics.start_http_endpoint(self.config.monitoring.metrics_port)

        reports: list[BatchReport] = []
        idle_polls = 0
        while not self._stop_requested:
            if max_batches is not None and len(reports) >= max_batches:
                break
            msgs = self.consumer.poll_batch(
                max_records=self.config.batch_size,
                timeout_seconds=self.config.batch_timeout_seconds,
            )
            if not msgs:
                idle_polls += 1
                if idle_polls >= max_idle_polls:
                    break
                continue
            idle_polls = 0
            reports.append(self.process_batch(msgs))
        return reports

    def run_forever(self) -> None:
        """Run continuously until SIGINT/SIGTERM is received."""
        def _handle_sig(signum: int, _frame: Any) -> None:
            logger.info("Received signal %d; shutting down gracefully...", signum)
            self.request_stop()

        signal.signal(signal.SIGINT, _handle_sig)
        signal.signal(signal.SIGTERM, _handle_sig)

        self.consumer.subscribe([self.config.broker.topic])
        if self.config.monitoring.metrics_port > 0:
            self.metrics.start_http_endpoint(self.config.monitoring.metrics_port)

        while not self._stop_requested:
            msgs = self.consumer.poll_batch(
                max_records=self.config.batch_size,
                timeout_seconds=self.config.batch_timeout_seconds,
            )
            if msgs:
                self.process_batch(msgs)

    def close(self) -> None:
        if self._owns_consumer:
            self.consumer.close()
        if self._owns_producer:
            self.dlq_producer.close()
