"""Alerting engine and batch Data Quality evaluator."""

from __future__ import annotations

import json
import logging
import threading
import uuid
from dataclasses import asdict
from pathlib import Path
from typing import Any

from pipeline.models import Alert, AlertSeverity, BatchReport, DriftEvent, DriftType
from pipeline.monitoring.metrics import PipelineMetrics
from pipeline.storage.lakehouse import LakehouseSink

logger = logging.getLogger(__name__)


class AlertManager:
    """Emits, persists, and evaluates operational, schema-drift, and DQ alerts."""

    def __init__(
        self,
        alerts_log_path: str | Path,
        dq_failure_rate_threshold: float = 0.10,
        sink: LakehouseSink | None = None,
        metrics: PipelineMetrics | None = None,
    ) -> None:
        self.alerts_log_path = Path(alerts_log_path)
        self.alerts_log_path.parent.mkdir(parents=True, exist_ok=True)
        self.dq_failure_rate_threshold = dq_failure_rate_threshold
        self.sink = sink
        self.metrics = metrics
        self._lock = threading.RLock()
        self._recent_alerts: list[Alert] = []
        self._seen_evolved_versions: set[int] = set()

    def emit(
        self,
        severity: AlertSeverity,
        category: str,
        title: str,
        message: str,
        metadata: dict[str, Any] | None = None,
    ) -> Alert:
        alert = Alert(
            alert_id=str(uuid.uuid4())[:12],
            severity=severity,
            category=category,
            title=title,
            message=message,
            metadata=metadata or {},
        )
        with self._lock:
            self._recent_alerts.append(alert)
            payload = asdict(alert)
            payload["severity"] = alert.severity.value
            with self.alerts_log_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(payload, separators=(",", ":")) + "\n")
            if self.sink is not None:
                self.sink.record_alert(alert)
            if self.metrics is not None:
                self.metrics.alerts_emitted.labels(
                    severity=alert.severity.value, category=category
                ).inc()

        log_fn = (
            logger.error
            if severity == AlertSeverity.CRITICAL
            else (logger.warning if severity == AlertSeverity.WARNING else logger.info)
        )
        log_fn(
            "Alert [%s] (%s) %s: %s",
            severity.value,
            category,
            title,
            message,
            extra={"alert_id": alert.alert_id, "metadata": metadata or {}},
        )
        return alert

    def notify_schema_evolution(
        self, new_version: int, added_fields: dict[str, str]
    ) -> Alert | None:
        if new_version in self._seen_evolved_versions:
            return None
        self._seen_evolved_versions.add(new_version)
        return self.emit(
            severity=AlertSeverity.INFO,
            category="SCHEMA_EVOLUTION",
            title=f"Schema auto-evolved to v{new_version}",
            message=f"Backward-compatible schema evolution added fields: {added_fields}",
            metadata={"schema_version": new_version, "added_fields": added_fields},
        )

    def notify_schema_incompatibility(
        self,
        topic: str,
        partition: int,
        offset: int,
        reason: str,
        drift_events: list[DriftEvent],
    ) -> Alert:
        return self.emit(
            severity=AlertSeverity.CRITICAL,
            category="SCHEMA_INCOMPATIBILITY",
            title="Breaking schema incompatibility detected",
            message=reason,
            metadata={
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "incompatible_fields": [
                    d.field_name for d in drift_events if not d.compatible
                ],
            },
        )

    def evaluate_batch(self, report: BatchReport) -> list[Alert]:
        emitted: list[Alert] = []
        if report.total_consumed <= 0:
            return emitted

        failure_rate = report.dlq_count / report.total_consumed
        if report.dlq_count > 0 and failure_rate > self.dq_failure_rate_threshold:
            emitted.append(
                self.emit(
                    severity=AlertSeverity.CRITICAL,
                    category="DATA_QUALITY",
                    title="High DLQ failure rate in micro-batch",
                    message=(
                        f"Batch {report.batch_id} had {report.dlq_count}/{report.total_consumed} "
                        f"({failure_rate:.1%}) invalid records, exceeding threshold "
                        f"{self.dq_failure_rate_threshold:.1%}"
                    ),
                    metadata={
                        "batch_id": report.batch_id,
                        "dlq_count": report.dlq_count,
                        "total_consumed": report.total_consumed,
                        "failure_rate": round(failure_rate, 4),
                    },
                )
            )
        if report.warning_count > 0:
            emitted.append(
                self.emit(
                    severity=AlertSeverity.WARNING,
                    category="DATA_QUALITY",
                    title="Out-of-range telemetry warnings in micro-batch",
                    message=(
                        f"Batch {report.batch_id} flagged {report.warning_count} "
                        f"records with data quality warnings"
                    ),
                    metadata={
                        "batch_id": report.batch_id,
                        "warning_count": report.warning_count,
                    },
                )
            )
        return emitted

    def get_recent_alerts(self) -> list[Alert]:
        with self._lock:
            return list(self._recent_alerts)
