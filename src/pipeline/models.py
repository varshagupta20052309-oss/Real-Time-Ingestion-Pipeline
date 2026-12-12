"""Core domain models shared across streaming, schema, transform, storage, and monitoring."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class DriftType(str, Enum):
    ADDED_FIELD = "ADDED_FIELD"
    REMOVED_FIELD = "REMOVED_FIELD"
    RENAMED_FIELD = "RENAMED_FIELD"
    TYPE_CHANGED = "TYPE_CHANGED"
    UNIT_CONVERTED = "UNIT_CONVERTED"
    INCOMPATIBLE = "INCOMPATIBLE"


class DQStatus(str, Enum):
    VALID = "VALID"
    WARNING = "WARNING"
    INVALID = "INVALID"


class AlertSeverity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


@dataclass
class StreamMessage:
    """Message consumed from or produced to a streaming partition."""

    topic: str
    partition: int
    offset: int
    key: str | None
    raw_value: bytes
    timestamp_ms: int
    headers: dict[str, str] = field(default_factory=dict)

    def decode_utf8(self) -> str:
        return self.raw_value.decode("utf-8", errors="replace")


@dataclass
class DriftEvent:
    """Represents a single schema drift observation on an incoming record."""

    drift_type: DriftType
    field_name: str
    details: str
    source_field: str | None = None
    expected_type: str | None = None
    observed_type: str | None = None
    compatible: bool = True


@dataclass
class SchemaAnalysisResult:
    """Output of schema drift detection and optional auto-evolution."""

    schema_version: int
    evolved: bool
    compatible: bool
    drift_events: list[DriftEvent] = field(default_factory=list)
    added_fields: dict[str, str] = field(default_factory=dict)
    incompatible_reason: str | None = None


@dataclass
class TransformedRecord:
    """Canonical analytics-ready telemetry record."""

    event_id: str
    device_id: str
    event_timestamp: str
    event_date: str
    event_hour: int
    ingest_timestamp: str
    processing_latency_ms: float
    firmware_version: str
    schema_version: int
    temperature_c: float | None = None
    humidity_pct: float | None = None
    battery_pct: float | None = None
    battery_voltage_v: float | None = None
    battery_health: str | None = None
    signal_rssi: int | None = None
    pressure_hpa: float | None = None
    co2_ppm: float | None = None
    heat_index_c: float | None = None
    status: str = "OK"
    device_type: str = "UNKNOWN"
    facility: str = "UNKNOWN"
    zone: str = "UNKNOWN"
    dq_status: str = DQStatus.VALID.value
    dq_flags: list[str] = field(default_factory=list)
    drift_detected: bool = False
    drift_summary: list[str] = field(default_factory=list)
    extra_attributes: dict[str, Any] = field(default_factory=dict)
    source_topic: str = ""
    source_partition: int = 0
    source_offset: int = 0


@dataclass
class DeadLetterRecord:
    """Quarantined record sent to the Dead Letter Queue."""

    topic: str
    partition: int
    offset: int
    key: str | None
    raw_payload: str
    error_code: str
    error_message: str
    failed_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    drift_events: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class Alert:
    """Monitoring alert emitted for schema incompatibilities, drift, or DQ spikes."""

    alert_id: str
    severity: AlertSeverity
    category: str
    title: str
    message: str
    created_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class BatchReport:
    """Summary metrics for a processed micro-batch."""

    batch_id: str
    total_consumed: int
    valid_count: int
    warning_count: int
    dlq_count: int
    duplicate_skipped_count: int
    drift_record_count: int
    schema_versions_seen: list[int]
    duration_ms: float
    committed_offsets: dict[int, int] = field(default_factory=dict)
