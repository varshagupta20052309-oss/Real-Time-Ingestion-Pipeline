"""End-to-end transformation and enrichment engine for IoT streaming records."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pipeline.models import (
    DeadLetterRecord,
    DriftEvent,
    SchemaAnalysisResult,
    StreamMessage,
    TransformedRecord,
)
from pipeline.schema.drift_detector import SchemaDriftDetector
from pipeline.schema.registry import SchemaRegistry
from pipeline.transform.normalizer import FieldNormalizer
from pipeline.transform.validator import RecordValidator

CANONICAL_FIELDS = frozenset(
    {
        "event_id",
        "device_id",
        "event_timestamp",
        "firmware_version",
        "temperature_c",
        "humidity_pct",
        "battery_pct",
        "battery_voltage_v",
        "signal_rssi",
        "pressure_hpa",
        "co2_ppm",
        "status",
    }
)


@dataclass
class TransformOutcome:
    success: bool
    record: TransformedRecord | None = None
    dlq_record: DeadLetterRecord | None = None
    schema_analysis: SchemaAnalysisResult | None = None
    drift_events: list[DriftEvent] = field(default_factory=list)


def _compute_heat_index_c(temp_c: float | None, humidity_pct: float | None) -> float | None:
    """Compute approximate Steadman/Rothfusz heat index in Celsius when temp >= 20C."""
    if temp_c is None or humidity_pct is None:
        return None
    if temp_c < 20.0 or humidity_pct < 0.0 or humidity_pct > 100.0:
        return round(temp_c, 2)
    t_f = temp_c * 9.0 / 5.0 + 32.0
    rh = humidity_pct
    hi_f = (
        -42.379
        + 2.04901523 * t_f
        + 10.14333127 * rh
        - 0.22475541 * t_f * rh
        - 6.83783e-3 * t_f * t_f
        - 5.481717e-2 * rh * rh
        + 1.22874e-3 * t_f * t_f * rh
        + 8.5282e-4 * t_f * rh * rh
        - 1.99e-6 * t_f * t_f * rh * rh
    )
    return round((hi_f - 32.0) * 5.0 / 9.0, 2)


def _classify_battery(battery_pct: float | None) -> str | None:
    if battery_pct is None:
        return None
    if battery_pct >= 50.0:
        return "GOOD"
    if battery_pct >= 20.0:
        return "LOW"
    return "CRITICAL"


class TransformEngine:
    """Orchestrates JSON parsing, normalization, schema drift detection, casting, validation, and enrichment."""

    def __init__(
        self,
        registry: SchemaRegistry,
        drift_detector: SchemaDriftDetector,
        devices_file: str | Path | None = None,
        quarantine_out_of_range: bool = False,
        subject: str = "iot.telemetry",
    ) -> None:
        self.registry = registry
        self.drift_detector = drift_detector
        self.subject = subject
        self.normalizer = FieldNormalizer(self.registry.get_all_aliases(subject))
        self.validator = RecordValidator(quarantine_out_of_range=quarantine_out_of_range)
        self.devices: dict[str, dict[str, Any]] = self._load_devices(devices_file)

    @staticmethod
    def _load_devices(devices_file: str | Path | None) -> dict[str, dict[str, Any]]:
        if not devices_file:
            return {}
        path = Path(devices_file)
        if not path.exists():
            return {}
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}

    def process_message(self, message: StreamMessage) -> TransformOutcome:
        raw_text = message.decode_utf8()

        # 1. Parse JSON
        try:
            payload = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            return TransformOutcome(
                success=False,
                dlq_record=DeadLetterRecord(
                    topic=message.topic,
                    partition=message.partition,
                    offset=message.offset,
                    key=message.key,
                    raw_payload=raw_text,
                    error_code="INVALID_JSON",
                    error_message=f"Malformed JSON payload: {exc}",
                ),
            )

        if not isinstance(payload, dict):
            return TransformOutcome(
                success=False,
                dlq_record=DeadLetterRecord(
                    topic=message.topic,
                    partition=message.partition,
                    offset=message.offset,
                    key=message.key,
                    raw_payload=raw_text,
                    error_code="INVALID_PAYLOAD_TYPE",
                    error_message=f"Expected JSON object, got {type(payload).__name__}",
                ),
            )

        # 2. Refresh aliases & normalize field names/nesting/units
        self.normalizer.update_aliases(self.registry.get_all_aliases(self.subject))
        norm = self.normalizer.normalize(payload)

        # 3. Schema drift analysis & optional auto-evolution
        analysis = self.drift_detector.analyze(
            normalized_payload=norm.normalized,
            rename_events=norm.rename_events,
            unit_events=norm.unit_events,
            declared_version=norm.declared_schema_version,
        )

        if not analysis.compatible:
            return TransformOutcome(
                success=False,
                schema_analysis=analysis,
                drift_events=analysis.drift_events,
                dlq_record=DeadLetterRecord(
                    topic=message.topic,
                    partition=message.partition,
                    offset=message.offset,
                    key=message.key,
                    raw_payload=raw_text,
                    error_code="SCHEMA_INCOMPATIBILITY",
                    error_message=analysis.incompatible_reason or "Incompatible schema drift",
                    drift_events=[
                        {
                            "drift_type": d.drift_type.value,
                            "field_name": d.field_name,
                            "details": d.details,
                            "compatible": d.compatible,
                        }
                        for d in analysis.drift_events
                    ],
                ),
            )

        # 4. Validate and cast types
        validation = self.validator.validate_and_cast(norm.normalized)
        if not validation.valid:
            return TransformOutcome(
                success=False,
                schema_analysis=analysis,
                drift_events=analysis.drift_events,
                dlq_record=DeadLetterRecord(
                    topic=message.topic,
                    partition=message.partition,
                    offset=message.offset,
                    key=message.key,
                    raw_payload=raw_text,
                    error_code=validation.error_code or "VALIDATION_ERROR",
                    error_message=validation.error_message or "Record validation failed",
                ),
            )

        casted = validation.cast_record

        # 5. Enrichment & derived analytics fields
        ingest_dt = datetime.now(timezone.utc)
        event_dt = datetime.fromisoformat(casted["event_timestamp"])
        latency_ms = max(0.0, round((ingest_dt - event_dt).total_seconds() * 1000.0, 2))

        device_id = casted["device_id"]
        device_meta = self.devices.get(device_id, {})

        # Deterministic idempotency key unless explicitly provided
        explicit_id = casted.get("event_id")
        if explicit_id:
            event_id = str(explicit_id)
        else:
            id_basis = f"{device_id}|{casted['event_timestamp']}|{json.dumps(norm.normalized, sort_keys=True)}"
            event_id = hashlib.sha256(id_basis.encode("utf-8")).hexdigest()[:24]

        extra_attrs = {
            k: v
            for k, v in casted.items()
            if k not in CANONICAL_FIELDS
        }

        dq_flags = list(validation.dq_flags)
        expected_fw = device_meta.get("expected_firmware")
        if expected_fw and casted["firmware_version"] not in ("unknown", expected_fw):
            dq_flags.append("FIRMWARE_VERSION_DRIFT")

        significant_drifts = [
            d
            for d in analysis.drift_events
            if d.drift_type.value != "REMOVED_FIELD" or d.field_name in ("humidity_pct", "temperature_c", "signal_rssi")
        ]
        drift_summary = [f"{d.drift_type.value}:{d.field_name}" for d in significant_drifts]

        temp_c = casted.get("temperature_c")
        humidity_pct = casted.get("humidity_pct")
        battery_pct = casted.get("battery_pct")

        record = TransformedRecord(
            event_id=event_id,
            device_id=device_id,
            event_timestamp=casted["event_timestamp"],
            event_date=event_dt.strftime("%Y-%m-%d"),
            event_hour=event_dt.hour,
            ingest_timestamp=ingest_dt.isoformat(),
            processing_latency_ms=latency_ms,
            firmware_version=casted["firmware_version"],
            schema_version=analysis.schema_version,
            temperature_c=temp_c,
            humidity_pct=humidity_pct,
            battery_pct=battery_pct,
            battery_voltage_v=casted.get("battery_voltage_v"),
            battery_health=_classify_battery(battery_pct),
            signal_rssi=casted.get("signal_rssi"),
            pressure_hpa=casted.get("pressure_hpa"),
            co2_ppm=casted.get("co2_ppm"),
            heat_index_c=_compute_heat_index_c(temp_c, humidity_pct),
            status=casted.get("status", "OK"),
            device_type=str(device_meta.get("device_type", "UNKNOWN")),
            facility=str(device_meta.get("facility", "UNKNOWN")),
            zone=str(device_meta.get("zone", "UNKNOWN")),
            dq_status=validation.dq_status.value,
            dq_flags=dq_flags,
            drift_detected=len(significant_drifts) > 0,
            drift_summary=drift_summary,
            extra_attributes=extra_attrs,
            source_topic=message.topic,
            source_partition=message.partition,
            source_offset=message.offset,
        )

        return TransformOutcome(
            success=True,
            record=record,
            schema_analysis=analysis,
            drift_events=analysis.drift_events,
        )
