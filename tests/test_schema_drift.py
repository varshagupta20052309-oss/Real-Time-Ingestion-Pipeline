"""Tests for Schema Registry compatibility enforcement and Drift Detector."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.models import DriftType
from pipeline.schema.drift_detector import SchemaDriftDetector
from pipeline.schema.registry import SchemaCompatibilityError, SchemaRegistry


def _make_registry(tmp_path: Path) -> SchemaRegistry:
    schemas_dir = Path(__file__).resolve().parents[1] / "config" / "schemas"
    return SchemaRegistry(
        db_path=tmp_path / "registry.db",
        initial_schemas_dir=schemas_dir,
        default_compatibility="BACKWARD",
    )


def test_seed_initial_schemas(tmp_path: Path) -> None:
    reg = _make_registry(tmp_path)
    schemas = reg.list_schemas("iot.telemetry")
    assert [s.version for s in schemas] == [1, 2, 3]
    latest = reg.get_latest_schema("iot.telemetry")
    assert latest is not None
    assert "co2_ppm" in latest.property_types()


def test_backward_compatibility_rejects_new_required_without_default(tmp_path: Path) -> None:
    reg = _make_registry(tmp_path)
    latest = reg.get_latest_schema("iot.telemetry")
    assert latest is not None

    bad_schema = dict(latest.json_schema)
    bad_schema["required"] = [*latest.required_fields(), "mandatory_new_field"]
    bad_schema["properties"] = {
        **latest.json_schema["properties"],
        "mandatory_new_field": {"type": "string"},
    }

    with pytest.raises(SchemaCompatibilityError, match="BACKWARD incompatibility"):
        reg.register_schema("iot.telemetry", bad_schema, compatibility_mode="BACKWARD")


def test_backward_compatibility_rejects_incompatible_type_change(tmp_path: Path) -> None:
    reg = _make_registry(tmp_path)
    latest = reg.get_latest_schema("iot.telemetry")
    assert latest is not None

    bad_schema = {
        "type": "object",
        "required": ["device_id", "event_timestamp"],
        "properties": {
            **latest.json_schema["properties"],
            "temperature_c": {"type": "boolean"},
        },
    }
    with pytest.raises(SchemaCompatibilityError, match="temperature_c"):
        reg.register_schema("iot.telemetry", bad_schema, compatibility_mode="BACKWARD")


def test_drift_detector_auto_evolves_on_added_fields(tmp_path: Path) -> None:
    reg = _make_registry(tmp_path)
    detector = SchemaDriftDetector(reg, subject="iot.telemetry", allow_auto_evolution=True)

    payload = {
        "device_id": "sensor-vib-004",
        "event_timestamp": "2026-12-12T08:00:00+00:00",
        "temperature_c": 45.2,
        "vibration_rms": 1.42,
        "air_quality_index": 32,
    }
    res = detector.analyze(payload)
    assert res.compatible is True
    assert res.evolved is True
    assert res.schema_version == 4
    assert res.added_fields == {"vibration_rms": "number", "air_quality_index": "integer"}
    assert any(d.drift_type == DriftType.ADDED_FIELD for d in res.drift_events)
    assert any(d.drift_type == DriftType.REMOVED_FIELD for d in res.drift_events)

    # Second identical payload does NOT evolve again
    res2 = detector.analyze(payload)
    assert res2.evolved is False
    assert res2.schema_version == 4


def test_drift_detector_flags_uncoercible_type_as_incompatible(tmp_path: Path) -> None:
    reg = _make_registry(tmp_path)
    detector = SchemaDriftDetector(reg, subject="iot.telemetry", allow_auto_evolution=True)

    payload = {
        "device_id": "sensor-hvac-001",
        "event_timestamp": "2026-12-12T08:00:00+00:00",
        "temperature_c": "SENSOR_HARDWARE_FAULT",
    }
    res = detector.analyze(payload)
    assert res.compatible is False
    assert any(d.drift_type == DriftType.INCOMPATIBLE for d in res.drift_events)


def test_drift_detector_blocks_added_fields_when_auto_evolution_disabled(tmp_path: Path) -> None:
    reg = _make_registry(tmp_path)
    detector = SchemaDriftDetector(reg, subject="iot.telemetry", allow_auto_evolution=False)

    payload = {
        "device_id": "sensor-vib-004",
        "event_timestamp": "2026-12-12T08:00:00+00:00",
        "unexpected_field": 123,
    }
    res = detector.analyze(payload)
    assert res.compatible is False
    assert res.evolved is False
