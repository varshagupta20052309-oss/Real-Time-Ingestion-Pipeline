"""Tests for data normalization, validation, unit conversion, and enrichment."""

from __future__ import annotations

import json
from pathlib import Path

from pipeline.models import DQStatus, StreamMessage
from pipeline.schema.drift_detector import SchemaDriftDetector
from pipeline.schema.registry import SchemaRegistry
from pipeline.transform.engine import TransformEngine


def _build_engine(tmp_path: Path, quarantine_out_of_range: bool = False) -> TransformEngine:
    repo_root = Path(__file__).resolve().parents[1]
    reg = SchemaRegistry(
        db_path=tmp_path / "registry.db",
        initial_schemas_dir=repo_root / "config" / "schemas",
    )
    detector = SchemaDriftDetector(reg, subject="iot.telemetry", allow_auto_evolution=True)
    return TransformEngine(
        registry=reg,
        drift_detector=detector,
        devices_file=repo_root / "config" / "devices.json",
        quarantine_out_of_range=quarantine_out_of_range,
    )


def _msg(payload: bytes | dict) -> StreamMessage:
    raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
    return StreamMessage(
        topic="iot.telemetry.raw",
        partition=0,
        offset=0,
        key="sensor",
        raw_value=raw,
        timestamp_ms=1700000000000,
    )


def test_nested_payload_alias_unit_conversion_and_enrichment(tmp_path: Path) -> None:
    engine = _build_engine(tmp_path)
    payload = {
        "sensor_id": "sensor-env-003",
        "ts": 1700000000123,  # Epoch ms
        "fw": "3.0.0",
        "readings": {
            "tempF": 77.0,  # 25.0 C
            "hum": 60.0,
            "battery_mv": 3900,  # 3.9 V -> 75.0%
            "co2Ppm": 650,
        },
        "status": 1,
    }
    out = engine.process_message(_msg(payload))
    assert out.success is True
    rec = out.record
    assert rec is not None
    assert rec.device_id == "sensor-env-003"
    assert rec.temperature_c == 25.0
    assert rec.humidity_pct == 60.0
    assert rec.battery_voltage_v == 3.9
    assert rec.battery_pct == 75.0
    assert rec.battery_health == "GOOD"
    assert rec.co2_ppm == 650.0
    assert rec.status == "OK"
    assert rec.facility == "plant-south"
    assert rec.device_type == "ENV_MONITOR"
    assert rec.heat_index_c is not None
    assert rec.drift_detected is True
    assert rec.event_timestamp.startswith("2023-11-14T22:13:20")


def test_malformed_json_routes_to_dlq(tmp_path: Path) -> None:
    engine = _build_engine(tmp_path)
    out = engine.process_message(_msg(b"{bad json"))
    assert out.success is False
    assert out.dlq_record is not None
    assert out.dlq_record.error_code == "INVALID_JSON"


def test_out_of_range_warning_vs_quarantine(tmp_path: Path) -> None:
    payload = {
        "device_id": "sensor-hvac-001",
        "timestamp": "2026-12-12T08:00:00Z",
        "temperature_c": 260.0,
        "humidity_pct": 40.0,
    }

    warn_engine = _build_engine(tmp_path / "warn", quarantine_out_of_range=False)
    res_warn = warn_engine.process_message(_msg(payload))
    assert res_warn.success is True
    assert res_warn.record is not None
    assert res_warn.record.dq_status == DQStatus.WARNING.value
    assert "TEMP_OUT_OF_RANGE" in res_warn.record.dq_flags

    strict_engine = _build_engine(tmp_path / "strict", quarantine_out_of_range=True)
    res_strict = strict_engine.process_message(_msg(payload))
    assert res_strict.success is False
    assert res_strict.dlq_record is not None
    assert res_strict.dlq_record.error_code == "DATA_QUALITY_RANGE_VIOLATION"
