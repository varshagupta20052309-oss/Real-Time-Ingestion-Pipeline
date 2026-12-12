"""Tests for Medallion Lakehouse storage, online DDL evolution, and deduplication."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

from pipeline.models import StreamMessage, TransformedRecord
from pipeline.storage.lakehouse import LakehouseSink


def _sample_record(event_id: str, extra: dict | None = None) -> TransformedRecord:
    return TransformedRecord(
        event_id=event_id,
        device_id="sensor-vib-004",
        event_timestamp="2026-12-12T08:05:00+00:00",
        event_date="2026-12-12",
        event_hour=8,
        ingest_timestamp="2026-12-12T08:05:01+00:00",
        processing_latency_ms=1000.0,
        firmware_version="4.0.0",
        schema_version=4,
        temperature_c=52.3,
        humidity_pct=44.0,
        battery_pct=82.0,
        battery_health="GOOD",
        device_type="INDUSTRIAL_VIBRATION",
        facility="plant-south",
        zone="turbine-hall",
        extra_attributes=extra or {},
        source_topic="iot.telemetry.raw",
        source_partition=0,
        source_offset=1,
    )


def test_medallion_write_online_ddl_and_idempotency(tmp_path: Path) -> None:
    sink = LakehouseSink(
        lakehouse_dir=tmp_path / "lakehouse",
        warehouse_db_path=tmp_path / "warehouse.db",
        enable_online_ddl=True,
        compress_bronze=True,
    )

    raw_msg = StreamMessage(
        topic="iot.telemetry.raw",
        partition=0,
        offset=1,
        key="sensor-vib-004",
        raw_value=b'{"device_id":"sensor-vib-004","vibration_rms":1.23}',
        timestamp_ms=1700000000000,
    )
    rec1 = _sample_record("evt-001", extra={"vibration_rms": 1.23, "air_quality_index": 28})
    res1 = sink.write_batch("batch-1", [raw_msg], [rec1], [])

    assert res1.records_inserted == 1
    assert res1.duplicates_skipped == 0
    assert set(res1.evolved_columns) == {"vibration_rms", "air_quality_index"}

    # Verify Bronze gzipped file & Silver JSONL & Lakehouse log
    assert len(res1.bronze_paths) == 1
    with gzip.open(res1.bronze_paths[0], "rt", encoding="utf-8") as gz:
        bronze_line = json.loads(gz.readline())
        assert bronze_line["key"] == "sensor-vib-004"

    assert Path(res1.silver_paths[0]).exists()
    assert len(list((tmp_path / "lakehouse" / "_lakehouse_log").glob("*.json"))) == 1

    # Verify evolved columns exist and hold values in telemetry_silver
    rows = sink.query("SELECT event_id, vibration_rms, air_quality_index FROM telemetry_silver")
    assert len(rows) == 1
    assert rows[0]["vibration_rms"] == 1.23
    assert rows[0]["air_quality_index"] == 28

    # Replay same event_id -> idempotent skip
    res2 = sink.write_batch("batch-2", [raw_msg], [rec1], [])
    assert res2.records_inserted == 0
    assert res2.duplicates_skipped == 1

    # Verify Gold view
    hourly = sink.query("SELECT * FROM v_hourly_facility_metrics")
    assert len(hourly) == 1
    assert hourly[0]["reading_count"] == 1
    assert hourly[0]["facility"] == "plant-south"
