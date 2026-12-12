"""Tests for monitoring metrics and alerting thresholds."""

from __future__ import annotations

import json
from pathlib import Path

from prometheus_client import CollectorRegistry

from pipeline.models import AlertSeverity, BatchReport, DriftEvent, DriftType
from pipeline.monitoring.alerts import AlertManager
from pipeline.monitoring.metrics import PipelineMetrics
from pipeline.storage.lakehouse import LakehouseSink


def test_alert_manager_thresholds_and_deduplication(tmp_path: Path) -> None:
    reg = CollectorRegistry(auto_describe=True)
    metrics = PipelineMetrics(registry=reg)
    sink = LakehouseSink(tmp_path / "lh", tmp_path / "wh.db")
    alerts_path = tmp_path / "alerts.jsonl"

    mgr = AlertManager(
        alerts_log_path=alerts_path,
        dq_failure_rate_threshold=0.10,
        sink=sink,
        metrics=metrics,
    )

    # Evolution alert deduplicates per schema version
    a1 = mgr.notify_schema_evolution(4, {"vibration_rms": "number"})
    a2 = mgr.notify_schema_evolution(4, {"vibration_rms": "number"})
    assert a1 is not None and a1.severity == AlertSeverity.INFO
    assert a2 is None

    # High DLQ rate triggers CRITICAL alert
    report = BatchReport(
        batch_id="b-1",
        total_consumed=10,
        valid_count=7,
        warning_count=1,
        dlq_count=2,  # 20% > 10%
        duplicate_skipped_count=0,
        drift_record_count=3,
        schema_versions_seen=[3, 4],
        duration_ms=12.5,
    )
    batch_alerts = mgr.evaluate_batch(report)
    severities = {a.severity for a in batch_alerts}
    assert AlertSeverity.CRITICAL in severities
    assert AlertSeverity.WARNING in severities

    # Incompatibility alert
    inc = mgr.notify_schema_incompatibility(
        topic="iot.telemetry.raw",
        partition=1,
        offset=42,
        reason="Incompatible type for temperature_c",
        drift_events=[
            DriftEvent(
                drift_type=DriftType.INCOMPATIBLE,
                field_name="temperature_c",
                details="bad",
                compatible=False,
            )
        ],
    )
    assert inc.severity == AlertSeverity.CRITICAL

    # Persisted to both JSONL and SQLite
    lines = alerts_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 4
    parsed = json.loads(lines[-1])
    assert parsed["category"] == "SCHEMA_INCOMPATIBILITY"
    db_alerts = sink.query("SELECT * FROM pipeline_alerts")
    assert len(db_alerts) == 4
