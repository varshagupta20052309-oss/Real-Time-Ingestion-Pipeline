"""End-to-end integration tests for the full streaming pipeline with schema drift."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from prometheus_client import CollectorRegistry

from pipeline.config import (
    BrokerConfig,
    MonitoringConfig,
    PipelineConfig,
    SchemaRegistryConfig,
    StorageConfig,
    TransformConfig,
)
from pipeline.monitoring.metrics import PipelineMetrics
from pipeline.runner import StreamingPipelineRunner
from pipeline.simulator.iot_simulator import IoTTelemetrySimulator
from pipeline.streaming.wal_broker import (
    WALStreamingConsumer,
    WALStreamingProducer,
    WALTopicBroker,
)


def _make_config(tmp_path: Path, batch_size: int = 12) -> PipelineConfig:
    repo_root = Path(__file__).resolve().parents[1]
    return PipelineConfig(
        name="test-pipeline",
        batch_size=batch_size,
        batch_timeout_seconds=0.05,
        max_retries=3,
        retry_backoff_seconds=0.01,
        broker=BrokerConfig(
            backend="wal",
            topic="iot.telemetry.raw",
            dlq_topic="iot.telemetry.dlq",
            consumer_group="test-group",
            partitions=4,
            wal_dir=str(tmp_path / "broker"),
        ),
        schema_registry=SchemaRegistryConfig(
            subject="iot.telemetry",
            compatibility_mode="BACKWARD",
            allow_auto_evolution=True,
            registry_db_path=str(tmp_path / "registry.db"),
            initial_schemas_dir=str(repo_root / "config" / "schemas"),
        ),
        transform=TransformConfig(
            devices_file=str(repo_root / "config" / "devices.json"),
            quarantine_out_of_range=False,
        ),
        storage=StorageConfig(
            lakehouse_dir=str(tmp_path / "lakehouse"),
            warehouse_db_path=str(tmp_path / "warehouse.db"),
            enable_online_ddl=True,
            compress_bronze=True,
        ),
        monitoring=MonitoringConfig(
            log_level="WARNING",
            json_logs=False,
            alerts_log_path=str(tmp_path / "alerts.jsonl"),
            dq_failure_rate_alert_threshold=0.05,
        ),
    )


def test_end_to_end_firmware_evolution_faults_and_deduplication(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, batch_size=15)
    broker = WALTopicBroker(cfg.broker.wal_dir, num_partitions=cfg.broker.partitions)
    producer = WALStreamingProducer(broker)

    sim = IoTTelemetrySimulator(seed=123)
    events = sim.generate_mixed_stream(total_events=40, include_faults=True)
    # 40 valid (v1..v4) + 3 hard faults + 1 range warning + 1 duplicate replay = 45 messages
    assert len(events) == 45
    sim.publish_events(producer, cfg.broker.topic, events)

    metrics = PipelineMetrics(registry=CollectorRegistry(auto_describe=True))
    runner = StreamingPipelineRunner(cfg, metrics=metrics)
    try:
        reports = runner.run_until_idle(max_idle_polls=1)
        assert sum(r.total_consumed for r in reports) == 45
        assert sum(r.dlq_count for r in reports) == 3
        assert sum(r.warning_count for r in reports) == 1
        assert sum(r.duplicate_skipped_count for r in reports) == 1

        # Verify warehouse counts (40 unique valid + 1 warning = 41 unique rows)
        rows = runner.sink.query("SELECT COUNT(*) AS c FROM telemetry_silver")
        assert rows[0]["c"] == 41

        # Verify schema auto-evolved from v3 to v4 for firmware v4 unknown fields
        schemas = runner.registry.list_schemas("iot.telemetry")
        assert max(s.version for s in schemas) == 4
        silver_cols = runner.sink.get_silver_columns()
        assert "vibration_rms" in silver_cols
        assert "air_quality_index" in silver_cols
        assert "calibration_offset" in silver_cols

        # Verify DLQ streaming topic actually received all 3 failed messages
        dlq_consumer = WALStreamingConsumer(broker, group_id="dlq-verifier")
        dlq_consumer.subscribe([cfg.broker.dlq_topic])
        dlq_msgs = dlq_consumer.poll_batch(max_records=20, timeout_seconds=0.05)
        assert len(dlq_msgs) == 3

        # Verify zero uncommitted consumer lag remains
        assert runner.consumer.get_lag() == 0

        # Verify Gold views are populated
        facility_metrics = runner.sink.query("SELECT * FROM v_hourly_facility_metrics")
        assert len(facility_metrics) >= 3
        schema_dist = runner.sink.query("SELECT * FROM v_schema_version_distribution")
        assert len(schema_dist) >= 2
    finally:
        runner.close()


def test_sink_retry_recovers_from_transient_failure(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, batch_size=10)
    broker = WALTopicBroker(cfg.broker.wal_dir, num_partitions=cfg.broker.partitions)
    producer = WALStreamingProducer(broker)
    sim = IoTTelemetrySimulator(seed=7)
    events = sim.generate_mixed_stream(total_events=4, include_faults=False)
    sim.publish_events(producer, cfg.broker.topic, events)

    metrics = PipelineMetrics(registry=CollectorRegistry(auto_describe=True))
    runner = StreamingPipelineRunner(cfg, metrics=metrics)

    original_write = runner.sink.write_batch
    call_count = {"n": 0}

    def flaky_write(*args, **kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise OSError("Simulated transient disk lock")
        return original_write(*args, **kwargs)

    try:
        with patch.object(runner.sink, "write_batch", side_effect=flaky_write):
            reports = runner.run_until_idle(max_idle_polls=1)
        assert call_count["n"] == 2
        assert sum(r.total_consumed for r in reports) == 4
        assert runner.consumer.get_lag() == 0
        rows = runner.sink.query("SELECT COUNT(*) AS c FROM telemetry_silver")
        assert rows[0]["c"] == 4
    finally:
        runner.close()
