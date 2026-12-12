"""Configuration dataclasses and YAML/environment loader."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass
class KafkaConfig:
    bootstrap_servers: str = "localhost:9092"
    auto_offset_reset: str = "earliest"
    session_timeout_ms: int = 10000


@dataclass
class BrokerConfig:
    backend: str = "wal"  # "wal" or "kafka"
    topic: str = "iot.telemetry.raw"
    dlq_topic: str = "iot.telemetry.dlq"
    consumer_group: str = "iot-lakehouse-ingestor"
    partitions: int = 4
    wal_dir: str = "data/broker"
    kafka: KafkaConfig = field(default_factory=KafkaConfig)


@dataclass
class SchemaRegistryConfig:
    subject: str = "iot.telemetry"
    compatibility_mode: str = "BACKWARD"
    allow_auto_evolution: bool = True
    registry_db_path: str = "data/schema_registry/registry.db"
    initial_schemas_dir: str = "config/schemas"


@dataclass
class TransformConfig:
    devices_file: str = "config/devices.json"
    quarantine_out_of_range: bool = False
    strict_type_coercion: bool = False


@dataclass
class StorageConfig:
    lakehouse_dir: str = "data/lakehouse"
    warehouse_db_path: str = "data/warehouse/iot_analytics.db"
    enable_online_ddl: bool = True
    compress_bronze: bool = True


@dataclass
class MonitoringConfig:
    log_level: str = "INFO"
    json_logs: bool = True
    alerts_log_path: str = "data/monitoring/alerts.jsonl"
    dq_failure_rate_alert_threshold: float = 0.10
    metrics_port: int = 0


@dataclass
class PipelineConfig:
    name: str = "iot-telemetry-ingestion"
    batch_size: int = 25
    batch_timeout_seconds: float = 1.0
    max_retries: int = 3
    retry_backoff_seconds: float = 0.1
    broker: BrokerConfig = field(default_factory=BrokerConfig)
    schema_registry: SchemaRegistryConfig = field(default_factory=SchemaRegistryConfig)
    transform: TransformConfig = field(default_factory=TransformConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    monitoring: MonitoringConfig = field(default_factory=MonitoringConfig)

    @classmethod
    def from_yaml(cls, path: str | Path) -> "PipelineConfig":
        """Load pipeline configuration from a YAML file with optional env overrides."""
        raw: dict[str, Any] = {}
        config_path = Path(path)
        if config_path.exists():
            with config_path.open("r", encoding="utf-8") as fh:
                raw = yaml.safe_load(fh) or {}

        p = raw.get("pipeline", {})
        b = raw.get("broker", {})
        k = b.get("kafka", {})
        sr = raw.get("schema_registry", {})
        tr = raw.get("transform", {})
        st = raw.get("storage", {})
        mon = raw.get("monitoring", {})

        kafka_cfg = KafkaConfig(
            bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                k.get("bootstrap_servers", "localhost:9092"),
            ),
            auto_offset_reset=k.get("auto_offset_reset", "earliest"),
            session_timeout_ms=int(k.get("session_timeout_ms", 10000)),
        )

        broker_cfg = BrokerConfig(
            backend=os.getenv("PIPELINE_BROKER_BACKEND", b.get("backend", "wal")),
            topic=os.getenv("PIPELINE_TOPIC", b.get("topic", "iot.telemetry.raw")),
            dlq_topic=os.getenv("PIPELINE_DLQ_TOPIC", b.get("dlq_topic", "iot.telemetry.dlq")),
            consumer_group=b.get("consumer_group", "iot-lakehouse-ingestor"),
            partitions=int(b.get("partitions", 4)),
            wal_dir=b.get("wal_dir", "data/broker"),
            kafka=kafka_cfg,
        )

        sr_cfg = SchemaRegistryConfig(
            subject=sr.get("subject", "iot.telemetry"),
            compatibility_mode=sr.get("compatibility_mode", "BACKWARD"),
            allow_auto_evolution=bool(sr.get("allow_auto_evolution", True)),
            registry_db_path=sr.get("registry_db_path", "data/schema_registry/registry.db"),
            initial_schemas_dir=sr.get("initial_schemas_dir", "config/schemas"),
        )

        tr_cfg = TransformConfig(
            devices_file=tr.get("devices_file", "config/devices.json"),
            quarantine_out_of_range=bool(tr.get("quarantine_out_of_range", False)),
            strict_type_coercion=bool(tr.get("strict_type_coercion", False)),
        )

        st_cfg = StorageConfig(
            lakehouse_dir=st.get("lakehouse_dir", "data/lakehouse"),
            warehouse_db_path=st.get("warehouse_db_path", "data/warehouse/iot_analytics.db"),
            enable_online_ddl=bool(st.get("enable_online_ddl", True)),
            compress_bronze=bool(st.get("compress_bronze", True)),
        )

        mon_cfg = MonitoringConfig(
            log_level=os.getenv("PIPELINE_LOG_LEVEL", mon.get("log_level", "INFO")),
            json_logs=bool(mon.get("json_logs", True)),
            alerts_log_path=mon.get("alerts_log_path", "data/monitoring/alerts.jsonl"),
            dq_failure_rate_alert_threshold=float(
                mon.get("dq_failure_rate_alert_threshold", 0.10)
            ),
            metrics_port=int(mon.get("metrics_port", 0)),
        )

        return cls(
            name=p.get("name", "iot-telemetry-ingestion"),
            batch_size=int(p.get("batch_size", 25)),
            batch_timeout_seconds=float(p.get("batch_timeout_seconds", 1.0)),
            max_retries=int(p.get("max_retries", 3)),
            retry_backoff_seconds=float(p.get("retry_backoff_seconds", 0.1)),
            broker=broker_cfg,
            schema_registry=sr_cfg,
            transform=tr_cfg,
            storage=st_cfg,
            monitoring=mon_cfg,
        )
