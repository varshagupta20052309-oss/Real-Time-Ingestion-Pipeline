"""Command-line interface for running, simulating, and inspecting the IoT pipeline."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from pipeline.config import PipelineConfig
from pipeline.monitoring.logging_setup import configure_logging
from pipeline.runner import StreamingPipelineRunner
from pipeline.schema.registry import SchemaRegistry
from pipeline.simulator.iot_simulator import IoTTelemetrySimulator
from pipeline.storage.lakehouse import LakehouseSink
from pipeline.streaming.factory import create_producer


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=2, default=str))


def cmd_simulate(cfg: PipelineConfig, count: int, delay: float, include_faults: bool) -> int:
    producer = create_producer(cfg.broker)
    sim = IoTTelemetrySimulator()
    events = sim.generate_mixed_stream(total_events=count, include_faults=include_faults)
    published = sim.publish_events(producer, cfg.broker.topic, events, delay_seconds=delay)
    producer.close()
    print(f"Published {published} simulated IoT messages to topic '{cfg.broker.topic}' (backend={cfg.broker.backend}).")
    return 0


def cmd_consume(cfg: PipelineConfig, once: bool) -> int:
    runner = StreamingPipelineRunner(cfg)
    try:
        if once:
            reports = runner.run_until_idle(max_idle_polls=2)
            _print_json(
                {
                    "batches_processed": len(reports),
                    "total_consumed": sum(r.total_consumed for r in reports),
                    "valid_count": sum(r.valid_count for r in reports),
                    "warning_count": sum(r.warning_count for r in reports),
                    "dlq_count": sum(r.dlq_count for r in reports),
                    "duplicates_skipped": sum(r.duplicate_skipped_count for r in reports),
                    "drift_records": sum(r.drift_record_count for r in reports),
                }
            )
        else:
            runner.run_forever()
    finally:
        runner.close()
    return 0


def cmd_run_demo(cfg: PipelineConfig, count: int) -> int:
    """Publish a multi-firmware IoT stream with faults, ingest it, and print analytical summary."""
    cmd_simulate(cfg, count=count, delay=0.0, include_faults=True)
    runner = StreamingPipelineRunner(cfg)
    try:
        reports = runner.run_until_idle(max_idle_polls=1)
        sink = runner.sink
        schemas = runner.registry.list_schemas(cfg.schema_registry.subject)
        drift_history = runner.registry.get_drift_history(limit=20)
        summary = {
            "pipeline_execution": {
                "batches_processed": len(reports),
                "total_consumed": sum(r.total_consumed for r in reports),
                "valid_count": sum(r.valid_count for r in reports),
                "warning_count": sum(r.warning_count for r in reports),
                "dlq_count": sum(r.dlq_count for r in reports),
                "duplicates_skipped": sum(r.duplicate_skipped_count for r in reports),
                "drift_records": sum(r.drift_record_count for r in reports),
            },
            "schema_versions": [
                {"version": s.version, "description": s.description, "properties": sorted(s.property_types().keys())}
                for s in schemas
            ],
            "silver_table_columns": sink.get_silver_columns(),
            "schema_distribution_view": sink.query("SELECT * FROM v_schema_version_distribution"),
            "hourly_facility_metrics_view": sink.query("SELECT * FROM v_hourly_facility_metrics"),
            "dlq_summary": sink.query(
                "SELECT error_code, COUNT(*) AS count FROM dlq_events GROUP BY error_code"
            ),
            "alerts_emitted": sink.query(
                "SELECT severity, category, title, message FROM pipeline_alerts ORDER BY created_at DESC LIMIT 10"
            ),
            "recent_drift_events_sample": drift_history[:8],
        }
        _print_json(summary)
    finally:
        runner.close()
    return 0


def cmd_inspect_schemas(cfg: PipelineConfig) -> int:
    registry = SchemaRegistry(
        db_path=cfg.schema_registry.registry_db_path,
        initial_schemas_dir=cfg.schema_registry.initial_schemas_dir,
        default_compatibility=cfg.schema_registry.compatibility_mode,
    )
    schemas = registry.list_schemas(cfg.schema_registry.subject)
    _print_json(
        [
            {
                "subject": s.subject,
                "version": s.version,
                "compatibility_mode": s.compatibility_mode,
                "fingerprint": s.fingerprint,
                "description": s.description,
                "properties": sorted(s.property_types().keys()),
            }
            for s in schemas
        ]
    )
    return 0


def cmd_query(cfg: PipelineConfig, sql: str) -> int:
    sink = LakehouseSink(
        lakehouse_dir=cfg.storage.lakehouse_dir,
        warehouse_db_path=cfg.storage.warehouse_db_path,
    )
    rows = sink.query(sql)
    _print_json(rows)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="iot-pipeline",
        description="Real-Time IoT Ingestion Pipeline with Schema Drift Handling",
    )
    parser.add_argument(
        "--config",
        default="config/pipeline.yaml",
        help="Path to pipeline YAML config file",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("run-demo", help="Simulate firmware evolution + ingest + print analytics summary")
    p_demo.add_argument("--count", type=int, default=40, help="Number of valid events to simulate")

    p_sim = sub.add_parser("simulate", help="Publish simulated IoT telemetry messages to the broker")
    p_sim.add_argument("--count", type=int, default=40)
    p_sim.add_argument("--delay", type=float, default=0.0)
    p_sim.add_argument("--no-faults", action="store_true")

    p_con = sub.add_parser("consume", help="Run the streaming consumer pipeline")
    p_con.add_argument("--once", action="store_true", help="Drain current backlog and exit")

    sub.add_parser("inspect-schemas", help="List registered schema versions")

    p_q = sub.add_parser("query", help="Execute a SQL query against the Silver/Gold warehouse")
    p_q.add_argument("sql", help="SQL query string")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    cfg = PipelineConfig.from_yaml(Path(args.config))
    configure_logging(level=cfg.monitoring.log_level, json_logs=cfg.monitoring.json_logs)

    if args.command == "run-demo":
        return cmd_run_demo(cfg, count=args.count)
    if args.command == "simulate":
        return cmd_simulate(cfg, count=args.count, delay=args.delay, include_faults=not args.no_faults)
    if args.command == "consume":
        return cmd_consume(cfg, once=args.once)
    if args.command == "inspect-schemas":
        return cmd_inspect_schemas(cfg)
    if args.command == "query":
        return cmd_query(cfg, sql=args.sql)
    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())
