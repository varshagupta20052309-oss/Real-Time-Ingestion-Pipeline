# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

A complete, production-structured **Real-Time Data Ingestion and Transformation Pipeline** for IoT telemetry that ingests streaming JSON messages, handles firmware schema drift without downtime, normalizes and enriches payloads, and persists analytics-ready data in a Medallion Lakehouse & SQLite Analytical Warehouse.

## Architecture

```
IoT Devices (FW v1..v4)
        │
        ▼
Streaming Broker (Apache Kafka via confluent-kafka OR Durable Partitioned WAL Broker)
        │  [partitioned by device_id, manual offset commit after sink flush]
        ▼
Schema Drift & Registry Layer
  ├── Versioned Schema Registry (SQLite-backed, BACKWARD/FORWARD/FULL compatibility)
  └── Drift Detector (added, removed, renamed, unit-converted, type-changed, incompatible)
        │
        ├──[Incompatible / Malformed]──► Dead Letter Queue (DLQ Topic + dlq_events table + CRITICAL Alert)
        ▼
Transformation & Enrichment Engine
  ├── Field Normalizer (snake_case, nested flattening, alias resolution, F→C / mV→V conversion)
  ├── Validator & Caster (UTC timestamps, numeric coercion, physical bounds checks)
  └── Device Enrichment (facility, zone, device_type, heat_index_c, battery_health, event_id)
        │
        ▼
Medallion Lakehouse & Analytical Warehouse
  ├── Bronze Layer (gzip-compressed raw JSONL partitioned by event_date)
  ├── Silver Layer (partitioned JSONL + SQLite telemetry_silver with online ALTER TABLE DDL)
  ├── Lakehouse Transaction Log (_lakehouse_log/*.json)
  └── Gold Analytical Views (v_hourly_facility_metrics, v_device_latest_status, v_schema_version_distribution)
```

## Key Features

- **Streaming Reliability:** Manual offset commits only after micro-batch sink persistence, deterministic `device_id` partitioning, idempotent `event_id` deduplication on replay, bounded retries with exponential backoff, and DLQ routing.
- **Schema Drift Handling:**
  - **Added Fields:** Detected dynamically, auto-evolved into a new backward-compatible schema version (`v4`, `v5`, ...), added via online `ALTER TABLE ADD COLUMN` in Silver warehouse, and stored in `extra_attributes`.
  - **Removed Fields:** Optional omitted fields safely default to `NULL` or schema defaults; missing required fields fail cleanly to DLQ.
  - **Renamed Fields:** Resolved via versioned alias mappings, `camelCase`/`snake_case` normalization, and nested path flattening (`readings.tempF`, `telemetry.vibrationRms`).
  - **Changed Types & Units:** Safe coercion (`"23.5"` → `23.5`, epoch `s`/`ms` → UTC ISO-8601, `1`/`true` → `"OK"`, `tempF` → `temperature_c`, `battery_mv` → `battery_voltage_v`), while uncoercible values route to DLQ.
- **Monitoring & Data Quality:** Structured JSON logs, Prometheus metrics (`PipelineMetrics`), batch DQ failure-rate alerts, schema evolution/incompatibility alerts (`alerts.jsonl` + `pipeline_alerts` table).

## Quick Start

### Run the End-to-End Firmware Drift Demo

```bash
PYTHONPATH=src python3 -m pipeline.cli run-demo --count 40
```

### Run Producer & Consumer Separately

```bash
# Terminal 1: Publish simulated IoT firmware v1-v4 + fault events
PYTHONPATH=src python3 -m pipeline.cli simulate --count 40

# Terminal 2: Consume, transform, evolve schema, and load lakehouse
PYTHONPATH=src python3 -m pipeline.cli consume --once

# Inspect evolved schemas & query Gold views
PYTHONPATH=src python3 -m pipeline.cli inspect-schemas
PYTHONPATH=src python3 -m pipeline.cli query "SELECT * FROM v_hourly_facility_metrics"
```

### Run with Apache Kafka (Docker Compose)

```bash
docker-compose up --build
```

### Run Tests

```bash
PYTHONPATH=src pytest -v
```
