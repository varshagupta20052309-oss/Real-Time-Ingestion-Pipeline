"""Medallion Lakehouse & SQLite Analytical Warehouse with Online DDL Schema Evolution."""

from __future__ import annotations

import gzip
import json
import re
import sqlite3
import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pipeline.models import Alert, BatchReport, DeadLetterRecord, StreamMessage, TransformedRecord

_SAFE_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,62}$")

_BASE_SILVER_COLUMNS = [
    "event_id",
    "device_id",
    "event_timestamp",
    "event_date",
    "event_hour",
    "ingest_timestamp",
    "processing_latency_ms",
    "firmware_version",
    "schema_version",
    "temperature_c",
    "humidity_pct",
    "battery_pct",
    "battery_voltage_v",
    "battery_health",
    "signal_rssi",
    "pressure_hpa",
    "co2_ppm",
    "heat_index_c",
    "status",
    "device_type",
    "facility",
    "zone",
    "dq_status",
    "dq_flags_json",
    "drift_detected",
    "drift_summary_json",
    "extra_attributes_json",
    "source_topic",
    "source_partition",
    "source_offset",
]


@dataclass
class SinkWriteResult:
    batch_id: str
    records_inserted: int
    duplicates_skipped: int
    evolved_columns: list[str] = field(default_factory=list)
    bronze_paths: list[str] = field(default_factory=list)
    silver_paths: list[str] = field(default_factory=list)


def _infer_sql_type(value: Any) -> str:
    if isinstance(value, bool):
        return "INTEGER"
    if isinstance(value, int):
        return "INTEGER"
    if isinstance(value, float):
        return "REAL"
    return "TEXT"


def _serialize_extra_value(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, str)):
        return value
    if isinstance(value, bool):
        return 1 if value else 0
    return json.dumps(value)


class LakehouseSink:
    """Writes micro-batches to Bronze/Silver Lakehouse partitions and SQLite analytical tables."""

    def __init__(
        self,
        lakehouse_dir: str | Path,
        warehouse_db_path: str | Path,
        enable_online_ddl: bool = True,
        compress_bronze: bool = True,
    ) -> None:
        self.lakehouse_dir = Path(lakehouse_dir)
        self.warehouse_db_path = Path(warehouse_db_path)
        self.enable_online_ddl = enable_online_ddl
        self.compress_bronze = compress_bronze
        self._lock = threading.RLock()

        self.bronze_dir = self.lakehouse_dir / "bronze"
        self.silver_dir = self.lakehouse_dir / "silver"
        self.log_dir = self.lakehouse_dir / "_lakehouse_log"
        for d in (self.bronze_dir, self.silver_dir, self.log_dir, self.warehouse_db_path.parent):
            d.mkdir(parents=True, exist_ok=True)

        self._init_warehouse()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.warehouse_db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_warehouse(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS telemetry_silver (
                    event_id TEXT PRIMARY KEY,
                    device_id TEXT NOT NULL,
                    event_timestamp TEXT NOT NULL,
                    event_date TEXT NOT NULL,
                    event_hour INTEGER NOT NULL,
                    ingest_timestamp TEXT NOT NULL,
                    processing_latency_ms REAL NOT NULL,
                    firmware_version TEXT NOT NULL,
                    schema_version INTEGER NOT NULL,
                    temperature_c REAL,
                    humidity_pct REAL,
                    battery_pct REAL,
                    battery_voltage_v REAL,
                    battery_health TEXT,
                    signal_rssi INTEGER,
                    pressure_hpa REAL,
                    co2_ppm REAL,
                    heat_index_c REAL,
                    status TEXT NOT NULL,
                    device_type TEXT NOT NULL,
                    facility TEXT NOT NULL,
                    zone TEXT NOT NULL,
                    dq_status TEXT NOT NULL,
                    dq_flags_json TEXT NOT NULL,
                    drift_detected INTEGER NOT NULL,
                    drift_summary_json TEXT NOT NULL,
                    extra_attributes_json TEXT NOT NULL,
                    source_topic TEXT NOT NULL,
                    source_partition INTEGER NOT NULL,
                    source_offset INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_telemetry_device_ts
                    ON telemetry_silver (device_id, event_timestamp);
                CREATE INDEX IF NOT EXISTS idx_telemetry_date_facility
                    ON telemetry_silver (event_date, facility);
                CREATE INDEX IF NOT EXISTS idx_telemetry_schema_ver
                    ON telemetry_silver (schema_version);

                CREATE TABLE IF NOT EXISTS dlq_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT NOT NULL,
                    partition INTEGER NOT NULL,
                    offset INTEGER NOT NULL,
                    key TEXT,
                    raw_payload TEXT NOT NULL,
                    error_code TEXT NOT NULL,
                    error_message TEXT NOT NULL,
                    drift_events_json TEXT NOT NULL,
                    failed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS pipeline_batches (
                    batch_id TEXT PRIMARY KEY,
                    total_consumed INTEGER NOT NULL,
                    valid_count INTEGER NOT NULL,
                    warning_count INTEGER NOT NULL,
                    dlq_count INTEGER NOT NULL,
                    duplicate_skipped_count INTEGER NOT NULL,
                    drift_record_count INTEGER NOT NULL,
                    schema_versions_json TEXT NOT NULL,
                    duration_ms REAL NOT NULL,
                    committed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS pipeline_alerts (
                    alert_id TEXT PRIMARY KEY,
                    severity TEXT NOT NULL,
                    category TEXT NOT NULL,
                    title TEXT NOT NULL,
                    message TEXT NOT NULL,
                    metadata_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE VIEW IF NOT EXISTS v_hourly_facility_metrics AS
                SELECT
                    event_date,
                    event_hour,
                    facility,
                    device_type,
                    COUNT(*) AS reading_count,
                    ROUND(AVG(temperature_c), 2) AS avg_temperature_c,
                    ROUND(MIN(temperature_c), 2) AS min_temperature_c,
                    ROUND(MAX(temperature_c), 2) AS max_temperature_c,
                    ROUND(AVG(humidity_pct), 2) AS avg_humidity_pct,
                    ROUND(AVG(pressure_hpa), 2) AS avg_pressure_hpa,
                    ROUND(AVG(co2_ppm), 2) AS avg_co2_ppm,
                    SUM(CASE WHEN dq_status = 'WARNING' THEN 1 ELSE 0 END) AS warning_count,
                    SUM(CASE WHEN drift_detected = 1 THEN 1 ELSE 0 END) AS drift_count
                FROM telemetry_silver
                GROUP BY event_date, event_hour, facility, device_type;

                CREATE VIEW IF NOT EXISTS v_device_latest_status AS
                SELECT t.*
                FROM telemetry_silver t
                INNER JOIN (
                    SELECT device_id, MAX(event_timestamp) AS max_ts
                    FROM telemetry_silver
                    GROUP BY device_id
                ) latest
                ON t.device_id = latest.device_id AND t.event_timestamp = latest.max_ts;

                CREATE VIEW IF NOT EXISTS v_schema_version_distribution AS
                SELECT
                    schema_version,
                    COUNT(*) AS record_count,
                    SUM(CASE WHEN drift_detected = 1 THEN 1 ELSE 0 END) AS drift_records,
                    MIN(event_timestamp) AS first_seen,
                    MAX(event_timestamp) AS last_seen
                FROM telemetry_silver
                GROUP BY schema_version
                ORDER BY schema_version ASC;

                CREATE VIEW IF NOT EXISTS v_data_quality_summary AS
                SELECT
                    dq_status,
                    COUNT(*) AS record_count
                FROM telemetry_silver
                GROUP BY dq_status;
                """
            )

    def get_silver_columns(self) -> list[str]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("PRAGMA table_info(telemetry_silver)").fetchall()
            return [r["name"] for r in rows]

    def _ensure_evolved_columns(
        self, conn: sqlite3.Connection, records: list[TransformedRecord]
    ) -> list[str]:
        if not self.enable_online_ddl:
            return []
        existing = {
            r["name"] for r in conn.execute("PRAGMA table_info(telemetry_silver)").fetchall()
        }
        candidates: dict[str, str] = {}
        for rec in records:
            for k, v in rec.extra_attributes.items():
                if k not in existing and k not in candidates and _SAFE_IDENTIFIER.match(k):
                    candidates[k] = _infer_sql_type(v)

        added: list[str] = []
        for col_name, col_type in candidates.items():
            conn.execute(f"ALTER TABLE telemetry_silver ADD COLUMN {col_name} {col_type}")
            added.append(col_name)
        return added

    def _write_bronze(self, batch_id: str, raw_messages: list[StreamMessage]) -> list[str]:
        if not raw_messages:
            return []
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        part_dir = self.bronze_dir / f"event_date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)

        ext = "jsonl.gz" if self.compress_bronze else "jsonl"
        out_path = part_dir / f"batch-{batch_id}.{ext}"

        lines = []
        for m in raw_messages:
            lines.append(
                json.dumps(
                    {
                        "topic": m.topic,
                        "partition": m.partition,
                        "offset": m.offset,
                        "key": m.key,
                        "timestamp_ms": m.timestamp_ms,
                        "headers": m.headers,
                        "raw_payload": m.decode_utf8(),
                    },
                    separators=(",", ":"),
                )
            )
        payload = ("\n".join(lines) + "\n").encode("utf-8")
        if self.compress_bronze:
            with gzip.open(out_path, "wb") as gz:
                gz.write(payload)
        else:
            out_path.write_bytes(payload)
        return [str(out_path)]

    def _write_silver_files(
        self, batch_id: str, records: list[TransformedRecord]
    ) -> list[str]:
        if not records:
            return []
        by_date: dict[str, list[TransformedRecord]] = {}
        for rec in records:
            by_date.setdefault(rec.event_date, []).append(rec)

        written_paths: list[str] = []
        for event_date, recs in by_date.items():
            part_dir = self.silver_dir / f"event_date={event_date}"
            part_dir.mkdir(parents=True, exist_ok=True)
            out_path = part_dir / f"batch-{batch_id}.jsonl"
            with out_path.open("w", encoding="utf-8") as fh:
                for rec in recs:
                    row_dict = asdict(rec)
                    # Flatten safe extra attributes into Silver record view too
                    for k, v in rec.extra_attributes.items():
                        if k not in row_dict:
                            row_dict[k] = v
                    fh.write(json.dumps(row_dict, separators=(",", ":")) + "\n")
            written_paths.append(str(out_path))
        return written_paths

    def _append_lakehouse_log(
        self,
        batch_id: str,
        result: SinkWriteResult,
        records: list[TransformedRecord],
    ) -> None:
        existing_logs = sorted(self.log_dir.glob("*.json"))
        next_seq = len(existing_logs) + 1
        log_file = self.log_dir / f"{next_seq:06d}-{batch_id}.json"
        entry = {
            "version": next_seq,
            "batch_id": batch_id,
            "committed_at": datetime.now(timezone.utc).isoformat(),
            "records_inserted": result.records_inserted,
            "duplicates_skipped": result.duplicates_skipped,
            "evolved_columns": result.evolved_columns,
            "schema_versions": sorted({r.schema_version for r in records}),
            "bronze_paths": result.bronze_paths,
            "silver_paths": result.silver_paths,
        }
        log_file.write_text(json.dumps(entry, indent=2), encoding="utf-8")

    def write_batch(
        self,
        batch_id: str,
        raw_messages: list[StreamMessage],
        records: list[TransformedRecord],
        dlq_records: list[DeadLetterRecord],
    ) -> SinkWriteResult:
        """Persist Bronze, Silver, DLQ, and Warehouse tables transactionally."""
        with self._lock:
            bronze_paths = self._write_bronze(batch_id, raw_messages)
            silver_paths = self._write_silver_files(batch_id, records)

            inserted = 0
            duplicates_skipped = 0
            evolved_cols: list[str] = []

            with self._connect() as conn:
                if records:
                    evolved_cols = self._ensure_evolved_columns(conn, records)
                    all_cols = list(_BASE_SILVER_COLUMNS)
                    extra_col_names = [
                        r["name"]
                        for r in conn.execute("PRAGMA table_info(telemetry_silver)").fetchall()
                        if r["name"] not in _BASE_SILVER_COLUMNS
                    ]
                    all_cols.extend(extra_col_names)

                    placeholders = ", ".join(["?"] * len(all_cols))
                    col_list_sql = ", ".join(all_cols)
                    sql = f"INSERT OR IGNORE INTO telemetry_silver ({col_list_sql}) VALUES ({placeholders})"

                    for rec in records:
                        base_vals = [
                            rec.event_id,
                            rec.device_id,
                            rec.event_timestamp,
                            rec.event_date,
                            rec.event_hour,
                            rec.ingest_timestamp,
                            rec.processing_latency_ms,
                            rec.firmware_version,
                            rec.schema_version,
                            rec.temperature_c,
                            rec.humidity_pct,
                            rec.battery_pct,
                            rec.battery_voltage_v,
                            rec.battery_health,
                            rec.signal_rssi,
                            rec.pressure_hpa,
                            rec.co2_ppm,
                            rec.heat_index_c,
                            rec.status,
                            rec.device_type,
                            rec.facility,
                            rec.zone,
                            rec.dq_status,
                            json.dumps(rec.dq_flags),
                            1 if rec.drift_detected else 0,
                            json.dumps(rec.drift_summary),
                            json.dumps(rec.extra_attributes),
                            rec.source_topic,
                            rec.source_partition,
                            rec.source_offset,
                        ]
                        extra_vals = [
                            _serialize_extra_value(rec.extra_attributes.get(c))
                            for c in extra_col_names
                        ]
                        cur = conn.execute(sql, base_vals + extra_vals)
                        if cur.rowcount > 0:
                            inserted += 1
                        else:
                            duplicates_skipped += 1

                for dlq in dlq_records:
                    conn.execute(
                        """
                        INSERT INTO dlq_events (
                            topic, partition, offset, key, raw_payload,
                            error_code, error_message, drift_events_json, failed_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            dlq.topic,
                            dlq.partition,
                            dlq.offset,
                            dlq.key,
                            dlq.raw_payload,
                            dlq.error_code,
                            dlq.error_message,
                            json.dumps(dlq.drift_events),
                            dlq.failed_at,
                        ),
                    )
                conn.commit()

            result = SinkWriteResult(
                batch_id=batch_id,
                records_inserted=inserted,
                duplicates_skipped=duplicates_skipped,
                evolved_columns=evolved_cols,
                bronze_paths=bronze_paths,
                silver_paths=silver_paths,
            )
            self._append_lakehouse_log(batch_id, result, records)
            return result

    def record_batch_report(self, report: BatchReport) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO pipeline_batches (
                    batch_id, total_consumed, valid_count, warning_count,
                    dlq_count, duplicate_skipped_count, drift_record_count,
                    schema_versions_json, duration_ms, committed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report.batch_id,
                    report.total_consumed,
                    report.valid_count,
                    report.warning_count,
                    report.dlq_count,
                    report.duplicate_skipped_count,
                    report.drift_record_count,
                    json.dumps(report.schema_versions_seen),
                    report.duration_ms,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            conn.commit()

    def record_alert(self, alert: Alert) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO pipeline_alerts (
                    alert_id, severity, category, title, message, metadata_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    alert.alert_id,
                    alert.severity.value,
                    alert.category,
                    alert.title,
                    alert.message,
                    json.dumps(alert.metadata),
                    alert.created_at,
                ),
            )
            conn.commit()

    def query(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]
