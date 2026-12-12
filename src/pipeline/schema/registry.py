"""SQLite-backed Versioned Schema Registry with compatibility enforcement."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, ValidationError


class SchemaCompatibilityError(Exception):
    """Raised when a schema update violates the configured compatibility mode."""


@dataclass
class SchemaDefinition:
    subject: str
    version: int
    json_schema: dict[str, Any]
    aliases: dict[str, list[str]] = field(default_factory=dict)
    compatibility_mode: str = "BACKWARD"
    description: str = ""
    fingerprint: str = ""
    created_at: str = ""

    def property_types(self) -> dict[str, set[str]]:
        props = self.json_schema.get("properties", {})
        result: dict[str, set[str]] = {}
        for name, spec in props.items():
            raw_type = spec.get("type", "string")
            if isinstance(raw_type, list):
                result[name] = {str(t) for t in raw_type}
            else:
                result[name] = {str(raw_type)}
        return result

    def required_fields(self) -> set[str]:
        return set(self.json_schema.get("required", []))

    def defaults(self) -> dict[str, Any]:
        props = self.json_schema.get("properties", {})
        return {
            name: spec["default"]
            for name, spec in props.items()
            if "default" in spec
        }


def _compute_fingerprint(json_schema: dict[str, Any]) -> str:
    canonical = json.dumps(json_schema, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _types_compatible(old_types: set[str], new_types: set[str], mode: str) -> bool:
    """Check if property JSON Schema types are compatible between versions."""
    old_non_null = old_types - {"null"}
    new_non_null = new_types - {"null"}
    if not old_non_null or not new_non_null:
        return True
    if old_non_null == new_non_null:
        return True

    # Widening integer -> number is backward compatible
    if mode in ("BACKWARD", "FULL") and old_non_null == {"integer"} and new_non_null == {"number"}:
        return True
    if mode in ("FORWARD", "FULL") and old_non_null == {"number"} and new_non_null == {"integer"}:
        return True
    return False


def check_compatibility(
    previous: SchemaDefinition,
    candidate_schema: dict[str, Any],
    mode: str = "BACKWARD",
) -> tuple[bool, list[str]]:
    """Validate schema evolution compatibility against the previous version."""
    mode = mode.upper()
    if mode == "NONE":
        return True, []

    reasons: list[str] = []
    old_props = previous.json_schema.get("properties", {})
    new_props = candidate_schema.get("properties", {})
    old_req = set(previous.json_schema.get("required", []))
    new_req = set(candidate_schema.get("required", []))

    # New required fields without default break BACKWARD compatibility
    if mode in ("BACKWARD", "FULL"):
        for req_field in new_req - old_req:
            spec = new_props.get(req_field, {})
            if "default" not in spec:
                reasons.append(
                    f"BACKWARD incompatibility: new required field '{req_field}' lacks a default value"
                )

    # Removing a required field breaks FORWARD compatibility
    if mode in ("FORWARD", "FULL"):
        for removed_req in old_req - new_req:
            reasons.append(
                f"FORWARD incompatibility: previously required field '{removed_req}' was removed from required"
            )
        for removed_field in set(old_props.keys()) - set(new_props.keys()):
            if removed_field in old_req:
                reasons.append(
                    f"FORWARD incompatibility: required field '{removed_field}' deleted"
                )

    # Type compatibility on shared properties
    for field_name in set(old_props.keys()) & set(new_props.keys()):
        old_t = old_props[field_name].get("type", "string")
        new_t = new_props[field_name].get("type", "string")
        old_set = set(old_t) if isinstance(old_t, list) else {str(old_t)}
        new_set = set(new_t) if isinstance(new_t, list) else {str(new_t)}
        if not _types_compatible(old_set, new_set, mode):
            reasons.append(
                f"{mode} incompatibility on field '{field_name}': type changed from {sorted(old_set)} to {sorted(new_set)}"
            )

    return len(reasons) == 0, reasons


class SchemaRegistry:
    """Versioned Schema Registry backed by SQLite."""

    def __init__(
        self,
        db_path: str | Path,
        initial_schemas_dir: str | Path | None = None,
        default_compatibility: str = "BACKWARD",
    ) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.default_compatibility = default_compatibility.upper()
        self._lock = threading.RLock()
        self._init_db()
        if initial_schemas_dir:
            self.seed_from_directory(initial_schemas_dir)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS schemas (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    subject TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    json_schema TEXT NOT NULL,
                    aliases TEXT NOT NULL DEFAULT '{}',
                    compatibility_mode TEXT NOT NULL DEFAULT 'BACKWARD',
                    description TEXT NOT NULL DEFAULT '',
                    fingerprint TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(subject, version)
                );

                CREATE TABLE IF NOT EXISTS schema_drift_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    subject TEXT NOT NULL,
                    schema_version INTEGER NOT NULL,
                    drift_type TEXT NOT NULL,
                    field_name TEXT NOT NULL,
                    source_field TEXT,
                    details TEXT NOT NULL,
                    compatible INTEGER NOT NULL,
                    observed_at TEXT NOT NULL
                );
                """
            )

    def seed_from_directory(self, schemas_dir: str | Path) -> None:
        sdir = Path(schemas_dir)
        if not sdir.exists():
            return
        files = sorted(sdir.glob("*.json"))
        loaded: list[dict[str, Any]] = []
        for fpath in files:
            with fpath.open("r", encoding="utf-8") as fh:
                loaded.append(json.load(fh))
        loaded.sort(key=lambda item: int(item["version"]))

        for item in loaded:
            subject = item["subject"]
            version = int(item["version"])
            if self.get_schema(subject, version) is None:
                self.register_schema(
                    subject=subject,
                    json_schema=item["json_schema"],
                    aliases=item.get("aliases", {}),
                    compatibility_mode=item.get("compatibility_mode", self.default_compatibility),
                    description=item.get("description", ""),
                    explicit_version=version,
                )

    def register_schema(
        self,
        subject: str,
        json_schema: dict[str, Any],
        aliases: dict[str, list[str]] | None = None,
        compatibility_mode: str | None = None,
        description: str = "",
        explicit_version: int | None = None,
    ) -> SchemaDefinition:
        mode = (compatibility_mode or self.default_compatibility).upper()
        with self._lock, self._connect() as conn:
            latest = self.get_latest_schema(subject)
            merged_aliases = dict(latest.aliases) if latest else {}
            if aliases:
                for canonical, alt_list in aliases.items():
                    existing = list(merged_aliases.get(canonical, []))
                    for alt in alt_list:
                        if alt not in existing:
                            existing.append(alt)
                    merged_aliases[canonical] = existing

            if latest is not None:
                ok, reasons = check_compatibility(latest, json_schema, mode=mode)
                if not ok:
                    raise SchemaCompatibilityError("; ".join(reasons))

            version = explicit_version if explicit_version is not None else (
                (latest.version + 1) if latest else 1
            )
            fingerprint = _compute_fingerprint(json_schema)
            created_at = datetime.now(timezone.utc).isoformat()

            conn.execute(
                """
                INSERT INTO schemas (
                    subject, version, json_schema, aliases,
                    compatibility_mode, description, fingerprint, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    subject,
                    version,
                    json.dumps(json_schema),
                    json.dumps(merged_aliases),
                    mode,
                    description,
                    fingerprint,
                    created_at,
                ),
            )
            conn.commit()

            return SchemaDefinition(
                subject=subject,
                version=version,
                json_schema=json_schema,
                aliases=merged_aliases,
                compatibility_mode=mode,
                description=description,
                fingerprint=fingerprint,
                created_at=created_at,
            )

    def evolve_with_new_fields(
        self,
        subject: str,
        new_fields: dict[str, str],
        description: str = "Auto-evolved schema due to firmware drift",
    ) -> SchemaDefinition:
        """Create a backward-compatible new schema version adding optional nullable fields."""
        with self._lock:
            latest = self.get_latest_schema(subject)
            if latest is None:
                raise RuntimeError(f"No base schema registered for subject '{subject}'")

            updated_schema = json.loads(json.dumps(latest.json_schema))
            props = updated_schema.setdefault("properties", {})
            actually_added: list[str] = []
            for fname, ftype in new_fields.items():
                if fname not in props:
                    allowed = [ftype, "null"] if ftype != "null" else ["string", "null"]
                    props[fname] = {"type": allowed, "default": None}
                    actually_added.append(fname)

            if not actually_added:
                return latest

            return self.register_schema(
                subject=subject,
                json_schema=updated_schema,
                aliases=latest.aliases,
                compatibility_mode=latest.compatibility_mode,
                description=f"{description}: added {actually_added}",
            )

    def get_schema(self, subject: str, version: int) -> SchemaDefinition | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM schemas WHERE subject = ? AND version = ?",
                (subject, version),
            ).fetchone()
            return self._row_to_def(row) if row else None

    def get_latest_schema(self, subject: str) -> SchemaDefinition | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM schemas WHERE subject = ? ORDER BY version DESC LIMIT 1",
                (subject,),
            ).fetchone()
            return self._row_to_def(row) if row else None

    def list_schemas(self, subject: str | None = None) -> list[SchemaDefinition]:
        with self._lock, self._connect() as conn:
            if subject:
                rows = conn.execute(
                    "SELECT * FROM schemas WHERE subject = ? ORDER BY version ASC",
                    (subject,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM schemas ORDER BY subject ASC, version ASC"
                ).fetchall()
            return [self._row_to_def(r) for r in rows]

    def get_all_aliases(self, subject: str) -> dict[str, str]:
        """Return reverse map: alias_name -> canonical_field_name."""
        latest = self.get_latest_schema(subject)
        if not latest:
            return {}
        reverse_map: dict[str, str] = {}
        for canonical, alts in latest.aliases.items():
            reverse_map[canonical] = canonical
            for alt in alts:
                reverse_map[alt] = canonical
        return reverse_map

    def validate_record(self, subject: str, version: int, record: dict[str, Any]) -> list[str]:
        schema_def = self.get_schema(subject, version)
        if schema_def is None:
            return [f"Unknown schema version {version} for subject {subject}"]
        validator = Draft202012Validator(schema_def.json_schema)
        errors = []
        for err in validator.iter_errors(record):
            path = ".".join(str(p) for p in err.path) or "<root>"
            errors.append(f"{path}: {err.message}")
        return errors

    def record_drift_event(
        self,
        subject: str,
        schema_version: int,
        drift_type: str,
        field_name: str,
        details: str,
        compatible: bool,
        source_field: str | None = None,
    ) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO schema_drift_history (
                    subject, schema_version, drift_type, field_name,
                    source_field, details, compatible, observed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    subject,
                    schema_version,
                    drift_type,
                    field_name,
                    source_field,
                    details,
                    1 if compatible else 0,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            conn.commit()

    def get_drift_history(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM schema_drift_history ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def _row_to_def(row: sqlite3.Row) -> SchemaDefinition:
        return SchemaDefinition(
            subject=row["subject"],
            version=int(row["version"]),
            json_schema=json.loads(row["json_schema"]),
            aliases=json.loads(row["aliases"]),
            compatibility_mode=row["compatibility_mode"],
            description=row["description"],
            fingerprint=row["fingerprint"],
            created_at=row["created_at"],
        )
