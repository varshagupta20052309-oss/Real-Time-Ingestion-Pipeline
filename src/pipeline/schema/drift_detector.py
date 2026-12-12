"""Schema drift detector comparing normalized incoming records against registered schemas."""

from __future__ import annotations

from typing import Any

from pipeline.models import DriftEvent, DriftType, SchemaAnalysisResult
from pipeline.schema.registry import SchemaCompatibilityError, SchemaDefinition, SchemaRegistry


def infer_json_type(value: Any) -> str:
    """Infer JSON Schema primitive type from a Python value."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return "string"


def _is_coercible_type(observed: Any, expected_types: set[str]) -> bool:
    """Determine if a raw value can be safely cast to one of the expected JSON Schema types."""
    if observed is None and "null" in expected_types:
        return True
    obs_type = infer_json_type(observed)
    if obs_type in expected_types:
        return True
    if obs_type == "integer" and "number" in expected_types:
        return True
    if "string" in expected_types and obs_type in {"integer", "number", "boolean"}:
        return True
    if "number" in expected_types or "integer" in expected_types:
        if isinstance(observed, str):
            cleaned = observed.strip().rstrip("CcFf%")
            try:
                float(cleaned)
                return True
            except ValueError:
                return False
    if "boolean" in expected_types and isinstance(observed, (int, str)):
        if isinstance(observed, int) and observed in (0, 1):
            return True
        if isinstance(observed, str) and observed.strip().lower() in {
            "true", "false", "1", "0", "yes", "no", "ok", "error"
        }:
            return True
    return False


class SchemaDriftDetector:
    """Detects added, removed, renamed, unit-converted, type-changed, and incompatible fields."""

    def __init__(
        self,
        registry: SchemaRegistry,
        subject: str = "iot.telemetry",
        allow_auto_evolution: bool = True,
    ) -> None:
        self.registry = registry
        self.subject = subject
        self.allow_auto_evolution = allow_auto_evolution

    def analyze(
        self,
        normalized_payload: dict[str, Any],
        rename_events: list[tuple[str, str]] | None = None,
        unit_events: list[tuple[str, str]] | None = None,
        declared_version: int | None = None,
    ) -> SchemaAnalysisResult:
        """Analyze normalized payload fields against the active schema."""
        target_schema: SchemaDefinition | None = None
        if declared_version is not None:
            target_schema = self.registry.get_schema(self.subject, declared_version)
        latest_schema = self.registry.get_latest_schema(self.subject)
        active_schema = target_schema or latest_schema
        if active_schema is None:
            raise RuntimeError(f"No schema registered for subject '{self.subject}'")

        reference_schema = latest_schema or active_schema
        prop_types = reference_schema.property_types()
        required_fields = reference_schema.required_fields()
        drift_events: list[DriftEvent] = []
        compatible = True
        incompatible_reason: str | None = None

        # 1. Renamed fields (detected during alias normalization)
        for src_field, canonical_field in rename_events or []:
            drift_events.append(
                DriftEvent(
                    drift_type=DriftType.RENAMED_FIELD,
                    field_name=canonical_field,
                    source_field=src_field,
                    details=f"Mapped renamed/aliased field '{src_field}' -> '{canonical_field}'",
                    compatible=True,
                )
            )

        # 2. Unit conversions
        for src_field, conversion_desc in unit_events or []:
            drift_events.append(
                DriftEvent(
                    drift_type=DriftType.UNIT_CONVERTED,
                    field_name=src_field,
                    details=conversion_desc,
                    compatible=True,
                )
            )

        # 3. Removed / missing fields compared to active schema
        for expected_field in sorted(prop_types.keys()):
            if expected_field not in normalized_payload:
                if expected_field in required_fields:
                    compatible = False
                    reason = f"Missing required field '{expected_field}'"
                    incompatible_reason = incompatible_reason or reason
                    drift_events.append(
                        DriftEvent(
                            drift_type=DriftType.INCOMPATIBLE,
                            field_name=expected_field,
                            details=reason,
                            compatible=False,
                        )
                    )
                else:
                    # Only log removed drift when field is absent from payload vs target schema
                    if expected_field in active_schema.property_types():
                        drift_events.append(
                            DriftEvent(
                                drift_type=DriftType.REMOVED_FIELD,
                                field_name=expected_field,
                                details=f"Optional field '{expected_field}' omitted; defaulting to schema default/NULL",
                                compatible=True,
                            )
                        )

        # 4. Type changes & newly added fields
        added_fields: dict[str, str] = {}
        for field_name, value in normalized_payload.items():
            if field_name.startswith("_"):
                continue
            obs_type = infer_json_type(value)

            if field_name not in prop_types:
                added_fields[field_name] = obs_type
                drift_events.append(
                    DriftEvent(
                        drift_type=DriftType.ADDED_FIELD,
                        field_name=field_name,
                        observed_type=obs_type,
                        details=f"New field '{field_name}' ({obs_type}) not in schema v{reference_schema.version}",
                        compatible=True,
                    )
                )
                continue

            expected_types = prop_types[field_name]
            if obs_type not in expected_types:
                # Special case: integer fits number
                if obs_type == "integer" and "number" in expected_types:
                    continue
                if _is_coercible_type(value, expected_types):
                    drift_events.append(
                        DriftEvent(
                            drift_type=DriftType.TYPE_CHANGED,
                            field_name=field_name,
                            expected_type="/".join(sorted(expected_types)),
                            observed_type=obs_type,
                            details=(
                                f"Field '{field_name}' arrived as {obs_type} "
                                f"(expected {sorted(expected_types)}); coercible"
                            ),
                            compatible=True,
                        )
                    )
                else:
                    compatible = False
                    reason = (
                        f"Incompatible type for '{field_name}': got {obs_type} ({value!r}), "
                        f"expected {sorted(expected_types)}"
                    )
                    incompatible_reason = incompatible_reason or reason
                    drift_events.append(
                        DriftEvent(
                            drift_type=DriftType.INCOMPATIBLE,
                            field_name=field_name,
                            expected_type="/".join(sorted(expected_types)),
                            observed_type=obs_type,
                            details=reason,
                            compatible=False,
                        )
                    )

        # 5. Auto-evolve schema if new fields appeared and compatible so far
        evolved = False
        applied_version = reference_schema.version
        if added_fields and compatible:
            if self.allow_auto_evolution:
                try:
                    evolved_def = self.registry.evolve_with_new_fields(
                        subject=self.subject,
                        new_fields=added_fields,
                    )
                    if evolved_def.version != reference_schema.version:
                        evolved = True
                    applied_version = evolved_def.version
                except SchemaCompatibilityError as exc:
                    compatible = False
                    incompatible_reason = str(exc)
            else:
                compatible = False
                incompatible_reason = (
                    f"Unexpected fields {sorted(added_fields.keys())} and auto_evolution is disabled"
                )
                for fname in added_fields:
                    drift_events.append(
                        DriftEvent(
                            drift_type=DriftType.INCOMPATIBLE,
                            field_name=fname,
                            details=incompatible_reason,
                            compatible=False,
                        )
                    )

        # Persist drift events in registry audit history
        for ev in drift_events:
            # Skip noisy per-record REMOVED_FIELD audit spam unless schema compatibility failed or it's an added/renamed/type drift
            if ev.drift_type in (
                DriftType.ADDED_FIELD,
                DriftType.RENAMED_FIELD,
                DriftType.TYPE_CHANGED,
                DriftType.UNIT_CONVERTED,
                DriftType.INCOMPATIBLE,
            ):
                self.registry.record_drift_event(
                    subject=self.subject,
                    schema_version=applied_version,
                    drift_type=ev.drift_type.value,
                    field_name=ev.field_name,
                    source_field=ev.source_field,
                    details=ev.details,
                    compatible=ev.compatible,
                )

        return SchemaAnalysisResult(
            schema_version=applied_version,
            evolved=evolved,
            compatible=compatible,
            drift_events=drift_events,
            added_fields=added_fields,
            incompatible_reason=incompatible_reason,
        )
