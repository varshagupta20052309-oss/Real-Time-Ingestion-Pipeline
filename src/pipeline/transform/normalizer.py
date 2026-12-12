"""Field name normalization, nested payload flattening, alias mapping, and unit conversion."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

_TELEMETRY_CONTAINERS = frozenset(
    {"readings", "telemetry", "metrics", "payload", "data", "sensor_data", "measurements"}
)

_FAHRENHEIT_KEYS = frozenset({"temp_f", "temperature_f", "temp_fahrenheit", "fahrenheit"})
_MILLIVOLT_KEYS = frozenset({"battery_mv", "batt_mv", "vbat_mv"})


def to_snake_case(name: str) -> str:
    """Convert camelCase, PascalCase, kebab-case, or spaced keys to snake_case."""
    cleaned = name.strip().replace("-", "_").replace(" ", "_").replace(".", "_")
    # Handle acronyms & camelCase boundaries: tempF -> temp_F, CO2Ppm -> CO2_Ppm
    s1 = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", cleaned)
    s2 = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s1)
    s3 = re.sub(r"_+", "_", s2)
    return s3.lower().strip("_")


@dataclass
class NormalizationResult:
    normalized: dict[str, Any]
    declared_schema_version: int | None = None
    rename_events: list[tuple[str, str]] = field(default_factory=list)
    unit_events: list[tuple[str, str]] = field(default_factory=list)


class FieldNormalizer:
    """Normalizes nested/aliased IoT JSON payloads into canonical snake_case fields."""

    def __init__(self, aliases: dict[str, str] | None = None) -> None:
        # reverse alias map: alias_or_snake -> canonical_field_name
        self._aliases: dict[str, str] = {}
        if aliases:
            for k, v in aliases.items():
                self._aliases[k] = v
                self._aliases[to_snake_case(k)] = v

    def update_aliases(self, aliases: dict[str, str]) -> None:
        for k, v in aliases.items():
            self._aliases[k] = v
            self._aliases[to_snake_case(k)] = v

    def _flatten(self, payload: dict[str, Any], prefix: str = "") -> list[tuple[str, Any]]:
        items: list[tuple[str, Any]] = []
        for raw_key, val in payload.items():
            snake_key = to_snake_case(str(raw_key))
            if isinstance(val, dict):
                if not prefix and snake_key in _TELEMETRY_CONTAINERS:
                    # Unwrap telemetry wrapper directly into top-level keys
                    items.extend(self._flatten(val, prefix=""))
                else:
                    next_prefix = f"{prefix}_{snake_key}" if prefix else snake_key
                    items.extend(self._flatten(val, prefix=next_prefix))
            else:
                full_key = f"{prefix}_{snake_key}" if prefix else snake_key
                orig_path = f"{prefix}.{raw_key}" if prefix else str(raw_key)
                items.append((orig_path, val if full_key else val))
                # Replace last tuple's key tracking via separate structure below
        return items

    def _flatten_with_paths(
        self, payload: dict[str, Any], prefix_snake: str = "", prefix_orig: str = ""
    ) -> list[tuple[str, str, Any]]:
        """Return list of (original_path, snake_key, value)."""
        items: list[tuple[str, str, Any]] = []
        for raw_key, val in payload.items():
            raw_str = str(raw_key)
            snake_key = to_snake_case(raw_str)
            orig_path = f"{prefix_orig}.{raw_str}" if prefix_orig else raw_str

            if isinstance(val, dict):
                if not prefix_snake and snake_key in _TELEMETRY_CONTAINERS:
                    items.extend(
                        self._flatten_with_paths(val, prefix_snake="", prefix_orig=orig_path)
                    )
                else:
                    next_snake = f"{prefix_snake}_{snake_key}" if prefix_snake else snake_key
                    items.extend(
                        self._flatten_with_paths(val, prefix_snake=next_snake, prefix_orig=orig_path)
                    )
            else:
                full_snake = f"{prefix_snake}_{snake_key}" if prefix_snake else snake_key
                items.append((orig_path, full_snake, val))
        return items

    def normalize(self, raw_payload: dict[str, Any]) -> NormalizationResult:
        normalized: dict[str, Any] = {}
        rename_events: list[tuple[str, str]] = []
        unit_events: list[tuple[str, str]] = []
        declared_version: int | None = None

        flattened = self._flatten_with_paths(raw_payload)
        for orig_path, snake_key, value in flattened:
            if snake_key in ("schema_version", "_schema_version"):
                try:
                    declared_version = int(value)
                except (TypeError, ValueError):
                    pass
                continue

            # Unit conversion checks
            if snake_key in _FAHRENHEIT_KEYS:
                converted_val = value
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    converted_val = round((float(value) - 32.0) * 5.0 / 9.0, 3)
                elif isinstance(value, str):
                    stripped = value.strip().rstrip("Ff")
                    try:
                        converted_val = round((float(stripped) - 32.0) * 5.0 / 9.0, 3)
                    except ValueError:
                        converted_val = value
                normalized["temperature_c"] = converted_val
                unit_events.append(
                    ("temperature_c", f"Converted Fahrenheit field '{orig_path}' to Celsius")
                )
                rename_events.append((orig_path, "temperature_c"))
                continue

            if snake_key in _MILLIVOLT_KEYS:
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    volts = round(float(value) / 1000.0, 3)
                    normalized["battery_voltage_v"] = volts
                    if "battery_pct" not in normalized:
                        est_pct = max(0.0, min(100.0, round((volts - 3.0) / 1.2 * 100.0, 1)))
                        normalized["battery_pct"] = est_pct
                    unit_events.append(
                        (
                            "battery_voltage_v",
                            f"Converted millivolts field '{orig_path}' ({value} mV) to volts ({volts} V)",
                        )
                    )
                    rename_events.append((orig_path, "battery_voltage_v"))
                else:
                    normalized["battery_voltage_v"] = value
                continue

            canonical = self._aliases.get(orig_path) or self._aliases.get(snake_key) or snake_key
            if orig_path != canonical:
                rename_events.append((orig_path, canonical))

            # Do not overwrite already-populated canonical field with None
            if canonical not in normalized or normalized[canonical] is None:
                normalized[canonical] = value

        return NormalizationResult(
            normalized=normalized,
            declared_schema_version=declared_version,
            rename_events=rename_events,
            unit_events=unit_events,
        )
