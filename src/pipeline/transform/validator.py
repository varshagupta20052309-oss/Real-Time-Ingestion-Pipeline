"""Data type casting and validation for normalized telemetry records."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pipeline.models import DQStatus

# Physical plausibility bounds for sensor metrics
RANGE_LIMITS: dict[str, tuple[float, float, str]] = {
    "temperature_c": (-80.0, 150.0, "TEMP_OUT_OF_RANGE"),
    "humidity_pct": (0.0, 100.0, "HUMIDITY_OUT_OF_RANGE"),
    "battery_pct": (0.0, 100.0, "BATTERY_OUT_OF_RANGE"),
    "battery_voltage_v": (0.0, 24.0, "VOLTAGE_OUT_OF_RANGE"),
    "pressure_hpa": (300.0, 1200.0, "PRESSURE_OUT_OF_RANGE"),
    "co2_ppm": (0.0, 50000.0, "CO2_OUT_OF_RANGE"),
    "signal_rssi": (-140.0, 0.0, "RSSI_OUT_OF_RANGE"),
}


@dataclass
class ValidationOutcome:
    valid: bool
    dq_status: DQStatus
    cast_record: dict[str, Any] = field(default_factory=dict)
    dq_flags: list[str] = field(default_factory=list)
    error_code: str | None = None
    error_message: str | None = None


def parse_timestamp_utc(value: Any) -> str:
    """Cast ISO-8601 strings or Unix epoch (s/ms/us/ns) numbers into UTC ISO-8601."""
    if value is None or isinstance(value, bool):
        raise ValueError(f"Invalid timestamp value: {value!r}")

    if isinstance(value, (int, float)):
        ts = float(value)
        # Heuristic scale detection: s (~1e9), ms (~1e12), us (~1e15), ns (~1e18)
        if ts > 1e17:
            ts /= 1e9
        elif ts > 1e14:
            ts /= 1e6
        elif ts > 1e11:
            ts /= 1e3
        if ts < 0 or ts > 4_102_444_800:  # Year ~2100 upper sanity check
            raise ValueError(f"Epoch timestamp out of valid range: {value!r}")
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        return dt.isoformat()

    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise ValueError("Empty timestamp string")
        # Numeric string epoch?
        try:
            num = float(raw)
            return parse_timestamp_utc(num)
        except ValueError:
            pass
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
        return dt.isoformat()

    raise ValueError(f"Unsupported timestamp type: {type(value).__name__}")


def cast_float(value: Any, field_name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"Cannot cast boolean to float for '{field_name}'")
    if isinstance(value, (int, float)):
        fval = float(value)
    elif isinstance(value, str):
        cleaned = value.strip().rstrip("CcFf%")
        fval = float(cleaned)
    else:
        raise ValueError(f"Cannot cast {type(value).__name__} to float for '{field_name}'")

    # Reject NaN / Inf
    if fval != fval or fval in (float("inf"), float("-inf")):
        raise ValueError(f"Non-finite float value for '{field_name}': {value!r}")
    return fval


def cast_int(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"Cannot cast boolean to int for '{field_name}'")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(round(value))
    if isinstance(value, str):
        return int(round(float(value.strip())))
    raise ValueError(f"Cannot cast {type(value).__name__} to int for '{field_name}'")


def cast_status(value: Any) -> str:
    if value is None:
        return "OK"
    if isinstance(value, bool):
        return "OK" if value else "ERROR"
    if isinstance(value, (int, float)):
        return "OK" if int(value) == 1 else ("WARN" if int(value) == 2 else "ERROR")
    return str(value).strip().upper() or "OK"


class RecordValidator:
    """Validates required fields, performs safe type casting, and checks physical ranges."""

    def __init__(self, quarantine_out_of_range: bool = False) -> None:
        self.quarantine_out_of_range = quarantine_out_of_range

    def validate_and_cast(self, normalized: dict[str, Any]) -> ValidationOutcome:
        casted: dict[str, Any] = dict(normalized)
        dq_flags: list[str] = []

        # 1. Required fields
        device_id = casted.get("device_id")
        if not device_id or not isinstance(device_id, (str, int)):
            return ValidationOutcome(
                valid=False,
                dq_status=DQStatus.INVALID,
                error_code="MISSING_DEVICE_ID",
                error_message="Required field 'device_id' is missing or invalid",
            )
        casted["device_id"] = str(device_id).strip()
        if not casted["device_id"]:
            return ValidationOutcome(
                valid=False,
                dq_status=DQStatus.INVALID,
                error_code="MISSING_DEVICE_ID",
                error_message="Required field 'device_id' is empty",
            )

        raw_ts = casted.get("event_timestamp")
        if raw_ts is None:
            return ValidationOutcome(
                valid=False,
                dq_status=DQStatus.INVALID,
                error_code="MISSING_TIMESTAMP",
                error_message="Required field 'event_timestamp' is missing",
            )
        try:
            casted["event_timestamp"] = parse_timestamp_utc(raw_ts)
        except ValueError as exc:
            return ValidationOutcome(
                valid=False,
                dq_status=DQStatus.INVALID,
                error_code="INVALID_TIMESTAMP",
                error_message=str(exc),
            )

        # 2. Numeric metric casting
        float_fields = (
            "temperature_c",
            "humidity_pct",
            "battery_pct",
            "battery_voltage_v",
            "pressure_hpa",
            "co2_ppm",
        )
        for fname in float_fields:
            if fname in casted:
                try:
                    casted[fname] = cast_float(casted[fname], fname)
                except ValueError as exc:
                    return ValidationOutcome(
                        valid=False,
                        dq_status=DQStatus.INVALID,
                        error_code="TYPE_COERCION_FAILURE",
                        error_message=str(exc),
                    )

        if "signal_rssi" in casted:
            try:
                casted["signal_rssi"] = cast_int(casted["signal_rssi"], "signal_rssi")
            except ValueError as exc:
                return ValidationOutcome(
                    valid=False,
                    dq_status=DQStatus.INVALID,
                    error_code="TYPE_COERCION_FAILURE",
                    error_message=str(exc),
                )

        casted["firmware_version"] = str(casted.get("firmware_version") or "unknown").strip()
        casted["status"] = cast_status(casted.get("status"))

        # 3. Physical range checks
        for fname, (low, high, flag) in RANGE_LIMITS.items():
            val = casted.get(fname)
            if val is not None and (val < low or val > high):
                dq_flags.append(flag)

        if dq_flags and self.quarantine_out_of_range:
            return ValidationOutcome(
                valid=False,
                dq_status=DQStatus.INVALID,
                dq_flags=dq_flags,
                error_code="DATA_QUALITY_RANGE_VIOLATION",
                error_message=f"Metrics out of physical bounds: {', '.join(dq_flags)}",
            )

        status = DQStatus.WARNING if dq_flags else DQStatus.VALID
        return ValidationOutcome(
            valid=True,
            dq_status=status,
            cast_record=casted,
            dq_flags=dq_flags,
        )
