"""IoT device telemetry simulator with firmware schema evolution and fault injection."""

from __future__ import annotations

from .iot_simulator import IoTTelemetrySimulator, SimulatedEvent

__all__ = ["IoTTelemetrySimulator", "SimulatedEvent"]
