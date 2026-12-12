"""Simulates heterogeneous IoT devices undergoing firmware updates and schema drift."""

from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from pipeline.streaming.base import StreamingProducer


@dataclass
class SimulatedEvent:
    device_id: str
    firmware_generation: str
    raw_payload: bytes
    is_fault: bool = False
    fault_kind: str | None = None


class IoTTelemetrySimulator:
    """Generates realistic multi-firmware IoT payloads and optional data/schema faults."""

    def __init__(self, seed: int = 42) -> None:
        self._rng = random.Random(seed)
        self._base_time = datetime.now(timezone.utc) - timedelta(minutes=5)
        self._seq = 0

    def _next_timestamp(self) -> datetime:
        self._seq += 1
        return self._base_time + timedelta(seconds=self._seq * 2)

    def build_v1_payload(self, device_id: str = "sensor-hvac-001") -> dict[str, Any]:
        ts = self._next_timestamp()
        return {
            "device_id": device_id,
            "timestamp": ts.isoformat(),
            "firmware": "1.0.0",
            "temperature_c": round(self._rng.uniform(20.0, 26.5), 2),
            "humidity_pct": round(self._rng.uniform(35.0, 60.0), 2),
            "battery_pct": round(self._rng.uniform(75.0, 99.0), 1),
            "signal_rssi": self._rng.randint(-85, -45),
            "status": "OK",
        }

    def build_v2_payload(self, device_id: str = "sensor-hvac-002") -> dict[str, Any]:
        """Firmware v2: renamed camelCase/alias keys, epoch seconds ts, added pressure_hpa."""
        ts = self._next_timestamp()
        return {
            "deviceId": device_id,
            "ts": int(ts.timestamp()),
            "firmware_version": "2.0.0",
            "temp_celsius": str(round(self._rng.uniform(18.0, 28.0), 2)),  # String type drift!
            "hum": round(self._rng.uniform(30.0, 65.0), 2),
            "batt": round(self._rng.uniform(60.0, 95.0), 1),
            "rssi": self._rng.randint(-90, -50),
            "pressureHpa": round(self._rng.uniform(1002.0, 1025.0), 2),
            "status": "OK",
        }

    def build_v3_payload(self, device_id: str = "sensor-env-003") -> dict[str, Any]:
        """Firmware v3: nested readings, Fahrenheit + millivolts, epoch ms, removed signal_rssi, added co2_ppm."""
        ts = self._next_timestamp()
        return {
            "sensor_id": device_id,
            "ts": int(ts.timestamp() * 1000),
            "fw": "3.0.0",
            "readings": {
                "tempF": round(self._rng.uniform(36.0, 78.0), 2),
                "hum": round(self._rng.uniform(40.0, 75.0), 2),
                "battery_mv": self._rng.randint(3550, 4150),
                "pressure": round(self._rng.uniform(998.0, 1022.0), 2),
                "co2Ppm": round(self._rng.uniform(400.0, 1200.0), 1),
            },
            "status": 1,  # Integer status code drift!
        }

    def build_v4_payload(self, device_id: str = "sensor-vib-004") -> dict[str, Any]:
        """Firmware v4: unregistered schema drift with brand-new fields and omitted humidity."""
        ts = self._next_timestamp()
        return {
            "deviceId": device_id,
            "recorded_at": ts.isoformat(),
            "fw_version": "4.0.0",
            "telemetry": {
                "temperature": round(self._rng.uniform(42.0, 68.0), 2),
                "battery_pct": round(self._rng.uniform(50.0, 98.0), 1),
                "pressure_hpa": round(self._rng.uniform(1005.0, 1020.0), 2),
                "vibrationRms": round(self._rng.uniform(0.15, 2.85), 3),
                "airQualityIndex": self._rng.randint(15, 85),
                "calibrationOffset": round(self._rng.uniform(-0.25, 0.25), 3),
            },
            "status": True,  # Boolean status drift!
        }

    def generate_mixed_stream(
        self,
        total_events: int = 40,
        include_faults: bool = True,
    ) -> list[SimulatedEvent]:
        """Generate a chronological stream simulating progressive firmware rollouts + faults."""
        events: list[SimulatedEvent] = []
        valid_to_generate = total_events
        last_valid_event: SimulatedEvent | None = None

        for i in range(valid_to_generate):
            ratio = i / max(1, valid_to_generate)
            if ratio < 0.25:
                payload = self.build_v1_payload("sensor-hvac-001")
                gen = "v1"
                dev = "sensor-hvac-001"
            elif ratio < 0.50:
                payload = self.build_v2_payload("sensor-hvac-002")
                gen = "v2"
                dev = "sensor-hvac-002"
            elif ratio < 0.75:
                payload = self.build_v3_payload("sensor-env-003")
                gen = "v3"
                dev = "sensor-env-003"
            else:
                dev = "sensor-vib-004" if i % 2 == 0 else "sensor-env-005"
                payload = self.build_v4_payload(dev)
                gen = "v4"

            raw = json.dumps(payload).encode("utf-8")
            ev = SimulatedEvent(device_id=dev, firmware_generation=gen, raw_payload=raw)
            events.append(ev)
            last_valid_event = ev

        if include_faults:
            # 1. Malformed JSON
            events.append(
                SimulatedEvent(
                    device_id="sensor-hvac-001",
                    firmware_generation="fault",
                    raw_payload=b'{"device_id": "sensor-hvac-001", "temperature_c": 22.5, CORRUPT',
                    is_fault=True,
                    fault_kind="MALFORMED_JSON",
                )
            )
            # 2. Missing required device_id
            events.append(
                SimulatedEvent(
                    device_id="unknown",
                    firmware_generation="fault",
                    raw_payload=json.dumps(
                        {"timestamp": self._next_timestamp().isoformat(), "temperature_c": 24.0}
                    ).encode("utf-8"),
                    is_fault=True,
                    fault_kind="MISSING_DEVICE_ID",
                )
            )
            # 3. Incompatible / non-coercible field type
            events.append(
                SimulatedEvent(
                    device_id="sensor-hvac-002",
                    firmware_generation="fault",
                    raw_payload=json.dumps(
                        {
                            "device_id": "sensor-hvac-002",
                            "timestamp": self._next_timestamp().isoformat(),
                            "temperature_c": "SENSOR_HARDWARE_FAULT",
                        }
                    ).encode("utf-8"),
                    is_fault=True,
                    fault_kind="INCOMPATIBLE_TYPE",
                )
            )
            # 4. Out-of-range physical reading (flagged as DQ warning)
            events.append(
                SimulatedEvent(
                    device_id="sensor-env-003",
                    firmware_generation="v3-anomaly",
                    raw_payload=json.dumps(
                        {
                            "device_id": "sensor-env-003",
                            "timestamp": self._next_timestamp().isoformat(),
                            "firmware_version": "3.0.0",
                            "temperature_c": 245.0,
                            "humidity_pct": 50.0,
                        }
                    ).encode("utf-8"),
                    is_fault=False,
                    fault_kind="OUT_OF_RANGE_WARNING",
                )
            )
            # 5. Duplicate replay of an earlier valid message (tests idempotency)
            if last_valid_event is not None:
                events.append(
                    SimulatedEvent(
                        device_id=last_valid_event.device_id,
                        firmware_generation=f"{last_valid_event.firmware_generation}-replay",
                        raw_payload=last_valid_event.raw_payload,
                        is_fault=False,
                        fault_kind="DUPLICATE_REPLAY",
                    )
                )

        return events

    def publish_events(
        self,
        producer: StreamingProducer,
        topic: str,
        events: list[SimulatedEvent],
        delay_seconds: float = 0.0,
    ) -> int:
        count = 0
        for ev in events:
            producer.publish(
                topic=topic,
                value=ev.raw_payload,
                key=ev.device_id,
                headers={"firmware_generation": ev.firmware_generation},
            )
            count += 1
            if delay_seconds > 0:
                time.sleep(delay_seconds)
        producer.flush()
        return count
