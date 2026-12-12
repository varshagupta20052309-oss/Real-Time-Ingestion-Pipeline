"""Apache Kafka producer and consumer adapters (confluent-kafka / kafka-python)."""

from __future__ import annotations

import logging
from typing import Any, Iterable

from pipeline.config import KafkaConfig
from pipeline.models import StreamMessage
from pipeline.streaming.base import StreamingConsumer, StreamingProducer

logger = logging.getLogger(__name__)


def _import_confluent_kafka() -> Any:
    try:
        import confluent_kafka  # type: ignore[import-not-found]

        return confluent_kafka
    except ImportError:
        return None


class KafkaStreamingProducer(StreamingProducer):
    """Apache Kafka producer using confluent-kafka with reliable acks."""

    def __init__(self, kafka_config: KafkaConfig) -> None:
        ck = _import_confluent_kafka()
        if ck is None:
            raise RuntimeError(
                "confluent-kafka is not installed. Install with `pip install confluent-kafka` "
                "or set broker.backend='wal' in config/pipeline.yaml."
            )
        self._producer = ck.Producer(
            {
                "bootstrap.servers": kafka_config.bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
            }
        )
        self._last_result: tuple[int, int] = (0, 0)

    def _delivery_cb(self, err: Any, msg: Any) -> None:
        if err is not None:
            logger.error("Kafka delivery failed: %s", err)
        else:
            self._last_result = (msg.partition(), msg.offset())

    def publish(
        self,
        topic: str,
        value: bytes | str,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, int]:
        payload = value.encode("utf-8") if isinstance(value, str) else value
        key_bytes = key.encode("utf-8") if key is not None else None
        kafka_headers = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]
        self._producer.produce(
            topic=topic,
            value=payload,
            key=key_bytes,
            headers=kafka_headers or None,
            on_delivery=self._delivery_cb,
        )
        self._producer.poll(0)
        return self._last_result

    def flush(self) -> None:
        self._producer.flush(timeout=10.0)

    def close(self) -> None:
        self.flush()


class KafkaStreamingConsumer(StreamingConsumer):
    """Apache Kafka consumer with manual offset commit for at-least-once processing."""

    def __init__(self, kafka_config: KafkaConfig, group_id: str) -> None:
        ck = _import_confluent_kafka()
        if ck is None:
            raise RuntimeError(
                "confluent-kafka is not installed. Install with `pip install confluent-kafka` "
                "or set broker.backend='wal' in config/pipeline.yaml."
            )
        self._ck = ck
        self._consumer = ck.Consumer(
            {
                "bootstrap.servers": kafka_config.bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": kafka_config.auto_offset_reset,
                "enable.auto.commit": False,
                "session.timeout.ms": kafka_config.session_timeout_ms,
            }
        )
        self._last_offsets: dict[tuple[str, int], int] = {}

    def subscribe(self, topics: Iterable[str]) -> None:
        self._consumer.subscribe(list(topics))

    def poll_batch(
        self, max_records: int = 100, timeout_seconds: float = 1.0
    ) -> list[StreamMessage]:
        raw_msgs = self._consumer.consume(num_messages=max_records, timeout=timeout_seconds)
        batch: list[StreamMessage] = []
        for msg in raw_msgs:
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == self._ck.KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka consume error: {msg.error()}")
            key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
            headers = {
                k: (v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v))
                for k, v in (msg.headers() or [])
            }
            _, ts_ms = msg.timestamp()
            sm = StreamMessage(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                key=key,
                raw_value=msg.value() or b"",
                timestamp_ms=int(ts_ms),
                headers=headers,
            )
            batch.append(sm)
            self._last_offsets[(sm.topic, sm.partition)] = sm.offset + 1
        return batch

    def commit(self, messages: list[StreamMessage] | None = None) -> dict[int, int]:
        if messages:
            tp_map: dict[tuple[str, int], int] = {}
            for m in messages:
                key = (m.topic, m.partition)
                tp_map[key] = max(tp_map.get(key, 0), m.offset + 1)
            offsets = [
                self._ck.TopicPartition(topic, part, off)
                for (topic, part), off in tp_map.items()
            ]
            self._consumer.commit(offsets=offsets, asynchronous=False)
            return {part: off for (_, part), off in tp_map.items()}

        self._consumer.commit(asynchronous=False)
        return {part: off for (_, part), off in self._last_offsets.items()}

    def get_lag(self) -> int:
        total_lag = 0
        assignments = self._consumer.assignment()
        if not assignments:
            return 0
        committed = self._consumer.committed(assignments, timeout=5.0)
        for tp in committed:
            _, high = self._consumer.get_watermark_offsets(tp, timeout=5.0)
            curr = max(0, tp.offset)
            if high > curr:
                total_lag += high - curr
        return total_lag

    def close(self) -> None:
        self._consumer.close()
