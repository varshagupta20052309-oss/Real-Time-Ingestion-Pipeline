"""Factory helpers to instantiate streaming producers and consumers."""

from __future__ import annotations

from pipeline.config import BrokerConfig
from pipeline.streaming.base import StreamingConsumer, StreamingProducer
from pipeline.streaming.kafka_backend import KafkaStreamingConsumer, KafkaStreamingProducer
from pipeline.streaming.wal_broker import WALStreamingConsumer, WALStreamingProducer, WALTopicBroker


def create_producer(config: BrokerConfig) -> StreamingProducer:
    backend = config.backend.lower().strip()
    if backend == "wal":
        broker = WALTopicBroker(config.wal_dir, num_partitions=config.partitions)
        return WALStreamingProducer(broker)
    if backend == "kafka":
        return KafkaStreamingProducer(config.kafka)
    raise ValueError(f"Unsupported broker backend: {config.backend}")


def create_consumer(config: BrokerConfig) -> StreamingConsumer:
    backend = config.backend.lower().strip()
    if backend == "wal":
        broker = WALTopicBroker(config.wal_dir, num_partitions=config.partitions)
        return WALStreamingConsumer(broker, group_id=config.consumer_group)
    if backend == "kafka":
        return KafkaStreamingConsumer(config.kafka, group_id=config.consumer_group)
    raise ValueError(f"Unsupported broker backend: {config.backend}")
