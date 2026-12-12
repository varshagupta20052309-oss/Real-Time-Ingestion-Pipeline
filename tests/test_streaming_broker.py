"""Tests for the durable partitioned WAL streaming broker."""

from __future__ import annotations

from pathlib import Path

from pipeline.streaming.wal_broker import (
    WALStreamingConsumer,
    WALStreamingProducer,
    WALTopicBroker,
)


def test_partitioning_order_and_manual_commit_recovery(tmp_path: Path) -> None:
    broker = WALTopicBroker(tmp_path / "broker", num_partitions=4)
    producer = WALStreamingProducer(broker)

    # Publish 6 messages across 2 device keys
    for i in range(3):
        producer.publish("iot.raw", f'{{"seq": {i}}}', key="dev-a")
        producer.publish("iot.raw", f'{{"seq": {i}}}', key="dev-b")

    # Same key always lands on same partition
    assert broker.choose_partition("dev-a") == broker.choose_partition("dev-a")

    # Consumer 1 polls but crashes BEFORE commit
    c1 = WALStreamingConsumer(broker, group_id="grp-1")
    c1.subscribe(["iot.raw"])
    assert c1.get_lag() == 6

    batch1 = c1.poll_batch(max_records=4, timeout_seconds=0.1)
    assert len(batch1) == 4
    # Lag remains 6 because nothing was committed yet
    assert c1.get_lag() == 6

    # Consumer 2 restarts in same group -> replays from offset 0
    c2 = WALStreamingConsumer(broker, group_id="grp-1")
    c2.subscribe(["iot.raw"])
    replayed = c2.poll_batch(max_records=10, timeout_seconds=0.1)
    assert len(replayed) == 6

    # Commit first 4, verify lag drops to 2
    c2.commit(replayed[:4])
    assert c2.get_lag() == 2

    # Commit all 6, verify lag drops to 0
    c2.commit(replayed)
    assert c2.get_lag() == 0


def test_corrupt_bytes_preserved_in_wal(tmp_path: Path) -> None:
    broker = WALTopicBroker(tmp_path / "broker", num_partitions=2)
    producer = WALStreamingProducer(broker)
    corrupt_bytes = b'{"bad": \xff\xfe}'
    producer.publish("iot.raw", corrupt_bytes, key="dev-x")

    consumer = WALStreamingConsumer(broker, group_id="grp-2")
    consumer.subscribe(["iot.raw"])
    msgs = consumer.poll_batch(max_records=10, timeout_seconds=0.1)
    assert len(msgs) == 1
    assert msgs[0].raw_value == corrupt_bytes
