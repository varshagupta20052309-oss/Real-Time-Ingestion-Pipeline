"""Durable partitioned Write-Ahead Log (WAL) streaming broker.

Provides Kafka-compatible semantics (topics, key-hashed partitions, monotonic
offsets, consumer groups, manual offset commits, and consumer lag) persisted
on disk with file locking for reliable multi-process and crash-safe execution.
"""

from __future__ import annotations

import base64
import fcntl
import hashlib
import json
import os
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterable, Iterator

from pipeline.models import StreamMessage
from pipeline.streaming.base import StreamingConsumer, StreamingProducer


class WALTopicBroker:
    """Disk-backed partitioned commit-log broker."""

    def __init__(self, base_dir: str | Path, num_partitions: int = 4) -> None:
        self.base_dir = Path(base_dir)
        self.num_partitions = max(1, num_partitions)
        self._lock = threading.RLock()
        self.base_dir.mkdir(parents=True, exist_ok=True)
        (self.base_dir / "topics").mkdir(exist_ok=True)
        (self.base_dir / "offsets").mkdir(exist_ok=True)

    def _topic_dir(self, topic: str) -> Path:
        tdir = self.base_dir / "topics" / topic
        tdir.mkdir(parents=True, exist_ok=True)
        return tdir

    def _partition_path(self, topic: str, partition: int) -> Path:
        return self._topic_dir(topic) / f"partition-{partition}.jsonl"

    def _offsets_path(self, group_id: str, topic: str) -> Path:
        gdir = self.base_dir / "offsets" / group_id
        gdir.mkdir(parents=True, exist_ok=True)
        return gdir / f"{topic}.json"

    @contextmanager
    def _file_lock(self, lock_path: Path) -> Iterator[None]:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            with lock_path.open("a+", encoding="utf-8") as lock_fh:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    def choose_partition(self, key: str | None) -> int:
        if key is None:
            # Deterministic fallback round-robin using monotonic nanosecond clock mod partitions
            return int(time.monotonic_ns()) % self.num_partitions
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % self.num_partitions

    def _count_lines(self, path: Path) -> int:
        if not path.exists():
            return 0
        with path.open("rb") as fh:
            return sum(1 for _ in fh)

    def append(
        self,
        topic: str,
        value: bytes | str,
        key: str | None = None,
        headers: dict[str, str] | None = None,
        partition: int | None = None,
    ) -> tuple[int, int]:
        raw_bytes = value.encode("utf-8") if isinstance(value, str) else value
        part = self.choose_partition(key) if partition is None else partition % self.num_partitions
        part_path = self._partition_path(topic, part)
        lock_path = self._topic_dir(topic) / f".partition-{part}.lock"

        with self._file_lock(lock_path):
            offset = self._count_lines(part_path)
            entry = {
                "offset": offset,
                "timestamp_ms": int(time.time() * 1000),
                "key": key,
                "headers": headers or {},
                "value_b64": base64.b64encode(raw_bytes).decode("ascii"),
            }
            line = json.dumps(entry, separators=(",", ":")) + "\n"
            with part_path.open("a", encoding="utf-8") as fh:
                fh.write(line)
                fh.flush()
                os.fsync(fh.fileno())
            return part, offset

    def read_partition(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        limit: int,
    ) -> list[StreamMessage]:
        part_path = self._partition_path(topic, partition)
        if not part_path.exists() or limit <= 0:
            return []

        messages: list[StreamMessage] = []
        with part_path.open("r", encoding="utf-8") as fh:
            for idx, line in enumerate(fh):
                if idx < start_offset:
                    continue
                if len(messages) >= limit:
                    break
                line = line.strip()
                if not line:
                    continue
                data = json.loads(line)
                raw_bytes = base64.b64decode(data["value_b64"])
                messages.append(
                    StreamMessage(
                        topic=topic,
                        partition=partition,
                        offset=int(data["offset"]),
                        key=data.get("key"),
                        raw_value=raw_bytes,
                        timestamp_ms=int(data["timestamp_ms"]),
                        headers=data.get("headers") or {},
                    )
                )
        return messages

    def get_end_offsets(self, topic: str) -> dict[int, int]:
        return {
            p: self._count_lines(self._partition_path(topic, p))
            for p in range(self.num_partitions)
        }

    def get_committed_offsets(self, group_id: str, topic: str) -> dict[int, int]:
        offsets_path = self._offsets_path(group_id, topic)
        if not offsets_path.exists():
            return {p: 0 for p in range(self.num_partitions)}
        with offsets_path.open("r", encoding="utf-8") as fh:
            raw = json.load(fh)
        return {p: int(raw.get(str(p), 0)) for p in range(self.num_partitions)}

    def commit_offsets(self, group_id: str, topic: str, offsets: dict[int, int]) -> dict[int, int]:
        offsets_path = self._offsets_path(group_id, topic)
        lock_path = offsets_path.with_suffix(".lock")
        with self._file_lock(lock_path):
            current = self.get_committed_offsets(group_id, topic)
            for part, next_offset in offsets.items():
                if next_offset > current.get(part, 0):
                    current[part] = next_offset
            tmp_path = offsets_path.with_suffix(".json.tmp")
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump({str(k): v for k, v in current.items()}, fh, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, offsets_path)
            return current


class WALStreamingProducer(StreamingProducer):
    """StreamingProducer backed by WALTopicBroker."""

    def __init__(self, broker: WALTopicBroker) -> None:
        self.broker = broker

    def publish(
        self,
        topic: str,
        value: bytes | str,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, int]:
        return self.broker.append(topic=topic, value=value, key=key, headers=headers)

    def flush(self) -> None:
        # WAL appends are fsynced immediately
        return None

    def close(self) -> None:
        return None


class WALStreamingConsumer(StreamingConsumer):
    """StreamingConsumer backed by WALTopicBroker with manual offset commits."""

    def __init__(self, broker: WALTopicBroker, group_id: str) -> None:
        self.broker = broker
        self.group_id = group_id
        self._topics: list[str] = []
        self._cursors: dict[str, dict[int, int]] = {}
        self._last_polled_next_offsets: dict[str, dict[int, int]] = {}

    def subscribe(self, topics: Iterable[str]) -> None:
        self._topics = list(topics)
        for topic in self._topics:
            committed = self.broker.get_committed_offsets(self.group_id, topic)
            self._cursors[topic] = dict(committed)
            self._last_polled_next_offsets[topic] = dict(committed)

    def poll_batch(
        self, max_records: int = 100, timeout_seconds: float = 1.0
    ) -> list[StreamMessage]:
        deadline = time.monotonic() + max(0.0, timeout_seconds)
        collected: list[StreamMessage] = []

        while True:
            for topic in self._topics:
                if len(collected) >= max_records:
                    break
                cursors = self._cursors.setdefault(
                    topic, self.broker.get_committed_offsets(self.group_id, topic)
                )
                for partition in range(self.broker.num_partitions):
                    remaining = max_records - len(collected)
                    if remaining <= 0:
                        break
                    start_offset = cursors.get(partition, 0)
                    msgs = self.broker.read_partition(
                        topic=topic,
                        partition=partition,
                        start_offset=start_offset,
                        limit=remaining,
                    )
                    if msgs:
                        collected.extend(msgs)
                        next_offset = msgs[-1].offset + 1
                        cursors[partition] = next_offset
                        self._last_polled_next_offsets.setdefault(topic, {})[
                            partition
                        ] = next_offset

            if collected or time.monotonic() >= deadline:
                break
            time.sleep(min(0.05, max(0.005, deadline - time.monotonic())))

        return collected

    def commit(self, messages: list[StreamMessage] | None = None) -> dict[int, int]:
        committed_summary: dict[int, int] = {}
        if messages is not None:
            per_topic: dict[str, dict[int, int]] = {}
            for msg in messages:
                t_offsets = per_topic.setdefault(msg.topic, {})
                candidate = msg.offset + 1
                if candidate > t_offsets.get(msg.partition, 0):
                    t_offsets[msg.partition] = candidate
            for topic, offsets in per_topic.items():
                committed = self.broker.commit_offsets(self.group_id, topic, offsets)
                committed_summary.update(committed)
            return committed_summary

        for topic in self._topics:
            offsets = self._last_polled_next_offsets.get(topic, {})
            if offsets:
                committed = self.broker.commit_offsets(self.group_id, topic, offsets)
                committed_summary.update(committed)
        return committed_summary

    def get_lag(self) -> int:
        total_lag = 0
        for topic in self._topics:
            end_offsets = self.broker.get_end_offsets(topic)
            committed = self.broker.get_committed_offsets(self.group_id, topic)
            for part, end_off in end_offsets.items():
                total_lag += max(0, end_off - committed.get(part, 0))
        return total_lag

    def close(self) -> None:
        return None
