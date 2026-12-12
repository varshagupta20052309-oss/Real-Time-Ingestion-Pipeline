"""Abstract interfaces for streaming producers and consumers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterable

from pipeline.models import StreamMessage


class StreamingProducer(ABC):
    """Interface for publishing messages to a streaming topic."""

    @abstractmethod
    def publish(
        self,
        topic: str,
        value: bytes | str,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, int]:
        """Publish a message and return (partition, offset)."""

    @abstractmethod
    def flush(self) -> None:
        """Flush buffered messages to the broker."""

    @abstractmethod
    def close(self) -> None:
        """Close producer resources."""


class StreamingConsumer(ABC):
    """Interface for reliably consuming messages from a streaming topic."""

    @abstractmethod
    def subscribe(self, topics: Iterable[str]) -> None:
        """Subscribe to one or more topics."""

    @abstractmethod
    def poll_batch(self, max_records: int = 100, timeout_seconds: float = 1.0) -> list[StreamMessage]:
        """Poll up to max_records messages within timeout_seconds."""

    @abstractmethod
    def commit(self, messages: list[StreamMessage] | None = None) -> dict[int, int]:
        """Commit processed offsets for at-least-once reliability."""

    @abstractmethod
    def get_lag(self) -> int:
        """Return total uncommitted lag across assigned partitions."""

    @abstractmethod
    def close(self) -> None:
        """Close consumer resources."""
