"""Environment-driven configuration for the ingest processes (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    """Read an environment variable, falling back to a default."""
    return os.environ.get(name, default)


@dataclass(frozen=True)
class ProducerConfig:
    bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:9094"))
    topic: str = field(default_factory=lambda: _env("KAFKA_TOPIC", "jetstream.events"))
    dlq_topic: str = field(default_factory=lambda: _env("KAFKA_DLQ_TOPIC", "jetstream.dlq"))
    jetstream_urls: tuple[str, ...] = field(
        default_factory=lambda: tuple(
            _env(
                "JETSTREAM_URLS",
                "wss://jetstream2.us-east.bsky.network/subscribe,"
                "wss://jetstream1.us-east.bsky.network/subscribe,"
                "wss://jetstream1.us-west.bsky.network/subscribe,"
                "wss://jetstream2.us-west.bsky.network/subscribe",
            ).split(",")
        )
    )
    cursor_path: str = field(default_factory=lambda: _env("CURSOR_PATH", "/state/cursor.json"))
    cursor_rewind_us: int = field(
        default_factory=lambda: int(_env("CURSOR_REWIND_SECONDS", "5")) * 1_000_000
    )
    cursor_save_interval_s: float = field(
        default_factory=lambda: float(_env("CURSOR_SAVE_INTERVAL_SECONDS", "1"))
    )
    probe_interval_ms: int = field(default_factory=lambda: int(_env("PROBE_INTERVAL_MS", "200")))
    stats_interval_s: float = field(
        default_factory=lambda: float(_env("STATS_INTERVAL_SECONDS", "10"))
    )
    # Kept in step with the broker/topic limit (docker-compose KAFKA_MESSAGE_MAX_BYTES).
    max_message_bytes: int = field(
        default_factory=lambda: int(_env("MAX_MESSAGE_BYTES", str(4 * 1024 * 1024)))
    )
    backoff_initial_s: float = 1.0
    backoff_max_s: float = 30.0
    stable_connection_s: float = 30.0

    def kafka_conf(self) -> dict[str, object]:
        """Build the librdkafka config: idempotent, acks=all, lz4, sized for 4 MiB frames."""
        return {
            "bootstrap.servers": self.bootstrap,
            "client.id": "jetstream-producer",
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": int(_env("PRODUCER_LINGER_MS", "20")),
            "batch.size": 256 * 1024,
            "message.timeout.ms": 120_000,
            "queue.buffering.max.messages": 500_000,
            "statistics.interval.ms": 0,
            # Producer limit is the whole request; leave headroom over max_message_bytes.
            "message.max.bytes": self.max_message_bytes + 64 * 1024,
        }
