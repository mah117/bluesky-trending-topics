"""Environment-driven configuration for the Spark job (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    """Read an environment variable, falling back to a default."""
    return os.environ.get(name, default)


@dataclass(frozen=True)
class JobConfig:
    bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:9094"))
    topic: str = field(default_factory=lambda: _env("KAFKA_TOPIC", "jetstream.events"))
    checkpoint_dir: str = field(default_factory=lambda: _env("CHECKPOINT_DIR", "/checkpoints"))
    pg_dsn: str = field(
        default_factory=lambda: _env("PG_DSN", "postgresql://trends:trends@localhost:5432/trends")
    )
    # Chosen from the measured lateness distribution (docs/DECISIONS.md D-012).
    watermark_delay: str = field(default_factory=lambda: _env("WATERMARK_DELAY", "2 minutes"))
    trigger_interval: str = field(default_factory=lambda: _env("TRIGGER_INTERVAL", "0 seconds"))
    max_offsets_per_trigger: int = field(
        default_factory=lambda: int(_env("MAX_OFFSETS_PER_TRIGGER", "200000"))
    )
    shuffle_partitions: int = field(default_factory=lambda: int(_env("SHUFFLE_PARTITIONS", "2")))
    starting_offsets: str = field(default_factory=lambda: _env("STARTING_OFFSETS", "earliest"))
    driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "2g"))
    # Only the correctness test's negative control sets this to false, proving the oracle
    # detects double counting when dedup is missing.
    dedup: bool = field(default_factory=lambda: _env("DEDUP", "true").lower() == "true")
    sink_retry_seconds: float = field(
        default_factory=lambda: float(_env("SINK_RETRY_SECONDS", "120"))
    )
