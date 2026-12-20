"""Delivery-safe Jetstream cursor tracking and persistence.

A cursor may only be persisted once *every* event received before it has been acknowledged
by Kafka. Otherwise a crash could skip an undelivered event. Kafka acks arrive out of order
across partitions, so we track a contiguous low-water mark over per-message sequence numbers.
"""

from __future__ import annotations

import json
import os
from collections import deque


class CursorTracker:
    def __init__(self) -> None:
        """Start with no events in flight and no safe cursor yet."""
        self._next_seq = 0
        self._done_upto = -1  # highest seq such that all seqs <= it are delivered
        self._pending: deque[tuple[int, int, bool]] = deque()  # (seq, time_us, delivered)
        self._safe_time_us: int | None = None

    def register(self, time_us: int) -> int:
        """Track a newly produced event; returns its sequence number for the ack."""
        seq = self._next_seq
        self._next_seq += 1
        self._pending.append((seq, time_us, False))
        return seq

    def ack(self, seq: int) -> None:
        """Mark an event delivered; advance the safe cursor over the delivered prefix."""
        idx = seq - (self._done_upto + 1)
        if idx < 0 or idx >= len(self._pending):
            return
        s, t, _ = self._pending[idx]
        self._pending[idx] = (s, t, True)
        while self._pending and self._pending[0][2]:
            s, t, _ = self._pending.popleft()
            self._done_upto = s
            self._safe_time_us = t

    @property
    def safe_time_us(self) -> int | None:
        """time_us of the newest event such that it and all earlier events are in Kafka."""
        return self._safe_time_us

    @property
    def in_flight(self) -> int:
        """Number of events produced but not yet acknowledged by Kafka."""
        return len(self._pending)


def load_cursor(path: str) -> int | None:
    """Load the saved Jetstream cursor (time_us); None if missing or corrupt."""
    try:
        with open(path) as f:
            return int(json.load(f)["time_us"])
    except (FileNotFoundError, KeyError, ValueError, json.JSONDecodeError):
        return None


def save_cursor(path: str, time_us: int) -> None:
    """Atomic write (tmp + fsync + rename) so a crash never leaves a torn cursor file."""
    tmp = f"{path}.tmp"
    with open(tmp, "w") as f:
        json.dump({"time_us": time_us}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
