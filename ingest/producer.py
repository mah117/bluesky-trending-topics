"""Resilient Jetstream -> Kafka producer.

- Reconnects with exponential backoff + jitter, rotating across Jetstream instances.
- Persists a delivery-safe cursor and resumes from it (rewound a few seconds; the resulting
  duplicates are removed downstream by event-ID dedup).
- Malformed frames go to a dead-letter topic with an error header and a counter; nothing is
  dropped silently.
- Emits latency probes (see ingest.event.make_probe) and periodic JSON stats.
- SIGTERM/SIGINT: stop reading, flush Kafka, persist the final cursor.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import signal
import time
from dataclasses import dataclass
from typing import Any

import orjson
import websockets
from confluent_kafka import KafkaError, Message, Producer

from ingest.config import ProducerConfig
from ingest.cursor import CursorTracker, load_cursor, save_cursor
from ingest.event import event_id, make_probe
from ingest.logutil import get_logger, log_event

log = get_logger("producer")

Headers = list[tuple[str, str | bytes | None]]
HEARTBEAT_PATH = "/tmp/producer.heartbeat"
DLQ_MAX_RAW_BYTES = 64 * 1024


@dataclass
class Stats:
    events_in: int = 0
    delivered: int = 0
    dlq: int = 0
    oversize: int = 0
    delivery_retries: int = 0
    probes: int = 0
    reconnects: int = 0
    last_time_us: int = 0


def _header_list(h: dict[str, str | bytes | None] | Headers | None) -> Headers:
    """Normalize Kafka message headers to a list of (key, value) pairs."""
    if h is None:
        return []
    return list(h.items()) if isinstance(h, dict) else list(h)


def now_us() -> int:
    """Current wall-clock time in microseconds."""
    return time.time_ns() // 1000


class JetstreamProducer:
    def __init__(self, cfg: ProducerConfig) -> None:
        """Create the Kafka producer, cursor tracker, counters and stop flag."""
        self.cfg = cfg
        self.kafka = Producer(cfg.kafka_conf())
        self.tracker = CursorTracker()
        self.stats = Stats()
        self.stop = asyncio.Event()

    # ---- Kafka -------------------------------------------------------------------------

    def _produce(
        self,
        topic: str,
        key: bytes | None,
        value: bytes,
        headers: Headers,
        on_delivery: Any,
    ) -> None:
        """Enqueue a message to Kafka; if the local queue is full, wait and retry."""
        while True:
            try:
                self.kafka.produce(
                    topic, value=value, key=key, headers=headers, on_delivery=on_delivery
                )
                break
            except BufferError:  # local queue full: serve callbacks and retry (backpressure)
                self.kafka.poll(0.05)
        self.kafka.poll(0)

    def _event_delivery(self, seq: int) -> Any:
        """Delivery callback for one event: ack on success, DLQ if too large, else requeue."""

        def cb(err: KafkaError | None, msg: Message) -> None:
            """Handle Kafka's delivery report for this event."""
            if err is None:
                self.stats.delivered += 1
                self.tracker.ack(seq)
                return
            if (
                err.code() == KafkaError.MSG_SIZE_TOO_LARGE
            ):  # broker-side limit: retrying won't help
                self._dead_letter_oversize(msg.value() or b"", "broker_rejected_size")
                self.tracker.ack(seq)
                return
            # librdkafka already retried for message.timeout.ms; re-enqueue, never drop.
            self.stats.delivery_retries += 1
            log_event(log, "delivery_failed_requeue", error=str(err), seq=seq)
            self._produce(
                str(msg.topic()),
                msg.key(),
                msg.value() or b"",
                _header_list(msg.headers()),
                self._event_delivery(seq),
            )

        return cb

    def _probe_delivery(self, err: KafkaError | None, msg: Message) -> None:
        """Delivery callback for latency probes: count and log failures."""
        if err is not None:
            self.stats.delivery_retries += 1
            log_event(log, "probe_delivery_failed", error=str(err))

    def _dlq_delivery(self, err: KafkaError | None, msg: Message) -> None:
        """Delivery callback for DLQ messages: log failures."""
        if err is not None:
            log_event(log, "dlq_delivery_failed", error=str(err))

    def _dead_letter_oversize(self, raw: bytes, reason: str) -> None:
        """Frames too large for Kafka go to the DLQ as a small metadata summary (counted)."""
        self.stats.oversize += 1
        try:
            evt = orjson.loads(raw)
            commit = evt.get("commit") or {}
            summary = {
                "did": evt.get("did"),
                "kind": evt.get("kind"),
                "time_us": evt.get("time_us"),
                "collection": commit.get("collection"),
                "rkey": commit.get("rkey"),
                "rev": commit.get("rev"),
                "size_bytes": len(raw),
            }
        except orjson.JSONDecodeError:
            summary = {"size_bytes": len(raw), "head": raw[:200].decode("utf-8", "replace")}
        log_event(log, "oversize_frame", reason=reason, **summary)
        self._produce(
            self.cfg.dlq_topic,
            None,
            orjson.dumps(summary),
            [("error", reason.encode())],
            self._dlq_delivery,
        )

    # ---- frames ------------------------------------------------------------------------

    def handle_frame(self, raw: bytes, ingest_us: int) -> None:
        """Validate one frame and send it to Kafka keyed by event_id (bad frames -> DLQ)."""
        self.stats.events_in += 1
        headers: Headers = [("ingest_ts_us", str(ingest_us).encode())]
        try:
            evt = orjson.loads(raw)
            time_us = int(evt["time_us"])
            if not isinstance(evt.get("did"), str) or not isinstance(evt.get("kind"), str):
                raise ValueError("missing did/kind")
        except (orjson.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
            self.stats.dlq += 1
            self._produce(
                self.cfg.dlq_topic,
                None,
                raw[:DLQ_MAX_RAW_BYTES],
                [
                    *headers,
                    ("error", repr(exc).encode()[:500]),
                    ("original_size", str(len(raw)).encode()),
                ],
                self._dlq_delivery,
            )
            return
        seq = self.tracker.register(time_us)
        self.stats.last_time_us = time_us
        if len(raw) > self.cfg.max_message_bytes:
            self._dead_letter_oversize(raw, "exceeds_max_message_bytes")
            self.tracker.ack(seq)
            return
        self._produce(
            self.cfg.topic, event_id(evt).encode(), raw, headers, self._event_delivery(seq)
        )

    # ---- loops -------------------------------------------------------------------------

    def _url(self, base: str, cursor: int | None) -> str:
        """Jetstream URL, with ?cursor= when resuming."""
        return base if cursor is None else f"{base}?cursor={cursor}"

    async def ws_loop(self) -> None:
        """Read Jetstream; on errors back off, rotate hosts and resume from the cursor."""
        backoff = self.cfg.backoff_initial_s
        host_idx = 0
        while not self.stop.is_set():
            base = self.cfg.jetstream_urls[host_idx % len(self.cfg.jetstream_urls)]
            safe = self.tracker.safe_time_us or load_cursor(self.cfg.cursor_path)
            cursor = None if safe is None else safe - self.cfg.cursor_rewind_us
            url = self._url(base, cursor)
            connected_at = time.monotonic()
            try:
                async with websockets.connect(
                    url,
                    max_size=None,
                    open_timeout=10,
                    ping_interval=10,
                    close_timeout=2,
                    ping_timeout=10,
                ) as ws:
                    log_event(log, "connected", url=url)
                    while not self.stop.is_set():
                        try:
                            frame = await asyncio.wait_for(ws.recv(decode=False), timeout=1.0)
                        except TimeoutError:
                            continue
                        self.handle_frame(
                            frame if isinstance(frame, bytes) else frame.encode(), now_us()
                        )
            except (OSError, websockets.WebSocketException, TimeoutError) as exc:
                self.stats.reconnects += 1
                if time.monotonic() - connected_at > self.cfg.stable_connection_s:
                    backoff = self.cfg.backoff_initial_s
                delay = min(backoff, self.cfg.backoff_max_s) * random.uniform(0.5, 1.0)
                log_event(
                    log, "disconnected", error=repr(exc), retry_in_s=round(delay, 2), host=base
                )
                host_idx += 1
                backoff *= 2
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.stop.wait(), timeout=delay)

    async def probe_loop(self) -> None:
        """Periodically send a uniquely tagged probe post to measure end-to-end latency."""
        interval = self.cfg.probe_interval_ms / 1000
        while not self.stop.is_set():
            # Event time = newest *real* event time, so probes never advance the watermark
            # past real data (e.g. while the websocket is down and a backfill is pending).
            if self.stats.last_time_us:
                ts = now_us()
                probe = make_probe(seq=ts, time_us=self.stats.last_time_us)
                self._produce(
                    self.cfg.topic,
                    event_id(probe).encode(),
                    orjson.dumps(probe),
                    [("ingest_ts_us", str(ts).encode())],
                    self._probe_delivery,
                )
                self.stats.probes += 1
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop.wait(), timeout=interval)

    async def housekeeping_loop(self) -> None:
        """Every 100 ms: serve Kafka callbacks, touch the heartbeat, save the cursor, log stats."""
        last_save = last_stats = time.monotonic()
        last_in = 0
        while not self.stop.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop.wait(), timeout=0.1)
            self.kafka.poll(0)
            self._heartbeat()
            t = time.monotonic()
            if t - last_save >= self.cfg.cursor_save_interval_s:
                self._save_cursor()
                last_save = t
            if t - last_stats >= self.cfg.stats_interval_s:
                s = self.stats
                lag_ms = (now_us() - s.last_time_us) / 1000 if s.last_time_us else None
                log_event(
                    log,
                    "stats",
                    eps=round((s.events_in - last_in) / (t - last_stats), 1),
                    events_in=s.events_in,
                    delivered=s.delivered,
                    dlq=s.dlq,
                    oversize=s.oversize,
                    delivery_retries=s.delivery_retries,
                    probes=s.probes,
                    reconnects=s.reconnects,
                    in_flight=self.tracker.in_flight,
                    source_lag_ms=lag_ms,
                    cursor=self.tracker.safe_time_us,
                )
                last_in, last_stats = s.events_in, t

    def _heartbeat(self) -> None:
        """Touch the heartbeat file the container healthcheck watches."""
        # Healthcheck: fresh mtime = event loop alive. Kept out of /state (persistent volume).
        with open(HEARTBEAT_PATH, "w"):
            pass

    def _save_cursor(self) -> None:
        """Persist the safe cursor (only events Kafka has acknowledged)."""
        if self.tracker.safe_time_us is not None:
            save_cursor(self.cfg.cursor_path, self.tracker.safe_time_us)

    async def run(self) -> None:
        """Run all loops until stopped, then flush Kafka and save the final cursor."""
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.stop.set)
        log_event(
            log,
            "starting",
            topic=self.cfg.topic,
            resume_cursor=load_cursor(self.cfg.cursor_path),
            rewind_s=self.cfg.cursor_rewind_us / 1e6,
        )
        tasks = [self.ws_loop(), self.housekeeping_loop()]
        if self.cfg.probe_interval_ms > 0:
            tasks.append(self.probe_loop())
        await asyncio.gather(*tasks)
        remaining = self.kafka.flush(30)
        self._save_cursor()
        log_event(
            log,
            "stopped",
            unflushed=remaining,
            cursor=self.tracker.safe_time_us,
            events_in=self.stats.events_in,
            delivered=self.stats.delivered,
        )


def main() -> None:
    """Entry point: run the producer until SIGTERM/SIGINT."""
    asyncio.run(JetstreamProducer(ProducerConfig()).run())


if __name__ == "__main__":
    main()
