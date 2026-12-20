from typing import Any

import orjson

from ingest.config import ProducerConfig
from ingest.producer import JetstreamProducer


class StubKafka:
    def __init__(self) -> None:
        """Start with no sent messages."""
        self.sent: list[dict[str, Any]] = []

    def produce(self, topic: str, **kw: Any) -> None:
        """Record a message instead of sending it."""
        self.sent.append({"topic": topic, **kw})

    def poll(self, _timeout: float) -> int:
        """No-op poll (no callbacks to serve)."""
        return 0


def _producer() -> tuple[JetstreamProducer, StubKafka]:
    """A producer wired to a stub Kafka that records sent messages."""
    p = JetstreamProducer(ProducerConfig(bootstrap="unused:9092", max_message_bytes=1000))
    stub = StubKafka()
    p.kafka = stub  # type: ignore[assignment]
    return p, stub


def _frame(size: int) -> bytes:
    """A valid commit frame whose record holds a `size`-byte blob."""
    evt = {
        "did": "did:plc:x",
        "time_us": 1,
        "kind": "commit",
        "commit": {
            "collection": "x.big",
            "rkey": "r",
            "rev": "v",
            "operation": "create",
            "record": {"blob": "a" * size},
        },
    }
    return orjson.dumps(evt)


def test_oversize_frame_goes_to_dlq_summary_and_advances_cursor() -> None:
    """An oversize frame becomes a small DLQ summary and still advances the cursor."""
    p, stub = _producer()
    p.handle_frame(_frame(5000), ingest_us=10)
    assert p.stats.oversize == 1
    assert [m["topic"] for m in stub.sent] == ["jetstream.dlq"]
    summary = orjson.loads(stub.sent[0]["value"])
    assert summary["collection"] == "x.big" and summary["size_bytes"] > 5000
    assert p.tracker.safe_time_us == 1  # handled, so it does not block the cursor


def test_normal_frame_goes_to_events_topic_keyed_by_event_id() -> None:
    """A normal frame goes to the events topic, keyed by event_id, with the ingest header."""
    p, stub = _producer()
    p.handle_frame(_frame(10), ingest_us=10)
    assert stub.sent[0]["topic"] == "jetstream.events"
    assert len(stub.sent[0]["key"]) == 32
    assert dict(stub.sent[0]["headers"])["ingest_ts_us"] == b"10"


def test_malformed_frame_goes_to_dlq_truncated() -> None:
    """A malformed frame goes to the DLQ, truncated to 64 KiB."""
    p, stub = _producer()
    p.handle_frame(b"{not json" + b"x" * 100_000, ingest_us=10)
    assert p.stats.dlq == 1
    assert stub.sent[0]["topic"] == "jetstream.dlq"
    assert len(stub.sent[0]["value"]) == 64 * 1024
