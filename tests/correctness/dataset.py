"""Build the correctness-test message sequence: a real recorded slice plus known injections.

Phase 1 (replayed paced, while Spark runs):
  base         every recorded event in the slice, in Jetstream order
  dup_exact    exact re-sends of base events, arriving 1-60 s later (producer retry/rewind)
  dup_shifted  same event_id, time_us moved by up to +/-500 ms, arriving 1-30 s later
               (the same commit delivered by another Jetstream instance after failover)
  late_within  base posts with hashtags moved 30-90 s later in arrival order (late, but
               inside the 2-minute watermark: must be counted)
Phase 2 (sent only after Spark has consumed phase 1, so the watermark is known exactly):
  late_beyond  new posts with event time 5-10 min behind the max: must be DROPPED
  late_ok      new posts with event time 10-60 s behind the max: must be counted
  stale_dup    re-sends of phase-1 events older than the watermark: dropped
"""

from __future__ import annotations

import random
from typing import Any

import orjson

from ingest.recording import read_frames
from tests.correctness.oracle import Message

SECOND_US = 1_000_000


def _is_tagged_post(evt: dict[str, Any]) -> bool:
    """True for a newly created post that has at least one hashtag."""
    c = evt.get("commit") or {}
    rec = c.get("record") or {}
    return (
        evt.get("kind") == "commit"
        and c.get("collection") == "app.bsky.feed.post"
        and c.get("operation") == "create"
        and bool(rec.get("facets") or rec.get("tags"))
    )


def _synthetic_post(i: int, time_us: int, tag: str) -> dict[str, Any]:
    """A synthetic post with one hashtag (used for late-event injections)."""
    return {
        "did": f"did:plc:correctnesstest{i:05d}",
        "time_us": time_us,
        "kind": "commit",
        "commit": {
            "rev": f"synthrev{i:06d}",
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": f"synthrkey{i:06d}",
            "record": {
                "$type": "app.bsky.feed.post",
                "text": f"#{tag}",
                "langs": ["en"],
                "tags": [tag, "bluesky"],
                "embed": {
                    "$type": "app.bsky.embed.external",
                    "external": {"uri": "https://www.example.com/x", "title": "t"},
                },
            },
        },
    }


def build(recording: str, minutes: float, seed: int = 42) -> tuple[list[Message], list[Message]]:
    """Build the test messages: a real slice plus seeded duplicates and late events."""
    rng = random.Random(seed)
    frames = []
    for f in read_frames(recording):
        if frames and f.ingest_us - frames[0].ingest_us > minutes * 60 * SECOND_US:
            break
        frames.append(f)
    base = [Message(orjson.loads(f.raw), f.ingest_us, 1, "base") for f in frames]
    tagged = [i for i, m in enumerate(base) if _is_tagged_post(m.evt)]

    phase1: list[Message] = []
    late_idx = set(rng.sample(tagged, 400))
    for i, m in enumerate(base):
        if i in late_idx:
            delay = rng.randint(30, 90) * SECOND_US
            phase1.append(Message(m.evt, m.arrival_us + delay, 1, "late_within"))
        else:
            phase1.append(m)
    for i in rng.sample(range(len(base)), 1000) + rng.sample(tagged, 1000):
        m = base[i]
        phase1.append(Message(m.evt, m.arrival_us + rng.randint(1, 60) * SECOND_US, 1, "dup_exact"))
    for i in rng.sample(tagged, 300):
        m = base[i]
        shifted = {**m.evt, "time_us": m.time_us + rng.randint(-500_000, 500_000)}
        phase1.append(
            Message(shifted, m.arrival_us + rng.randint(1, 30) * SECOND_US, 1, "dup_shifted")
        )
    # Arrival order; injections never arrive after the end of the slice.
    end = base[-1].arrival_us
    phase1 = sorted(
        (Message(m.evt, min(m.arrival_us, end), m.phase, m.label) for m in phase1),
        key=lambda m: m.arrival_us,
    )

    max_t = max(m.time_us for m in phase1)
    phase2: list[Message] = []
    for i in range(200):
        t = max_t - rng.randint(300, 600) * SECOND_US
        phase2.append(
            Message(_synthetic_post(i, t, f"zzlatebeyond{i % 20}"), end, 2, "late_beyond")
        )
    for i in range(200, 300):
        t = max_t - rng.randint(10, 60) * SECOND_US
        phase2.append(Message(_synthetic_post(i, t, f"zzlateok{i % 10}"), end, 2, "late_ok"))
    old = [m for m in base if m.time_us < max_t - 200 * SECOND_US]
    for m in rng.sample(old, 200):
        phase2.append(Message(m.evt, end, 2, "stale_dup"))
    rng.shuffle(phase2)
    return phase1, phase2
