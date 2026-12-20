"""Stable event identity for Jetstream messages.

The event ID must be identical for the same logical event no matter which Jetstream
instance delivered it or how many times it was replayed (cursor rewind after a restart).
``time_us`` is *not* stable across instances (each instance stamps its own), so it is not
part of the ID for commits. See docs/DECISIONS.md (D-004).
"""

from __future__ import annotations

import hashlib
from typing import Any

import orjson

PROBE_DID_PREFIX = "did:probe:"
PROBE_TAG_PREFIX = "__probe_"


def event_id(evt: dict[str, Any]) -> str:
    """Deterministic 128-bit hex ID for a Jetstream event.

    commit   -> did | commit | collection | rkey | rev | operation
    identity -> did | identity | canonical payload without `seq`
    account  -> did | account  | canonical payload without `seq`
    other    -> did | kind | time_us   (unknown kinds have no better stable field)

    `seq` is relay-specific: measured 0/701 matches between two Jetstream instances for the
    same identity event, while the payload (`time`, `handle`, `active`, `status`) matched.
    """
    did = str(evt.get("did", ""))
    kind = str(evt.get("kind", ""))
    if kind == "commit":
        c = evt.get("commit") or {}
        parts = [did, kind, c.get("collection"), c.get("rkey"), c.get("rev"), c.get("operation")]
    elif kind in ("identity", "account"):
        body = {k: v for k, v in (evt.get(kind) or {}).items() if k != "seq"}
        parts = [did, kind, orjson.dumps(body, option=orjson.OPT_SORT_KEYS).decode()]
    else:
        parts = [did, kind, evt.get("time_us")]
    raw = "|".join("" if p is None else str(p) for p in parts)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def make_probe(seq: int, time_us: int) -> dict[str, Any]:
    """A synthetic Jetstream-shaped post used to measure end-to-end latency.

    It travels the exact same path as real posts (Kafka -> Spark -> Postgres) and lands in
    its own unique hashtag row, so its Postgres write time is attributable to one event.
    Probes only feed the hashtag aggregates (the job skips them for domains/languages) and
    are excluded from every user-facing view.
    """
    return {
        "did": f"{PROBE_DID_PREFIX}{seq % 1000}",
        "time_us": time_us,
        "kind": "commit",
        "commit": {
            "rev": f"probe{seq}",
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": f"probe{seq}",
            "record": {
                "$type": "app.bsky.feed.post",
                "text": "",
                "tags": [f"{PROBE_TAG_PREFIX}{seq}"],
            },
        },
    }
