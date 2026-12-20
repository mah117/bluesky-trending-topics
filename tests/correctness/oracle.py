"""Independent batch oracle: exact expected aggregates for a known message sequence.

Pure Python, no Spark. Given messages in Kafka arrival order, it applies the semantics the job
promises (docs/DECISIONS.md D-011, D-012):
  1. an event is dropped as late if event_time < watermark, where the watermark is the max
     event time seen in *earlier phases* minus the delay (see `Phase` below);
  2. otherwise the first copy of each event_id is kept, and later copies are dropped;
  3. created posts are counted per (window, key) in 1-minute tumbling and 5-minute/1-minute
     sliding windows.
Normalization reuses streaming.parsing on purpose: it is unit-tested separately, while this
oracle checks the streaming semantics (dedup, windows, lateness, sink idempotency).
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from ingest.event import event_id
from streaming.parsing import extract

MINUTE_US = 60_000_000
Key = tuple[datetime, datetime, str]


@dataclass(frozen=True)
class Message:
    evt: dict[str, Any]
    arrival_us: int  # position in the replay timeline (drives pacing and ordering)
    phase: int  # 1 = main stream; 2 = injected after Spark has caught up on phase 1
    label: str  # base | dup_exact | dup_shifted | late_within | late_beyond | ...

    @property
    def event_id(self) -> str:
        """This message's event_id (same function the producer uses)."""
        return event_id(self.evt)

    @property
    def time_us(self) -> int:
        """This message's event time."""
        return int(self.evt["time_us"])


@dataclass
class OracleResult:
    tables: dict[str, Counter[Key]] = field(default_factory=dict)
    dropped_late: list[Message] = field(default_factory=list)
    dropped_dup: int = 0
    counted_events: int = 0
    max_first_copy_lateness_s: float = 0.0  # phase 1 only; must stay well below the delay


def _ts(us: int) -> datetime:
    """Microseconds -> UTC datetime."""
    return datetime.fromtimestamp(us / 1e6, tz=UTC)


def _is_post(evt: dict[str, Any]) -> bool:
    """True for a newly created post."""
    c = evt.get("commit") or {}
    return (
        evt.get("kind") == "commit"
        and c.get("collection") == "app.bsky.feed.post"
        and c.get("operation") == "create"
    )


def compute(messages: list[Message], delay_us: int) -> OracleResult:
    """Messages must be in arrival order. Phase 1 must be free of beyond-watermark lateness
    by construction (asserted): within a phase, Spark's batch boundaries are not
    deterministic, so only phase boundaries are used to advance the oracle's watermark."""
    res = OracleResult(
        tables={
            t: Counter()
            for t in (
                "hashtag_counts_1m",
                "hashtag_counts_5m",
                "domain_counts_5m",
                "lang_counts_5m",
            )
        }
    )
    seen: set[str] = set()
    max_t = 0
    phase_max: dict[int, int] = {}
    for m in messages:
        watermark = max((v for p, v in phase_max.items() if p < m.phase), default=0) - delay_us
        t = m.time_us
        if m.phase == 1 and m.event_id not in seen:
            res.max_first_copy_lateness_s = max(
                res.max_first_copy_lateness_s, (max_t - t) / 1e6 if max_t else 0.0
            )
        if t < watermark:
            res.dropped_late.append(m)
            continue
        max_t = max(max_t, t)
        phase_max[m.phase] = max(phase_max.get(m.phase, 0), t)
        if m.event_id in seen:
            res.dropped_dup += 1
            continue
        seen.add(m.event_id)
        if not _is_post(m.evt):
            continue
        res.counted_events += 1
        x = extract(m.evt["commit"].get("record") or {})
        minute = t - t % MINUTE_US
        for tag in x.tags:
            res.tables["hashtag_counts_1m"][(_ts(minute), _ts(minute + MINUTE_US), tag)] += 1
        for k in range(5):
            ws = minute - k * MINUTE_US
            w = (_ts(ws), _ts(ws + 5 * MINUTE_US))
            for tag in x.tags:
                res.tables["hashtag_counts_5m"][(*w, tag)] += 1
            for d in x.domains:
                res.tables["domain_counts_5m"][(*w, d)] += 1
            for lang in x.langs:
                res.tables["lang_counts_5m"][(*w, lang)] += 1
    return res
