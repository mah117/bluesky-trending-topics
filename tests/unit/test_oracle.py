from datetime import UTC, datetime
from typing import Any

from tests.correctness.oracle import Message, compute

MIN = 60_000_000
T0 = 1_797_730_000 * 1_000_000 // MIN * MIN  # minute-aligned


def post(n: int, t: int, tags: list[str], langs: list[str] | None = None) -> dict[str, Any]:
    """A minimal post event with the given tags and languages."""
    return {
        "did": f"did:plc:u{n}",
        "time_us": t,
        "kind": "commit",
        "commit": {
            "rev": f"r{n}",
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": f"k{n}",
            "record": {"tags": tags, "langs": langs or ["en"]},
        },
    }


def ts(us: int) -> datetime:
    """Microseconds -> UTC datetime."""
    return datetime.fromtimestamp(us / 1e6, tz=UTC)


def test_duplicates_count_once_and_windows_are_correct() -> None:
    """The oracle counts duplicates once and puts posts in the right windows."""
    e = post(1, T0 + 5_000_000, ["A"])
    msgs = [
        Message(e, 1, 1, "base"),
        Message(e, 2, 1, "dup"),
        Message({**e, "time_us": e["time_us"] + 1}, 3, 1, "dup_shifted"),
    ]
    r = compute(msgs, 120 * 1_000_000)
    assert r.tables["hashtag_counts_1m"] == {(ts(T0), ts(T0 + MIN), "a"): 1}
    # sliding: the event belongs to the 5 windows starting T0-4m .. T0
    assert sorted(k[0] for k in r.tables["hashtag_counts_5m"]) == [
        ts(T0 - k * MIN) for k in range(4, -1, -1)
    ]
    assert r.dropped_dup == 2
    assert sum(r.tables["lang_counts_5m"].values()) == 5


def test_phase2_late_beyond_watermark_dropped_within_counted() -> None:
    """The oracle drops events later than the watermark and counts the ones within it."""
    delay = 120 * 1_000_000
    msgs = [
        Message(post(1, T0 + 10 * MIN, ["x"]), 1, 1, "base"),
        Message(post(2, T0 + 10 * MIN - 6 * MIN, ["beyond"]), 2, 2, "late_beyond"),
        Message(post(3, T0 + 10 * MIN - 30_000_000, ["within"]), 3, 2, "late_ok"),
    ]
    r = compute(msgs, delay)
    assert [m.label for m in r.dropped_late] == ["late_beyond"]
    keys = {k[2] for k in r.tables["hashtag_counts_1m"]}
    assert keys == {"x", "within"}


def test_non_posts_and_deletes_are_not_counted() -> None:
    """Likes and deletes are not counted as posts."""
    like = {
        "did": "did:plc:z",
        "time_us": T0,
        "kind": "commit",
        "commit": {
            "rev": "r",
            "operation": "create",
            "collection": "app.bsky.feed.like",
            "rkey": "k",
            "record": {},
        },
    }
    delete = post(9, T0, ["gone"])
    delete["commit"]["operation"] = "delete"
    r = compute([Message(like, 1, 1, "b"), Message(delete, 2, 1, "b")], 120 * 1_000_000)
    assert r.counted_events == 0
    assert all(not c for c in r.tables.values())
