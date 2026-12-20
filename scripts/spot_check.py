"""Spot-check Postgres aggregates against raw Kafka events using deliberately simple logic.

The recount does NOT use streaming.parsing: it matches raw facets/tags/links/langs with plain
string rules, so it independently checks the whole Kafka -> Spark -> Postgres path for the
top-N keys of one closed window per table.

    uv run python scripts/spot_check.py --minutes-ago 8 --top 8
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit

from confluent_kafka import Consumer, TopicPartition

Record = dict[str, Any]


def pg_top(table: str, ws: int, we: int, top: int) -> list[tuple[str, int]]:
    """Top-N keys of one window from Postgres (via psql)."""
    sql = (
        f"select key, count from {table} where window_start = to_timestamp({ws}) "
        f"and window_end = to_timestamp({we}) and key not like '\\_\\_probe%' "
        f"order by count desc, key limit {top}"
    )
    out = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "trends",
            "-d",
            "trends",
            "-Atc",
            sql,
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [(ln.rsplit("|", 1)[0], int(ln.rsplit("|", 1)[1])) for ln in out.strip().splitlines()]


def raw_posts(bootstrap: str, topic: str, ws: int, we: int) -> dict[str, tuple[int, Record]]:
    """Distinct (by Kafka key = event_id) created posts with time_us in [ws, we)."""
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"spot-{time.time_ns()}",
            "enable.auto.commit": False,
        }
    )
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    start = c.offsets_for_times([TopicPartition(topic, p, (ws - 180) * 1000) for p in parts])
    ends = {p: c.get_watermark_offsets(TopicPartition(topic, p))[1] for p in parts}
    c.assign(start)
    done = {tp.partition for tp in start if tp.offset < 0 or tp.offset >= ends[tp.partition]}
    posts: dict[str, tuple[int, Record]] = {}
    while len(done) < len(parts):
        for m in c.consume(5000, timeout=5):
            if m.error():
                continue
            e = json.loads(m.value())
            cm = e.get("commit") or {}
            if (
                ws * 10**6 <= e["time_us"] < we * 10**6
                and e["kind"] == "commit"
                and cm.get("collection") == "app.bsky.feed.post"
                and cm.get("operation") == "create"
                and not e["did"].startswith("did:probe:")
            ):
                posts[m.key().decode()] = (e["time_us"], cm.get("record") or {})
            if m.offset() + 1 >= ends[m.partition()]:
                done.add(m.partition())
    c.close()
    return posts


def _features(rec: Record) -> list[Record]:
    """All facet features of a record."""
    return [f for facet in rec.get("facets") or [] for f in facet.get("features") or []]


def has_tag(rec: Record, key: str) -> bool:
    """Whether a post contains this hashtag (independent simple rule)."""
    tags = [f.get("tag", "") for f in _features(rec) if f.get("$type", "").endswith("#tag")]
    tags += [t for t in rec.get("tags") or [] if isinstance(t, str)]
    return any(t.lower().lstrip("#") == key for t in tags)


def has_domain(rec: Record, key: str) -> bool:
    """Whether a post links to this domain (independent simple rule)."""
    uris = [f.get("uri", "") for f in _features(rec) if f.get("$type", "").endswith("#link")]
    embed = rec.get("embed") or {}
    for e in (embed, embed.get("media") or {}):
        if isinstance(e.get("external"), dict):
            uris.append(e["external"].get("uri", ""))
    for u in uris:
        try:
            host = (urlsplit(u).hostname or "").rstrip(".")
        except ValueError:
            continue
        if host == key or host.endswith("." + key):
            return True
    return False


def has_lang(rec: Record, key: str) -> bool:
    """Whether a post is in this language (independent simple rule)."""
    langs = [x for x in rec.get("langs") or [] if isinstance(x, str)]
    if key == "und":
        return not langs
    return any(x.lower().replace("_", "-").split("-")[0] == key for x in langs)


def main() -> None:
    """CLI: recount a closed window's top keys from raw Kafka and compare to Postgres."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--topic", default="jetstream.events")
    ap.add_argument("--minutes-ago", type=int, default=8, help="window start, minutes back")
    ap.add_argument("--top", type=int, default=8)
    args = ap.parse_args()
    ws = (int(time.time()) // 60 - args.minutes_ago) * 60
    checks: list[tuple[str, int, Callable[[Record, str], bool]]] = [
        ("hashtag_counts_1m", 60, has_tag),
        ("hashtag_counts_5m", 300, has_tag),
        ("domain_counts_5m", 300, has_domain),
        ("lang_counts_5m", 300, has_lang),
    ]
    posts = raw_posts(args.bootstrap, args.topic, ws, ws + 300)
    mismatches = 0
    for table, size, match in checks:
        window = [r for t, r in posts.values() if t < (ws + size) * 10**6]
        print(
            f"{table}  window [{time.strftime('%H:%M', time.gmtime(ws))}, +{size // 60}m) UTC"
            f"  posts={len(window)}"
        )
        for key, n in pg_top(table, ws, ws + size, args.top):
            raw = sum(1 for r in window if match(r, key))
            ok = raw == n
            mismatches += not ok
            print(f"    {key:<28} postgres={n:<5} raw={raw:<5} {'OK' if ok else 'MISMATCH'}")
    print(f"mismatches: {mismatches}")
    raise SystemExit(1 if mismatches else 0)


if __name__ == "__main__":
    main()
