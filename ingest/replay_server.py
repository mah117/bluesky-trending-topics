"""Jetstream-compatible websocket server that serves a recording in real time (chaos tests).

The real producer runs unchanged against it (JETSTREAM_URLS=ws://jetstream-replay:6008/subscribe)
so cursor persistence, rewind, reconnects and probes are all exercised, while the event set is
known exactly (ground truth for the oracle).

Timeline: event i is "published" at start_us + (time_us_i - first_time_us) / speed, and its
time_us is rewritten to that publish time, so windows line up with wall-clock time.
- `?cursor=C` replays every published event with time_us >= C immediately, then continues
  live, like Jetstream.
- No cursor: starts from the FIRST event (deviation from Jetstream, which starts live), so the
  producer's first connection receives the whole recording regardless of when it connects.
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import time
from urllib.parse import parse_qs, urlsplit

import orjson
from websockets.asyncio.server import ServerConnection, serve

from ingest.logutil import get_logger, log_event
from ingest.recording import read_frames

log = get_logger("replay_server")


class Timeline:
    def __init__(self, path: str, minutes: float, start_us: int, speed: float) -> None:
        """Load up to `minutes` of a recording and re-anchor its times to start at start_us."""
        self.times: list[int] = []
        self.raws: list[bytes] = []
        first: int | None = None
        for f in read_frames(path):
            t = int(orjson.loads(f.raw)["time_us"])
            first = t if first is None else first
            if t - first > minutes * 60e6:
                break
            self.times.append(start_us + int((t - first) / speed))
            self.raws.append(f.raw)
        self.offset_note = {
            "start_us": start_us,
            "first_time_us": first,
            "speed": speed,
            "events": len(self.times),
        }

    def frame(self, i: int) -> bytes:
        """Event i with time_us rewritten onto the replay timeline."""
        evt = orjson.loads(self.raws[i])
        evt["time_us"] = self.times[i]
        return orjson.dumps(evt)


async def stream(ws: ServerConnection, tl: Timeline) -> None:
    """Serve one websocket client from its ?cursor= position, pacing frames by their time_us."""
    query = parse_qs(urlsplit(ws.request.path if ws.request else "").query)
    cursor = int(query["cursor"][0]) if "cursor" in query else None
    i = 0 if cursor is None else bisect.bisect_left(tl.times, cursor)
    log_event(log, "client_connected", cursor=cursor, start_index=i)
    sent = 0
    while i < len(tl.times):
        wait_s = (tl.times[i] - time.time_ns() // 1000) / 1e6
        if wait_s > 0:
            await asyncio.sleep(wait_s)
        await ws.send(tl.frame(i))
        i += 1
        sent += 1
    log_event(log, "recording_exhausted", sent=sent)
    await ws.wait_closed()


async def main_async(args: argparse.Namespace) -> None:
    """Load the timeline and serve websocket clients forever."""
    start_us = args.start_us or time.time_ns() // 1000
    tl = Timeline(args.recording, args.minutes, start_us, args.speed)
    log_event(log, "serving", port=args.port, **tl.offset_note)
    async with serve(lambda ws: stream(ws, tl), "0.0.0.0", args.port, max_size=None):
        await asyncio.Future()


def main() -> None:
    """CLI: serve a recording as a Jetstream-compatible websocket."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("recording")
    ap.add_argument("--minutes", type=float, default=20)
    ap.add_argument("--port", type=int, default=6008)
    ap.add_argument("--speed", type=float, default=1.0)
    ap.add_argument("--start-us", type=int, default=0, help="timeline anchor (default: now)")
    asyncio.run(main_async(ap.parse_args()))


if __name__ == "__main__":
    main()
