"""Record a slice of live Jetstream traffic to a recording file.

uv run python -m ingest.recorder --seconds 600 --out data/recordings/slice.jsonl.zst
"""

from __future__ import annotations

import argparse
import asyncio
import os
import time

import websockets

from ingest.logutil import get_logger, log_event
from ingest.recording import Frame, RecordingWriter

log = get_logger("recorder")
DEFAULT_URL = "wss://jetstream2.us-east.bsky.network/subscribe"


async def record(url: str, seconds: float, out: str) -> int:
    """Record raw Jetstream frames with their arrival time to a zstd file for `seconds`."""
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    writer = RecordingWriter(out)
    deadline = time.monotonic() + seconds
    last_log = time.monotonic()
    try:
        async with websockets.connect(url, max_size=None, ping_interval=20) as ws:
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    frame = await asyncio.wait_for(ws.recv(decode=False), timeout=remaining)
                except TimeoutError:
                    break
                raw = frame if isinstance(frame, bytes) else frame.encode()
                writer.write(Frame(time.time_ns() // 1000, raw))
                if time.monotonic() - last_log >= 10:
                    log_event(log, "recording", frames=writer.frames, path=out)
                    last_log = time.monotonic()
    finally:
        writer.close()
    log_event(log, "recorded", frames=writer.frames, seconds=seconds, path=out)
    return writer.frames


def main() -> None:
    """CLI: record live Jetstream to a file."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--url", default=DEFAULT_URL)
    ap.add_argument("--seconds", type=float, default=600)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    asyncio.run(record(args.url, args.seconds, args.out))


if __name__ == "__main__":
    main()
