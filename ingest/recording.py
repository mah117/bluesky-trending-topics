"""Recording format shared by the recorder, replayer, oracle and tests.

A recording is a zstd-compressed text file, one frame per line: `<ingest_us>\\t<raw json>`.
`ingest_us` is the wall-clock receive time, kept so the replayer can reproduce real pacing.
Recordings live under data/ and are never committed (they contain public user content).
"""

from __future__ import annotations

import io
from collections.abc import Iterator
from dataclasses import dataclass
from typing import cast

import zstandard


@dataclass(frozen=True)
class Frame:
    ingest_us: int
    raw: bytes


class RecordingWriter:
    def __init__(self, path: str) -> None:
        """Open a zstd-compressed recording file for writing."""
        self._fh = open(path, "wb")  # noqa: SIM115 - closed in close()
        self._zw = zstandard.ZstdCompressor(level=6).stream_writer(self._fh)
        self.frames = 0

    def write(self, frame: Frame) -> None:
        """Append one frame as an `ingest_us<TAB>raw` line."""
        self._zw.write(b"%d\t%s\n" % (frame.ingest_us, frame.raw))
        self.frames += 1

    def close(self) -> None:
        """Flush the zstd stream and close the file."""
        self._zw.close()  # type: ignore[no-untyped-call]  # also closes the file


def read_frames(path: str) -> Iterator[Frame]:
    """Yield (ingest_us, raw) frames from a recording file."""
    with open(path, "rb") as fh:
        stream = zstandard.ZstdDecompressor().stream_reader(fh)
        for line in io.BufferedReader(cast(io.RawIOBase, stream)):
            ts, _, raw = line.rstrip(b"\n").partition(b"\t")
            yield Frame(int(ts), raw)
