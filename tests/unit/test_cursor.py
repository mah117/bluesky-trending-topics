from pathlib import Path

from ingest.cursor import CursorTracker, load_cursor, save_cursor


def test_cursor_only_advances_over_contiguous_acks() -> None:
    """The cursor only moves past events once every earlier event is acked."""
    t = CursorTracker()
    seqs = [t.register(time_us) for time_us in (100, 200, 300, 400)]
    assert t.safe_time_us is None
    t.ack(seqs[2])  # out-of-order ack (different partition) must not move the cursor
    assert t.safe_time_us is None
    t.ack(seqs[0])
    assert t.safe_time_us == 100
    t.ack(seqs[1])  # fills the gap: 0,1,2 all delivered
    assert t.safe_time_us == 300
    assert t.in_flight == 1
    t.ack(seqs[3])
    assert t.safe_time_us == 400
    assert t.in_flight == 0


def test_duplicate_and_unknown_acks_are_ignored() -> None:
    """Repeated or unknown acks don't move the cursor."""
    t = CursorTracker()
    a = t.register(1)
    t.ack(a)
    t.ack(a)
    t.ack(999)
    assert t.safe_time_us == 1


def test_cursor_file_roundtrip_and_corruption(tmp_path: Path) -> None:
    """The cursor file round-trips, and a corrupt file reads as None."""
    p = str(tmp_path / "cursor.json")
    assert load_cursor(p) is None
    save_cursor(p, 1797730000000000)
    assert load_cursor(p) == 1797730000000000
    Path(p).write_text("{not json")
    assert load_cursor(p) is None
