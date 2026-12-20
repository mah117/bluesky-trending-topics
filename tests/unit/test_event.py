from ingest.event import event_id, make_probe


def _commit(time_us: int, rev: str = "3n52szyod6323") -> dict[str, object]:
    return {
        "did": "did:plc:abc",
        "time_us": time_us,
        "kind": "commit",
        "commit": {
            "rev": rev,
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": "3n52szyoaad23",
        },
    }


def test_commit_id_ignores_time_us() -> None:
    # Two Jetstream instances stamp different time_us for the same commit.
    assert event_id(_commit(1)) == event_id(_commit(2))


def test_commit_id_depends_on_rev() -> None:
    assert event_id(_commit(1, "a")) != event_id(_commit(1, "b"))


def test_delete_differs_from_create() -> None:
    c = _commit(1)
    d = {**c, "commit": {**c["commit"], "operation": "delete"}}  # type: ignore[dict-item]
    assert event_id(c) != event_id(d)


def test_identity_uses_seq() -> None:
    a = {"did": "did:plc:x", "kind": "identity", "time_us": 1, "identity": {"seq": 7}}
    b = {**a, "time_us": 99}
    assert event_id(a) == event_id(b)
    assert len(event_id(a)) == 32


def test_probes_are_unique() -> None:
    assert event_id(make_probe(1, 10)) != event_id(make_probe(2, 10))
