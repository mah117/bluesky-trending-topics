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


def test_identity_ignores_relay_specific_seq_and_cursor() -> None:
    # Real pair observed on jetstream2.us-east vs jetstream2.us-west (2026-12-20).
    east = {
        "did": "did:plc:r5gyc6bbjl5yuuvw6h63iyqt",
        "time_us": 1797730648883493,
        "cursor": 29066998304,
        "kind": "identity",
        "identity": {
            "did": "did:plc:r5gyc6bbjl5yuuvw6h63iyqt",
            "seq": 36668453439,
            "time": "2026-12-20T01:37:28.681Z",
        },
    }
    west = {
        **east,
        "time_us": 1797730648928333,
        "cursor": 30053081915,
        "identity": {**east["identity"], "seq": 36668960612},  # type: ignore[dict-item]
    }
    assert event_id(east) == event_id(west)
    assert len(event_id(east)) == 32


def test_identity_differs_when_payload_differs() -> None:
    a = {"did": "did:plc:x", "kind": "account", "account": {"active": True, "time": "t1"}}
    b = {"did": "did:plc:x", "kind": "account", "account": {"active": False, "time": "t1"}}
    assert event_id(a) != event_id(b)


def test_probes_are_unique() -> None:
    assert event_id(make_probe(1, 10)) != event_id(make_probe(2, 10))
