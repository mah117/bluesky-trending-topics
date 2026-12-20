import pytest

from streaming.parsing import extract, normalize_domain, normalize_langs, normalize_tag


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Bluesky", "bluesky"),
        ("#Bluesky", "bluesky"),
        ("##double", "double"),
        ("\uff03FullWidth", "fullwidth"),  # full-width number sign
        ("\uff22\uff4c\uff55\uff45", "blue"),  # full-width letters fold via NFKC
        ("Stra\u00dfe", "strasse"),  # casefold, not lower()
        ("cafe\u0301", "caf\u00e9"),  # decomposed accent composes under NFKC
        ("zero\u200bwidth", "zerowidth"),
        ("\ufeffbom", "bom"),
        ("tag!", "tag"),
        ("tag\u2026", "tag"),  # trailing ellipsis (NFKC -> '...')
        (
            "\u0634\u0628\u06a9\u0647\u200c\u0647\u0627",
            "\u0634\u0628\u06a9\u0647\u200c\u0647\u0627",
        ),
        ("\U0001f469\u200d\U0001f4bb", "\U0001f469\u200d\U0001f4bb"),  # ZWJ emoji kept
        ("\u65e5\u672c\u8a9e", "\u65e5\u672c\u8a9e"),
        ("snake_case_", "snake_case_"),  # underscore is Pc, not stripped
        ("#", None),
        ("   ", None),
        ("two words", None),
        ("!!!", None),
        ("a" * 641, None),
        (None, None),
        (42, None),
    ],
)
def test_normalize_tag(raw: object, expected: str | None) -> None:
    """Hashtag normalization: NFKC, casefold, strip '#', reject junk."""
    assert normalize_tag(raw) == expected


def test_turkish_dotted_capital_i_is_locale_independent() -> None:
    """Turkish dotted I normalizes the same way in every locale."""
    # Documented behavior: casefold is locale-independent, so U+0130 keeps a combining dot.
    assert normalize_tag("\u0130stanbul") == "i\u0307stanbul"
    assert normalize_tag("ISTANBUL") == "istanbul"


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("https://www.bbc.co.uk/news/1", "bbc.co.uk"),
        ("https://news.bbc.co.uk", "bbc.co.uk"),
        ("HTTPS://WWW.EXAMPLE.COM", "example.com"),
        ("http://example.com:8080/x?y=1#z", "example.com"),
        ("https://user:pw@example.com/", "example.com"),
        ("https://example.com./", "example.com"),
        ("https://xn--mnchen-3ya.de/", "m\u00fcnchen.de"),
        ("https://m\u00fcnchen.de/", "m\u00fcnchen.de"),
        ("https://M\u00dcNCHEN.DE/", "m\u00fcnchen.de"),
        ("https://example\u3002com/", "example.com"),  # ideographic full stop
        ("https://foo.bsky.social/", "bsky.social"),
        ("https://user.github.io/", "github.io"),  # ICANN-only suffixes
        ("https://youtu.be/abc", "youtu.be"),
        ("https://192.168.0.1/admin", "192.168.0.1"),
        ("https://[::1]:443/", "::1"),
        ("ftp://example.com", None),
        ("mailto:a@example.com", None),
        ("example.com", None),  # no scheme
        ("https://localhost/", None),  # no public suffix
        ("https://com/", None),
        ("https://exa mple.com/", None),
        ("https://xn--zz.com/", None),  # undecodable punycode
        ("https://[invalid/", None),
        ("", None),
        (None, None),
    ],
)
def test_normalize_domain(uri: object, expected: str | None) -> None:
    """Domain normalization: registrable domain (eTLD+1), punycode, no IPs."""
    assert normalize_domain(uri) == expected


@pytest.mark.parametrize(
    ("langs", "expected"),
    [
        (["en"], ["en"]),
        (["en-US", "en-GB"], ["en"]),
        (["pt_BR"], ["pt"]),
        (["JA"], ["ja"]),
        (["en", "es"], ["en", "es"]),
        (["fil"], ["fil"]),
        ([" de "], ["de"]),
        ([], ["und"]),
        (None, ["und"]),
        ("en", ["und"]),  # wrong type
        (["", "x-klingon", "12"], ["und"]),
        (["english"], ["und"]),
        ([None, 5, "fr"], ["fr"]),
    ],
)
def test_normalize_langs(langs: object, expected: list[str]) -> None:
    """Language normalization: primary subtag, lowercase, 'und' when missing."""
    assert normalize_langs(langs) == expected


def test_extract_real_shaped_post() -> None:
    """Realistic post: facet and field tags merge and dedupe; links reduce to one domain."""
    record = {
        "$type": "app.bsky.feed.post",
        "text": "x",
        "langs": ["en"],
        "tags": ["PrivateJet", "extra"],
        "embed": {
            "$type": "app.bsky.embed.external",
            "external": {"uri": "https://www.avocolab.com/flights/jet/N350XX", "title": "t"},
        },
        "facets": [
            {
                "features": [
                    {"$type": "app.bsky.richtext.facet#link", "uri": "https://avocolab.com/x"}
                ],
                "index": {"byteStart": 0, "byteEnd": 1},
            },
            {"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "JetTracker"}]},
            {"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "privatejet"}]},
            {"features": [{"$type": "app.bsky.richtext.facet#mention", "did": "did:plc:x"}]},
        ],
    }
    out = extract(record)
    assert out.tags == ["jettracker", "privatejet", "extra"]
    assert out.domains == ["avocolab.com"]
    assert out.langs == ["en"]


def test_extract_record_with_media_embed_and_garbage() -> None:
    """Links inside recordWithMedia embeds count; garbage fields are ignored."""
    record = {
        "embed": {
            "$type": "app.bsky.embed.recordWithMedia",
            "media": {
                "$type": "app.bsky.embed.external",
                "external": {"uri": "https://a.nytimes.com"},
            },
        },
        "facets": [None, {"features": "nope"}, {"features": [None, {"$type": 3}]}],
        "tags": "notalist",
    }
    out = extract(record)
    assert out == type(out)(tags=[], domains=["nytimes.com"], langs=["und"])


def test_extract_empty_record() -> None:
    """An empty record yields no tags or domains and language 'und'."""
    out = extract({})
    assert (out.tags, out.domains, out.langs) == ([], [], ["und"])
