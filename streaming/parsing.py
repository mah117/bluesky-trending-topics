"""Pure extraction and normalization of hashtags, link domains and languages from a post record.

These functions are the single source of truth for normalization: the Spark job calls them
inside an Arrow-backed UDF, and the batch oracle calls them directly. That shared code is
intentional: normalization is verified by unit tests (tests/unit), while the oracle
independently checks the *streaming* semantics (dedup, windows, watermark, sink idempotency).
Rules are documented in docs/DECISIONS.md (D-007..D-009).
"""

from __future__ import annotations

import ipaddress
import re
import unicodedata
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import tldextract

TAG_FEATURE = "app.bsky.richtext.facet#tag"
LINK_FEATURE = "app.bsky.richtext.facet#link"
EXTERNAL_EMBED = "app.bsky.embed.external"
RECORD_WITH_MEDIA_EMBED = "app.bsky.embed.recordWithMedia"

MAX_TAG_BYTES = 640  # app.bsky.richtext.facet#tag maxLength
UNDETERMINED_LANG = "und"

# Invisible characters that clients leak into tags; they never change meaning.
# ZWJ (U+200D) and ZWNJ (U+200C) are deliberately kept: emoji sequences and Persian/Indic
# scripts depend on them.
_INVISIBLE = dict.fromkeys(map(ord, "\u200b\u2060\ufeff\u00ad"))
_TRAILING_PUNCT_CATEGORIES = frozenset({"Po", "Pe", "Pf", "Pi"})
_IDEOGRAPHIC_DOTS = str.maketrans({"\u3002": ".", "\uff0e": ".", "\uff61": "."})
_LANG_RE = re.compile(r"^[a-z]{2,3}$")
_HOST_RE = re.compile(r"^[\w.-]+$")

_EXTRACT = tldextract.TLDExtract(suffix_list_urls=(), cache_dir=None)  # bundled PSL, no network


@dataclass(frozen=True)
class Extracted:
    tags: list[str]
    domains: list[str]
    langs: list[str]


def normalize_tag(raw: object) -> str | None:
    """NFKC, drop invisibles and leading '#', strip trailing punctuation, casefold."""
    if not isinstance(raw, str):
        return None
    s = unicodedata.normalize("NFKC", raw).translate(_INVISIBLE).strip()
    s = s.lstrip("#").strip()
    while s and unicodedata.category(s[-1]) in _TRAILING_PUNCT_CATEGORIES:
        s = s[:-1]
    s = unicodedata.normalize("NFKC", s.casefold())
    if not s or len(s.encode("utf-8")) > MAX_TAG_BYTES or any(c.isspace() for c in s):
        return None
    return s


def normalize_domain(uri: object) -> str | None:
    """Registrable domain (eTLD+1, ICANN suffixes only) of an http(s) URI, in Unicode form."""
    if not isinstance(uri, str):
        return None
    try:
        parts = urlsplit(uri.strip())
        host = parts.hostname
    except ValueError:
        return None
    if parts.scheme.lower() not in ("http", "https") or not host:
        return None
    host = unicodedata.normalize("NFKC", host.translate(_IDEOGRAPHIC_DOTS)).lower().strip(".")
    try:
        return str(ipaddress.ip_address(host))
    except ValueError:
        pass
    labels = []
    for label in host.split("."):
        if label.startswith("xn--"):
            try:
                label = label.encode("ascii").decode("idna")
            except UnicodeError:
                return None
        labels.append(label)
    host = ".".join(labels)
    if not _HOST_RE.match(host) or ".." in host:
        return None
    registrable = _EXTRACT(host).top_domain_under_public_suffix
    return registrable or None


def normalize_langs(langs: object) -> list[str]:
    """Primary BCP-47 subtag, lowercased, deduplicated; missing/invalid -> ['und']."""
    out: list[str] = []
    if isinstance(langs, list):
        for raw in langs:
            if not isinstance(raw, str):
                continue
            primary = raw.strip().replace("_", "-").split("-")[0].lower()
            if _LANG_RE.match(primary) and primary not in out:
                out.append(primary)
    return out or [UNDETERMINED_LANG]


def _dedup(items: list[str | None]) -> list[str]:
    """Drop empty values and duplicates, keeping first-seen order."""
    return list(dict.fromkeys(i for i in items if i))


def _features(record: dict[str, Any]) -> list[dict[str, Any]]:
    """All facet features (tags, links, mentions) of a post record."""
    out: list[dict[str, Any]] = []
    facets = record.get("facets")
    if isinstance(facets, list):
        for facet in facets:
            feats = facet.get("features") if isinstance(facet, dict) else None
            if isinstance(feats, list):
                out.extend(f for f in feats if isinstance(f, dict))
    return out


def _embed_uris(embed: object) -> list[object]:
    """Link URIs from an external embed (also inside recordWithMedia)."""
    if not isinstance(embed, dict):
        return []
    etype = embed.get("$type")
    if etype == EXTERNAL_EMBED:
        ext = embed.get("external")
        return [ext.get("uri")] if isinstance(ext, dict) else []
    if etype == RECORD_WITH_MEDIA_EMBED:
        return _embed_uris(embed.get("media"))
    return []


def extract(record: dict[str, Any]) -> Extracted:
    """All tags, link domains and languages of one post, each deduplicated per post."""
    feats = _features(record)
    raw_tags: list[object] = [f.get("tag") for f in feats if f.get("$type") == TAG_FEATURE]
    rec_tags = record.get("tags")
    if isinstance(rec_tags, list):
        raw_tags.extend(rec_tags)
    uris: list[object] = [f.get("uri") for f in feats if f.get("$type") == LINK_FEATURE]
    uris.extend(_embed_uris(record.get("embed")))
    return Extracted(
        tags=_dedup([normalize_tag(t) for t in raw_tags]),
        domains=_dedup([normalize_domain(u) for u in uris]),
        langs=normalize_langs(record.get("langs")),
    )
