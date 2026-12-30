from __future__ import annotations

import asyncio
import base64
import json
import re
import time
import urllib.parse
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable

import netutil
import song_names
from config import ConfigManager
from harvester import LogBuffer
from parser import (
    artist_credited,
    names_artist,
    _UNWANTED_ALBUM_WORDS,
    _UNWANTED_CANDIDATE_WORDS,
    _fuzzy_word_coverage,
    _fuzzy_word_match_ratio,
    _is_cjk,
    _normalize_album_compare,
    _strip_punctuation_keep_scripts,
    _token_overlap,
    artists_match,
    extract_url_item_id,
    extract_version_tag,
    limit_artists_for_query,
    nfkc,
    normalize_artist,
    normalize_title,
    same_length,
    split_bilingual_title_variants,
    strip_title_clutter,
    has_foreign_script,
)
from qobuz_auth import QobuzClient

_ISO_DURATION_RE = re.compile(
    r"^PT(?:(?P<h>\d+)H)?(?:(?P<m>\d+)M)?(?:(?P<s>\d+(?:\.\d+)?)S)?$",
    re.IGNORECASE,
)
_APPLE_ARTIST_SLUG_RE = re.compile(r"/artist/([^/?#]+)/\d+", re.IGNORECASE)
_TIDAL_ARTIST_URL_RE = re.compile(
    r"https?://(?:(?:listen|www)\.)?tidal\.com/(?:browse/)?artist/(\d+)",
    re.IGNORECASE,
)
_DISCOGRAPHY_BLOAT_WORDS = (
    "live",
    "karaoke",
    "instrumental",
    "instrumentals",
    "commentary",
    "interview",
    "sped up",
    "slowed",
    "reverb",
    "nightcore",
    "chopped",
    "screwed",
    "slopped",
    "remix",
    "remixes",
    "tribute",
    "cover",
    "covers",
    "music box",
    "8-bit",
    "lullaby",
    "clean version",
    "edited",
    "radio edit",
    "acapella",
    "a cappella",
    "stripped",
    "sessions",
    "unplugged",
    "demo",
    "demos",
    "acoustic",
    "orchestral",
    "piano version",
    "tour edition",
    "video album",
)
_DISCOGRAPHY_BLOAT_RE = re.compile(
    r"\b(?:"
    + "|".join(re.escape(w).replace(r"\ ", r"\s+") for w in _DISCOGRAPHY_BLOAT_WORDS)
    + r")\b",
    re.IGNORECASE,
)

# The queue job a lookup belongs to, so searches for live songs can go first.
current_job: ContextVar[dict[str, Any] | None] = ContextVar("current_job", default=None)


def _current_priority() -> int:
    job = current_job.get()
    return int(job.get("priority") or 0) if job is not None else 2


class SearchUnavailable(Exception):
    """A catalog couldn't be searched. Not the same as 'the song isn't there'."""


class SearchPacer:
    """Spaces out iTunes requests and stops for a while when Apple refuses them."""

    INTERVAL = 3.2  # Apple allows about 20 requests a minute
    BURST = 8.0
    LIVE_RESERVE = 3.0
    MAX_WAIT = 60.0

    def __init__(self) -> None:
        self._tokens = self.BURST
        self._refilled_at = time.monotonic()
        self._waiting: list[int] = []
        self._paused_until = 0.0
        self._pause_length = 60.0

    def pause_remaining(self) -> float:
        return max(0.0, self._paused_until - time.monotonic())

    def refused(self) -> float:
        length = self._pause_length
        self._paused_until = time.monotonic() + length
        self._pause_length = min(600.0, length * 2)
        return length

    def accepted(self) -> None:
        self._pause_length = 60.0

    def _take(self, priority: int) -> bool:
        now = time.monotonic()
        self._tokens = min(self.BURST, self._tokens + (now - self._refilled_at) / self.INTERVAL)
        self._refilled_at = now
        needed = 1.0 if priority == 0 else 1.0 + self.LIVE_RESERVE
        if self._tokens < needed or any(p < priority for p in self._waiting):
            return False
        self._tokens -= 1.0
        return True

    async def wait_turn(self) -> None:
        if self.pause_remaining() > 0:
            raise SearchUnavailable("Apple search is paused")
        priority = _current_priority()
        if self._take(priority):
            return
        deadline = time.monotonic() + self.MAX_WAIT
        self._waiting.append(priority)
        try:
            while True:
                await asyncio.sleep(0.25)
                if self.pause_remaining() > 0 or time.monotonic() > deadline:
                    raise SearchUnavailable("Apple search is busy")
                if self._take(priority):
                    return
        finally:
            self._waiting.remove(priority)


HttpFetchFn = Callable[
    [str, str, dict[str, str], bytes | None, float],
    tuple[int, dict[str, str], bytes],
]


@dataclass(frozen=True)
class ResolvedTrack:
    platform: str  # "tidal" | "qobuz" | "apple"
    url: str
    title: str
    artist: str
    duration: int
    storefront: str = ""
    score: float = 0.0
    artist_slug: str = ""
    bit_depth: int = 0
    sample_rate: float = 0.0
    is_hires: bool = False
    names: tuple[tuple[str, str], ...] = ()  # other (title, artist) names of the same track


@dataclass(frozen=True)
class AlbumTrack:
    title: str
    artist: str
    duration: int = 0
    store: str = "US"  # the Apple store that sells it


@dataclass(frozen=True)
class ResolvedAlbum:
    platform: str  # "tidal" | "qobuz" | "apple"
    url: str
    title: str
    artist: str
    track_count: int = 0
    storefront: str = ""
    score: float = 0.0
    artist_slug: str = ""
    bit_depth: int = 0
    sample_rate: float = 0.0
    is_hires: bool = False


def is_cjk_query(title: str = "", artists: str = "") -> bool:
    """Return True if either title or artist contains CJK (Japanese/Chinese/Korean) characters."""
    combined = f"{title or ''} {artists or ''}".strip()
    return bool(combined and _is_cjk(combined))


_SCRIPT_STORES = (
    (re.compile(r"[\u3040-\u30ff]"), ("JP",)),
    (re.compile(r"[\uac00-\ud7af]"), ("KR",)),
    (re.compile(r"[\u4e00-\u9fff]"), ("JP", "TW")),
    (re.compile(r"[\u0400-\u04ff]"), ("RU",)),
    (re.compile(r"[\u0e00-\u0e7f]"), ("TH",)),
    (re.compile(r"[\u0600-\u06ff]"), ("EG",)),
    (re.compile(r"[\u0590-\u05ff]"), ("IL",)),
    (re.compile(r"[\u0370-\u03ff]"), ("GR",)),
)
_STORES_WITHOUT_SONG_SEARCH = {"KR"}


def local_name_stores(title: str = "", artists: str = "") -> tuple[str, ...]:
    """Stores whose listings carry the original-script name of a song sold in the US store."""
    text = f"{title or ''} {artists or ''}"
    return next((stores for script, stores in _SCRIPT_STORES if script.search(text)), ())


@dataclass(frozen=True)
class DiscographyAlbum:
    album_id: str
    title: str
    artist: str
    url: str
    release_type: str  # "ALBUM" | "EP" | "SINGLE"
    track_count: int = 0
    release_date: str = ""
    explicit: bool = False
    is_hires: bool = False
    is_lossless: bool = False
    version: str = ""
    platform: str = "tidal"  # "tidal" | "qobuz" | "apple"
    alt_urls: tuple[str, ...] = ()
    streamable: bool = True
    page: str = ""  # the artist's ID in that store


@dataclass(frozen=True)
class DiscographyResult:
    artist_id: str
    artist_name: str
    artist_url: str
    albums: list[DiscographyAlbum]
    total_raw: int
    filtered_out: int


def extract_tidal_artist_id(raw: str | None) -> str:
    """Extract numeric Tidal artist ID from a Tidal artist URL, or return ''."""
    if not raw:
        return ""
    m = _TIDAL_ARTIST_URL_RE.search(str(raw).strip())
    return m.group(1) if m else ""


def _classify_release_type(raw_type: str, track_count: int, title: str) -> str:
    rt = (raw_type or "").strip().upper()
    low_title = nfkc(title or "").lower()
    # 1-2 track releases are singles/promos even when Tidal mislabels them as ALBUM.
    if 0 < track_count <= 2:
        return "SINGLE"
    if re.search(r"[-–—]\s*single\b", low_title):
        return "SINGLE"
    if rt in ("ALBUM", "LP"):
        return "ALBUM"
    if rt in ("EP", "EP_AND_SINGLE"):
        return "EP"
    if rt == "SINGLE":
        return "SINGLE"
    if re.search(r"[-–—]\s*ep\b|\(\s*ep\s*\)", low_title):
        return "EP"
    if track_count >= 7:
        return "ALBUM"
    if 3 <= track_count <= 6:
        return "EP"
    return "SINGLE"


def _edition_rank(alb: DiscographyAlbum) -> tuple[int, int, int, int, str]:
    """Rank duplicate editions of the same album so Hi-Res/Lossless explicit studio releases win."""
    quality_pts = 30 if alb.is_hires else (15 if alb.is_lossless else 0)
    explicit_pts = 20 if alb.explicit else 0
    platform_pts = 8 if alb.platform == "tidal" else 0
    ver_low = (alb.version or "").lower()
    clean_penalty = -25 if ("clean" in ver_low or "edited" in ver_low) else 0
    standard_bonus = 4 if not alb.version else (2 if "deluxe" in ver_low or "remaster" in ver_low else 0)
    return (
        quality_pts + explicit_pts + platform_pts + clean_penalty + standard_bonus,
        min(alb.track_count, 40),
        1 if alb.is_hires else 0,
        1 if alb.explicit else 0,
        alb.release_date or "",
    )


def filter_discography_albums(
    raw_albums: list[DiscographyAlbum],
    *,
    include_eps: bool = True,
    include_singles: bool = False,
    max_albums: int = 100,
) -> list[DiscographyAlbum]:
    """Remove bloat/unstreamable releases and collapse duplicate editions into 1 best release (+ backup URLs)."""
    allowed_types = {"ALBUM"}
    if include_eps:
        allowed_types.add("EP")
    if include_singles:
        allowed_types.add("SINGLE")

    grouped_by_core: dict[str, list[DiscographyAlbum]] = {}
    for alb in raw_albums:
        if not alb.streamable:
            continue
        title_clean = nfkc(alb.title or "").strip()
        if not title_clean:
            continue
        rtype = _classify_release_type(alb.release_type, alb.track_count, title_clean)
        if rtype not in allowed_types:
            continue
        check_text = f"{title_clean} {alb.version or ''}".strip()
        if _DISCOGRAPHY_BLOAT_RE.search(check_text) or _LIVE_ALBUM_RE.search(check_text):
            continue

        core = _normalize_album_compare(title_clean, strip_editions=True) or normalize_title(title_clean)
        if not core:
            continue
        normalized_alb = DiscographyAlbum(
            album_id=alb.album_id,
            title=title_clean,
            artist=alb.artist,
            url=alb.url,
            release_type=rtype,
            track_count=alb.track_count,
            release_date=alb.release_date,
            explicit=alb.explicit,
            is_hires=alb.is_hires,
            is_lossless=alb.is_lossless,
            version=alb.version,
            platform=alb.platform,
            alt_urls=alb.alt_urls,
            streamable=alb.streamable,
        )
        grouped_by_core.setdefault(core, []).append(normalized_alb)

    best_albums: list[DiscographyAlbum] = []
    for candidates in grouped_by_core.values():
        candidates.sort(key=_edition_rank, reverse=True)
        winner = candidates[0]
        alts: list[str] = list(winner.alt_urls)
        for runner_up in candidates[1:]:
            if (
                runner_up.platform == winner.platform
                and runner_up.url
                and runner_up.url != winner.url
                and runner_up.url not in alts
            ):
                alts.append(runner_up.url)
            if len(alts) >= 2:
                break
        if tuple(alts) != winner.alt_urls:
            winner = DiscographyAlbum(
                album_id=winner.album_id,
                title=winner.title,
                artist=winner.artist,
                url=winner.url,
                release_type=winner.release_type,
                track_count=winner.track_count,
                release_date=winner.release_date,
                explicit=winner.explicit,
                is_hires=winner.is_hires,
                is_lossless=winner.is_lossless,
                version=winner.version,
                platform=winner.platform,
                alt_urls=tuple(alts[:2]),
                streamable=winner.streamable,
            )
        best_albums.append(winner)

    ranked = sorted(
        best_albums,
        key=lambda a: (a.release_date or "0000-00-00", a.title.lower()),
        reverse=True,
    )
    cap = max(1, min(int(max_albums or 100), 100))
    return ranked[:cap]


def parse_iso8601_duration(raw: str | None) -> int:
    """Parse Tidal ISO-8601 duration strings like 'PT3M17S' into whole seconds."""
    if not raw:
        return 0
    m = _ISO_DURATION_RE.match(str(raw).strip())
    if not m:
        return 0
    hours = int(m.group("h") or 0)
    minutes = int(m.group("m") or 0)
    seconds = float(m.group("s") or 0.0)
    return max(0, int(round(hours * 3600 + minutes * 60 + seconds)))


_LIVE_ALBUM_RE = re.compile(
    r"\blive\b|\bin concert\b|\bconcert\b|\bunplugged\b|\d{4}live|ライブ|ライヴ|公演|実況録音"
    r"|演唱會|演唱会|音樂會|音乐会|現場|现场|巡迴|巡回|콘서트|라이브|концерт",
    re.IGNORECASE,
)
_ASCII_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$", re.IGNORECASE)
_APPLE_PATH_RE = re.compile(
    r"^/(?P<store>[a-z]{2})/(?P<kind>album|song)(?:/(?P<slug>[^/]+))?/(?P<id>\d+)/?$",
    re.IGNORECASE,
)


def _clean_apple_slug(raw_slug: str | None, fallback: str) -> str:
    slug = (raw_slug or "").strip()
    if slug and "%" not in slug and _ASCII_SLUG_RE.match(slug):
        return slug
    return fallback


def clean_apple_track_url(raw_url: str | None, track_id: int | str = "") -> str:
    """Convert any Apple Music track URL into canonical ASCII /<store>/song/<slug>/<trackId>.

    The Apple Music bot downloads the ENTIRE album when given
    ``/album/.../<albumId>?i=<trackId>`` without ``--song``, and percent-encoded CJK slugs
    (``%E3%82...``) frequently trigger downloader errors. Emitting ``/<store>/song/<ascii-slug>/<trackId>``
    guarantees a single-track download and clean ASCII paths.
    """
    url = (raw_url or "").strip()
    if not url:
        return ""
    parsed = urllib.parse.urlsplit(url)
    if not parsed.scheme or not parsed.netloc:
        return url
    host = parsed.netloc.lower()
    if host.endswith("itunes.apple.com"):
        host = "music.apple.com"
    qs = urllib.parse.parse_qs(parsed.query)
    keep_i = (qs.get("i") or [""])[0].strip()
    tid_str = str(track_id or "").strip()
    if tid_str and not tid_str.isdigit():
        tid_str = ""

    m = _APPLE_PATH_RE.match(parsed.path)
    if m:
        store = m.group("store").lower()
        kind = m.group("kind").lower()
        slug = _clean_apple_slug(m.group("slug"), "track")
        path_id = m.group("id")
        resolved_tid = keep_i or (path_id if kind == "song" else tid_str)
        if resolved_tid and resolved_tid.isdigit():
            return f"https://{host}/{store}/song/{slug}/{resolved_tid}"
        return f"https://{host}/{store}/{kind}/{slug}/{path_id}"

    if not keep_i and tid_str and "/album/" in parsed.path.lower():
        keep_i = tid_str
    new_query = urllib.parse.urlencode({"i": keep_i}) if keep_i else ""
    return urllib.parse.urlunsplit(("https", host, parsed.path, new_query, ""))


def clean_apple_album_url(raw_url: str | None) -> str:
    """Strip tracking/track-selection params and sanitize non-ASCII/percent-encoded slugs for albums."""
    url = (raw_url or "").strip()
    if not url:
        return ""
    parsed = urllib.parse.urlsplit(url)
    if not parsed.scheme or not parsed.netloc:
        return url
    host = parsed.netloc.lower()
    if host.endswith("itunes.apple.com"):
        host = "music.apple.com"
    m = _APPLE_PATH_RE.match(parsed.path)
    if m and m.group("kind").lower() == "album":
        store = m.group("store").lower()
        slug = _clean_apple_slug(m.group("slug"), "album")
        album_id = m.group("id")
        return f"https://{host}/{store}/album/{slug}/{album_id}"
    return urllib.parse.urlunsplit(("https", host, parsed.path, "", ""))


def extract_apple_artist_slug(artist_view_url: str | None) -> str:
    """Extract Apple's romanized artist slug from artistViewUrl (e.g. '/artist/natori/1645965803' -> 'natori')."""
    if not artist_view_url:
        return ""
    m = _APPLE_ARTIST_SLUG_RE.search(str(artist_view_url))
    if not m:
        return ""
    slug = urllib.parse.unquote(m.group(1)).replace("-", " ").strip()
    return slug if slug and not slug.isdigit() else ""


def _better(new: ResolvedTrack, best: ResolvedTrack | None, wanted: int) -> bool:
    """Another length is another recording, so the right length counts for more than the exact title."""
    if best is None:
        return True
    return (same_length(wanted, new.duration), new.score) > (same_length(wanted, best.duration), best.score)


def _best_title_score(name: str, target_variants: list[str]) -> float:
    c_norm = normalize_title(name)
    if not c_norm:
        return 0.0
    best = 0.0
    for variant in target_variants:
        t_norm = normalize_title(variant)
        if not t_norm:
            continue
        if c_norm == t_norm:
            return 60.0
        t_words = set(t_norm.split())
        c_words = set(c_norm.split())
        tok_ov = max(
            _token_overlap(t_words, c_words),
            _fuzzy_word_match_ratio(list(t_words), list(c_words)),
        )
        v_score = 40.0 * tok_ov
        if t_norm in c_norm or c_norm in t_norm:
            v_score += 12.0
        best = max(best, v_score)
    return best


def score_api_track_candidate(
    cand_title: str,
    cand_artist: str,
    cand_duration: int,
    target_title: str,
    target_artists: str = "",
    target_duration: int = 0,
    extra_artist_aliases: tuple[str, ...] = (),
    is_lossless_tagged: bool = False,
    is_hires_tagged: bool = False,
    other_names: tuple[tuple[str, str], ...] = (),
) -> float:
    """Score a catalog track against a request, with strict artist, version and duration checks.

    ``other_names`` are the same track's names in other stores. Any of them may match the title,
    but a version word in one of them counts for all: '(Live)' may be missing from a translation.
    """
    names = [
        (nfkc(t or "").strip(), nfkc(a or "").strip())
        for t, a in ((cand_title, cand_artist), *other_names)
        if (t or "").strip()
    ]
    if not names:
        return -200.0

    target_variants = split_bilingual_title_variants(target_title)
    score = 0.0
    for title, _ in names:
        score = max(score, _best_title_score(title, target_variants))
        # One half of a store's own bilingual title is slightly weaker evidence than the whole.
        for half in split_bilingual_title_variants(title)[1:]:
            score = max(score, _best_title_score(half, target_variants) - 6.0)
    if score < 20.0:
        return -100.0

    # Version tag alignment (avoid returning a Remix/Acoustic/Live/Instrumental unless requested).
    t_vtag = extract_version_tag(target_title)
    cand_tags = {tag for tag in (extract_version_tag(t) for t, _ in names) if tag}
    if t_vtag and t_vtag in cand_tags:
        score += 10.0
    elif t_vtag or cand_tags:
        score -= 35.0

    # Strict artist check when target_artists is provided.
    artist_query = (target_artists or "").strip()
    artist_pool = [a for _, a in names if a] + [a for a in extra_artist_aliases if a]
    if artist_query:
        exact_credit = False
        if any(artists_match(pool_item, artist_query) for pool_item in artist_pool):
            # 'Кино Фильм' merely contains 'Кино'. That alone isn't enough without a matching duration.
            exact_credit = any(artist_credited(pool_item, artist_query) for pool_item in artist_pool)
            score += 35.0 if exact_credit else 15.0
        else:
            a_toks = [w for w in normalize_artist(artist_query).split() if len(w) >= 2 or _is_cjk(w)]
            pool_words = _strip_punctuation_keep_scripts(" ".join(artist_pool).lower()).split()
            cov = _fuzzy_word_coverage(a_toks, pool_words)
            if cov >= 0.5:
                score += 25.0 * cov
            else:
                # Reject wrong-artist candidates (e.g. "YoungBoy Never Broke Again" for "なとり").
                return -100.0

        # A guest nobody asked for usually means a remake, so the artist's own recording goes first.
        asked_for = nfkc(f"{artist_query} {target_title}").lower()
        credited = {normalize_artist(p) for p in re.split(r"[,&、]", names[0][1])} - {""}
        if exact_credit and len(credited) > 1 and any(
            c not in asked_for and c not in names[0][0].lower() for c in credited
        ):
            score -= 6.0

    # Duration verification.
    if target_duration > 0 and cand_duration > 0:
        diff = abs(int(cand_duration) - int(target_duration))
        if diff <= 5:
            score += 18.0
        elif diff <= 12:
            score += 8.0
        elif diff > 30:
            score -= 35.0

    # Penalize unwanted arrangement keywords unless requested.
    cand_low = " ".join(f"{t} {a}" for t, a in names).lower()
    target_all_low = nfkc(f"{target_title} {target_artists}").lower()
    for word in _UNWANTED_CANDIDATE_WORDS:
        if word in cand_low and word not in target_all_low and re.search(rf"\b{re.escape(word)}\b", cand_low):
            score -= 45.0

    if is_hires_tagged:
        score += 4.0
    elif is_lossless_tagged:
        score += 2.0

    return score


def score_api_album_candidate(
    cand_title: str,
    cand_artist: str,
    track_count: int,
    target_album: str,
    target_artists: str = "",
    extra_artist_aliases: tuple[str, ...] = (),
    is_lossless_tagged: bool = False,
    is_hires_tagged: bool = False,
    other_names: tuple[tuple[str, str], ...] = (),
    is_single: bool = False,
) -> float:
    """Score a catalog album under each of its known names and keep the best result."""
    artists = tuple(a for a in (cand_artist, *(a for _, a in other_names), *extra_artist_aliases) if a)
    return max(
        _score_api_album_name(
            title, cand_artist, track_count, target_album, target_artists,
            artists, is_lossless_tagged, is_hires_tagged, is_single,
        )
        for title in (cand_title, *(t for t, _ in other_names))
    )


def _score_api_album_name(
    cand_title: str,
    cand_artist: str,
    track_count: int,
    target_album: str,
    target_artists: str = "",
    extra_artist_aliases: tuple[str, ...] = (),
    is_lossless_tagged: bool = False,
    is_hires_tagged: bool = False,
    is_single: bool = False,
) -> float:
    c_title_raw = nfkc(cand_title or "").strip()
    c_artist_raw = nfkc(cand_artist or "").strip()
    if not c_title_raw:
        return -200.0

    c_full = _normalize_album_compare(c_title_raw, strip_editions=False)
    c_core = _normalize_album_compare(c_title_raw, strip_editions=True) or c_full
    if not c_core:
        return -200.0

    best_title_score = 0.0
    for variant in split_bilingual_title_variants(target_album):
        t_full = _normalize_album_compare(variant, strip_editions=False)
        t_core = _normalize_album_compare(variant, strip_editions=True) or t_full
        if not t_core:
            continue
        if c_full == t_full:
            best_title_score = max(best_title_score, 62.0)
            break
        if c_core == t_core:
            best_title_score = max(best_title_score, 60.0)
            continue
        t_words = t_core.split()
        c_words = c_core.split()
        tok_ov = max(
            _token_overlap(set(t_words), set(c_words)),
            _fuzzy_word_match_ratio(t_words, c_words),
        )
        v_score = 42.0 * tok_ov
        if (len(t_core) >= 4 and t_core in c_core) or (len(c_core) >= 4 and c_core in t_core):
            v_score += 12.0
        best_title_score = max(best_title_score, v_score)

    if best_title_score < 22.0:
        return -100.0

    score = best_title_score

    # Strict artist check when target_artists is provided.
    artist_query = (target_artists or "").strip()
    if artist_query:
        artist_pool = [c_artist_raw, *(a for a in extra_artist_aliases if a)]
        matched_artist = any(
            artists_match(pool_item, artist_query) for pool_item in artist_pool if pool_item
        )
        if matched_artist:
            score += 35.0
        else:
            a_toks = [w for w in normalize_artist(artist_query).split() if len(w) >= 2 or _is_cjk(w)]
            pool_words = _strip_punctuation_keep_scripts(" ".join(artist_pool).lower()).split()
            cov = _fuzzy_word_coverage(a_toks, pool_words)
            if cov >= 0.5:
                score += 25.0 * cov
            else:
                return -100.0

    target_all_low = nfkc(f"{target_album} {target_artists}").lower()
    cand_low = f"{c_title_raw} {c_artist_raw}".lower()
    # A request for an album isn't answered with a single, unless a single is what was asked for.
    wants_single = is_single or "single" in target_all_low

    if track_count == 1 and not wants_single:
        score -= 25.0
    elif track_count >= 4:
        score += 4.0

    if re.search(r"[-–—]\s*single\b", c_title_raw.lower()) and not wants_single:
        score -= 25.0

    for word in _UNWANTED_ALBUM_WORDS:
        if word in cand_low and word not in target_all_low and re.search(rf"\b{re.escape(word)}\b", cand_low):
            score -= 45.0

    if is_hires_tagged:
        score += 4.0
    elif is_lossless_tagged:
        score += 2.0

    return score


def _is_unwanted_concert(album: str, title: str, duration: int) -> bool:
    """A concert recording often has the plain title. With a length to compare, scoring handles it."""
    return not duration and bool(_LIVE_ALBUM_RE.search(album)) and not _LIVE_ALBUM_RE.search(title)


class TrackUrlResolver:
    """Finds the exact Tidal, Qobuz or Apple Music (US) link for a song or album."""

    _CACHE_TTL = 900.0  # 15 minutes
    _CACHE_MAX = 256
    _KNOWN_ALBUMS_MAX = 2000
    _HTTP_TIMEOUT = 6.0
    _TIDAL_GAP = 0.25
    _TIDAL_MAX_WAIT = 12.0
    _MIN_ACCEPT_SCORE = 83.0
    _MIN_ACCEPT_SCORE_NO_ARTIST = 65.0

    def __init__(
        self,
        config_mgr: ConfigManager,
        logs: LogBuffer | None = None,
        http_fetch: HttpFetchFn | None = None,
        qobuz_client: QobuzClient | None = None,
    ) -> None:
        self.config_mgr = config_mgr
        self.logs = logs
        self._http_fetch: HttpFetchFn = http_fetch or netutil.fetch
        self.qobuz_client: QobuzClient = qobuz_client or QobuzClient(
            config_mgr, logs=logs, http_fetch=self._http_fetch
        )

        self._token_lock = asyncio.Lock()
        self._tidal_token: str = ""
        self._tidal_token_expires_at: float = 0.0
        self._tidal_token_creds_key: str = ""
        self._tidal_cooldown_until: float = 0.0

        self._cache: dict[tuple[Any, ...], tuple[Any, float]] = {}
        self._known_albums: dict[tuple[Any, ...], Any] = {}  # links from an artist's album list; these don't expire
        self.pacer = SearchPacer()
        self._names_paused_until = 0.0
        self.names_failed = 0  # YouTube Music requests that got no answer
        self._tidal_turn = asyncio.Lock()
        self._tidal_last_request = 0.0
        self._home_lengths: dict[tuple[str, str], tuple[int, ...]] = {}

    def pause_remaining(self) -> float:
        """Seconds until a catalog that is refusing searches may be asked again."""
        now = time.monotonic()
        waits = [self.pacer.pause_remaining()]
        if self.tidal_configured():
            waits.append(self._tidal_cooldown_until - now)
        if self.qobuz_configured():
            waits.append(self.qobuz_client.cooldown_until - now)
        return max(0.0, *waits)

    def _cache_get(self, key: tuple[Any, ...]) -> tuple[bool, Any]:
        if key in self._known_albums:
            return True, self._known_albums[key]
        entry = self._cache.get(key)
        if entry is None:
            return False, None
        val, ts = entry
        if (time.monotonic() - ts) > self._CACHE_TTL:
            self._cache.pop(key, None)
            return False, None
        return True, val

    def _cache_set(self, key: tuple[Any, ...], val: Any) -> None:
        now = time.monotonic()
        self._cache[key] = (val, now)
        if len(self._cache) > self._CACHE_MAX:
            expired = [k for k, (_, ts) in self._cache.items() if now - ts > self._CACHE_TTL]
            for k in expired:
                self._cache.pop(k, None)
            while len(self._cache) > self._CACHE_MAX:
                self._cache.pop(next(iter(self._cache)), None)

    def _remember_album(self, key: tuple[Any, ...], val: Any) -> None:
        self._known_albums.pop(key, None)
        self._known_albums[key] = val
        while len(self._known_albums) > self._KNOWN_ALBUMS_MAX:
            self._known_albums.pop(next(iter(self._known_albums)))

    async def _fetch_json(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], Any]:
        status, resp_headers, raw = await netutil.run_blocking(
            self._http_fetch, method, url, headers, body, self._HTTP_TIMEOUT
        )
        if not raw:
            return status, resp_headers, None
        try:
            return status, resp_headers, json.loads(raw.decode("utf-8", errors="replace"))
        except Exception:
            return status, resp_headers, None

    # ── Tidal OpenAPI v2 (Client Credentials OAuth2) ──────────────────────────

    def tidal_configured(self) -> bool:
        cfg = self.config_mgr.config
        return bool(
            (cfg.tidal_client_id or "").strip() and (cfg.tidal_client_secret or "").strip()
        )

    def qobuz_configured(self) -> bool:
        return self.qobuz_client.is_configured()

    def _tidal_country(self) -> str:
        c = (self.config_mgr.config.tidal_country or "US").strip().upper()[:2]
        return c if len(c) == 2 and c.isalpha() else "US"

    async def _get_tidal_token(self, force_refresh: bool = False) -> str | None:
        cfg = self.config_mgr.config
        cid = (cfg.tidal_client_id or "").strip()
        csec = (cfg.tidal_client_secret or "").strip()
        if not cid or not csec:
            return None
        creds_key = f"{cid}:{csec}"
        now = time.monotonic()
        if (
            not force_refresh
            and self._tidal_token
            and self._tidal_token_creds_key == creds_key
            and now < self._tidal_token_expires_at
        ):
            return self._tidal_token

        async with self._token_lock:
            now = time.monotonic()
            if (
                not force_refresh
                and self._tidal_token
                and self._tidal_token_creds_key == creds_key
                and now < self._tidal_token_expires_at
            ):
                return self._tidal_token

            basic = base64.b64encode(f"{cid}:{csec}".encode("utf-8")).decode("ascii")
            headers = {
                "Authorization": f"Basic {basic}",
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
                "User-Agent": "BitChordArchiver/1.0",
            }
            try:
                status, _, data = await self._fetch_json(
                    "POST",
                    "https://auth.tidal.com/v1/oauth2/token",
                    headers,
                    body=b"grant_type=client_credentials",
                )
            except Exception as exc:
                if self.logs:
                    self.logs.warn("resolver", f"Tidal token request failed: {exc}")
                return None

            if status != 200 or not isinstance(data, dict) or not data.get("access_token"):
                if self.logs:
                    self.logs.warn("resolver", f"Tidal OAuth token rejected (HTTP {status})")
                self._tidal_token = ""
                return None

            token = str(data["access_token"]).strip()
            expires_in = int(data.get("expires_in") or 86400)
            self._tidal_token = token
            self._tidal_token_creds_key = creds_key
            # Refresh 120s before actual expiry so requests never hit expired tokens.
            self._tidal_token_expires_at = time.monotonic() + max(60, expires_in - 120)
            return token

    @staticmethod
    def _is_tidal_item_streamable(attrs: dict[str, Any]) -> bool:
        """Return False when Tidal v2 metadata explicitly flags an item as unstreamable/geo-blocked."""
        if "availability" in attrs and isinstance(attrs["availability"], list):
            avail = {str(x).upper() for x in attrs["availability"]}
            if "STREAM" not in avail:
                return False
        if "mediaTags" in attrs and isinstance(attrs["mediaTags"], list) and len(attrs["mediaTags"]) == 0:
            return False
        return True

    async def resolve_tidal(
        self,
        title: str,
        artists: str = "",
        duration: int = 0,
        *,
        exclude_urls: set[str] | None = None,
    ) -> ResolvedTrack | None:
        """Resolve an exact Tidal track URL via openapi.tidal.com/v2/searchResults (single US/configured region)."""
        if not self.tidal_configured():
            return None
        if not await self._wait_for_tidal():
            return None

        t_clean = (title or "").strip()
        a_clean = (artists or "").strip()
        if not t_clean:
            return None

        use_cache = not exclude_urls
        country = self._tidal_country()
        cache_key = ("tidal", t_clean.lower(), a_clean.lower(), int(duration or 0), country)
        if use_cache:
            cached_ok, cached_val = self._cache_get(cache_key)
            if cached_ok:
                return cached_val

        queries = self._build_search_queries(t_clean, a_clean)
        best: ResolvedTrack | None = None
        complete = True
        for query in queries:
            data = await self._tidal_search_request(query, country)
            if data is None:
                complete = False
                continue
            cand = self._pick_best_tidal_candidate(
                data,
                t_clean,
                a_clean,
                int(duration or 0),
                country,
                exclude_urls=exclude_urls,
            )
            if cand is not None and _better(cand, best, int(duration or 0)):
                best = cand
                if best.score >= 95.0 and same_length(int(duration or 0), best.duration):
                    break

        # Tidal's search doesn't say which album a song is from, and a concert recording often has
        # the plain title. Without a length to compare, look at the album before trusting the match.
        rejected = exclude_urls or set()
        if best is not None and not duration and len(rejected) < 4 and not _LIVE_ALBUM_RE.search(t_clean):
            album = await self._tidal_album_title(best.url)
            if _is_unwanted_concert(album, t_clean, duration):
                if self.logs:
                    self.logs.info("resolver", f"Skipped a concert recording of {best.title} (album: {album})")
                best = await self.resolve_tidal(title, artists, duration, exclude_urls={*rejected, best.url})

        if use_cache and (best is not None or complete):
            self._cache_set(cache_key, best)
        return best

    async def _tidal_album_title(self, track_url: str) -> str:
        """The album a Tidal track belongs to, or '' when Tidal doesn't say."""
        data = await self._tidal_get_request(
            f"https://openapi.tidal.com/v2/tracks/{extract_url_item_id(track_url)}"
            f"?countryCode={self._tidal_country()}&include=albums"
        )
        for item in (data or {}).get("included") or ():
            if isinstance(item, dict) and str(item.get("type") or "").lower() == "albums":
                return str((item.get("attributes") or {}).get("title") or "")
        return ""

    async def _wait_for_tidal(self) -> bool:
        """Sit out a short pause Tidal asked for. False when the pause is too long to wait for."""
        left = self._tidal_cooldown_until - time.monotonic()
        if left > self._TIDAL_MAX_WAIT:
            return False
        if left > 0:
            await asyncio.sleep(left + 0.1)
        return True

    async def _tidal_get_request(self, url: str) -> dict[str, Any] | None:
        # One request at a time with a short gap: bursts are what makes Tidal ask for pauses.
        async with self._tidal_turn:
            for _ in range(3):
                if not await self._wait_for_tidal():
                    return None
                gap = self._TIDAL_GAP - (time.monotonic() - self._tidal_last_request)
                if gap > 0:
                    await asyncio.sleep(gap)
                self._tidal_last_request = time.monotonic()
                data = await self._tidal_send(url)
                if data is not None or time.monotonic() >= self._tidal_cooldown_until:
                    return data
            return None

    async def _tidal_send(self, url: str) -> dict[str, Any] | None:
        for attempt in range(2):
            token = await self._get_tidal_token(force_refresh=(attempt == 1))
            if not token:
                return None
            headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.api+json",
                "User-Agent": "BitChordArchiver/1.0",
            }
            try:
                status, resp_headers, data = await self._fetch_json("GET", url, headers)
            except Exception as exc:
                if self.logs:
                    self.logs.warn("resolver", f"Tidal API error for {url}: {exc}")
                return None

            if status == 401 and attempt == 0:
                continue
            if status == 429:
                retry_after = 30
                try:
                    retry_after = max(5, min(int(float(resp_headers.get("retry-after", "30"))), 300))
                except ValueError:
                    pass
                self._tidal_cooldown_until = time.monotonic() + retry_after
                if self.logs:
                    self.logs.warn("resolver", f"Tidal API rate-limited (429); pausing {retry_after}s")
                return None
            if status != 200 or not isinstance(data, dict):
                if self.logs and status not in (200, 404):
                    self.logs.warn("resolver", f"Tidal API HTTP {status} for {url}")
                return None
            return data
        return None

    async def _tidal_search_request(
        self, query: str, country: str, include: str = "tracks,tracks.artists"
    ) -> dict[str, Any] | None:
        params = urllib.parse.urlencode(
            {
                "filter[query]": query[:256],
                "countryCode": country,
                "include": include,
            }
        )
        return await self._tidal_get_request(
            f"https://openapi.tidal.com/v2/searchResults?{params}"
        )

    def remember_release(self, album: str, artists: str, known: dict[str, Any]) -> None:
        """Keep the exact link of a release from an artist's list, so it needn't be searched for."""
        platform = str(known.get("platform") or "tidal")
        release = ResolvedAlbum(
            platform=platform,
            url=str(known["url"]),
            title=album,
            artist=artists,
            track_count=int(known.get("track_count") or 0),
            storefront=str(known.get("storefront") or ("" if platform == "qobuz" else self._tidal_country())),
            score=100.0,
        )
        if platform == "apple":
            self.prime_apple_album_cache(album, artists, release)
        elif platform == "qobuz":
            self.prime_qobuz_album_cache(album, artists, release)
        else:
            self.prime_album_cache(album, artists, release)
            self.prime_album_alt_urls(album, artists, tuple(known.get("alt_urls") or ()))

    def prime_album_cache(self, album: str, artists: str, resolved: ResolvedAlbum) -> None:
        """Pre-warm Tidal album resolution cache so BotWorker avoids duplicate search calls."""
        alb_clean = (album or "").strip().lower()
        art_clean = (artists or "").strip().lower()
        if not alb_clean:
            return
        country = (resolved.storefront or self._tidal_country()).strip().upper()[:2] or "US"
        self._remember_album(("tidal_album", alb_clean, art_clean, 0, country), resolved)
        self._remember_album(("tidal_album", alb_clean, art_clean, 0, self._tidal_country()), resolved)

    def prime_qobuz_album_cache(self, album: str, artists: str, resolved: ResolvedAlbum) -> None:
        """Remember an album that only Qobuz has, so Tidal isn't searched for it."""
        alb_clean, art_clean = (album or "").strip().lower(), (artists or "").strip().lower()
        if alb_clean:
            self._remember_album(("qobuz_album", alb_clean, art_clean, 0), resolved)
            self._remember_album(("tidal_album", alb_clean, art_clean, 0, self._tidal_country()), None)

    def prime_apple_album_cache(self, album: str, artists: str, resolved: ResolvedAlbum) -> None:
        """Pre-warm Apple Music album cache (used for Apple-exclusive discography merges)."""
        alb_clean = (album or "").strip().lower()
        art_clean = (artists or "").strip().lower()
        if not alb_clean:
            return
        self._remember_album(("apple_album", alb_clean, art_clean, resolved.storefront or "US"), resolved)
        self._remember_album(("apple_primary_album", alb_clean, art_clean, 0), resolved)

    def get_primed_apple_primary_album(self, album: str, artists: str) -> ResolvedAlbum | None:
        """Return a primed Apple-primary discography album without making any HTTP call."""
        alb_clean = (album or "").strip().lower()
        art_clean = (artists or "").strip().lower()
        if not alb_clean:
            return None
        ok, val = self._cache_get(("apple_primary_album", alb_clean, art_clean, 0))
        return val if (ok and isinstance(val, ResolvedAlbum)) else None

    def prime_album_alt_urls(self, album: str, artists: str, alt_urls: tuple[str, ...]) -> None:
        """Cache backup Tidal edition URLs for an album in case the primary edition 404s."""
        alb_clean = (album or "").strip().lower()
        art_clean = (artists or "").strip().lower()
        cleaned = tuple(u.strip() for u in (alt_urls or ()) if (u or "").strip())
        if not alb_clean or not cleaned:
            return
        self._remember_album(("tidal_album_alts", alb_clean, art_clean, 0), cleaned)  # type: ignore[arg-type]

    def get_album_alt_urls(self, album: str, artists: str) -> tuple[str, ...]:
        """Return cached backup Tidal edition URLs for an album."""
        alb_clean = (album or "").strip().lower()
        art_clean = (artists or "").strip().lower()
        if not alb_clean:
            return ()
        ok, val = self._cache_get(("tidal_album_alts", alb_clean, art_clean, 0))
        if ok and isinstance(val, tuple):
            return val
        return ()

    async def _resolve_tidal_artists(
        self, artist_or_url: str, country: str
    ) -> list[tuple[str, str]]:
        """Return (artist_id, artist_name) for a Tidal artist link or name, best match first."""
        direct_id = extract_tidal_artist_id(artist_or_url)
        if direct_id:
            data = await self._tidal_get_request(
                f"https://openapi.tidal.com/v2/artists/{direct_id}?countryCode={country}"
            )
            name = ""
            if isinstance(data, dict):
                d = data.get("data")
                if isinstance(d, dict):
                    name = str((d.get("attributes") or {}).get("name") or "").strip()
            return [(direct_id, name or f"Artist {direct_id}")]

        query = (artist_or_url or "").strip()
        if not query:
            raise ValueError("Enter an artist name or Tidal artist URL.")
        data = await self._tidal_search_request(query, country, include="artists")
        if not data:
            raise RuntimeError(f"Tidal artist search returned no data for '{query}'.")

        included = data.get("included") or []
        artists_by_id: dict[str, str] = {}
        for item in included:
            if isinstance(item, dict) and str(item.get("type") or "").lower() == "artists":
                aid = str(item.get("id") or "").strip()
                aname = str((item.get("attributes") or {}).get("name") or "").strip()
                if aid and aname:
                    artists_by_id[aid] = aname

        ordered_ids: list[str] = []
        raw_data = data.get("data")
        data_items = (
            raw_data
            if isinstance(raw_data, list)
            else ([raw_data] if isinstance(raw_data, dict) else [])
        )
        for res in data_items:
            if not isinstance(res, dict):
                continue
            rel = ((res.get("relationships") or {}).get("artists") or {}).get("data") or []
            if isinstance(rel, list):
                for ref in rel:
                    if isinstance(ref, dict):
                        aid = str(ref.get("id") or "").strip()
                        if aid in artists_by_id and aid not in ordered_ids:
                            ordered_ids.append(aid)
        for aid in artists_by_id:
            if aid not in ordered_ids:
                ordered_ids.append(aid)

        if not ordered_ids:
            raise RuntimeError(f"No Tidal artist found matching '{query}'.")

        q_norm = normalize_artist(query)
        scored: list[tuple[float, str, str]] = []
        for rank_idx, aid in enumerate(ordered_ids[:10]):
            aname = artists_by_id[aid]
            a_norm = normalize_artist(aname)
            sc = 0.0
            if a_norm and q_norm and a_norm == q_norm:
                sc = 100.0
            elif artists_match(aname, query) and (
                has_foreign_script(query)
                or _fuzzy_word_coverage(q_norm.split(), _strip_punctuation_keep_scripts(nfkc(aname).lower()).split()) >= 0.6
            ):
                sc = 88.0
            else:
                q_toks = [w for w in q_norm.split() if len(w) >= 2 or _is_cjk(w)]
                a_words = _strip_punctuation_keep_scripts(nfkc(aname).lower()).split()
                cov = _fuzzy_word_coverage(q_toks, a_words)
                sc = 75.0 * cov if cov >= 0.6 else 0.0
            sc += max(0.0, 2.0 - rank_idx * 0.2)
            scored.append((sc, aid, aname))

        scored.sort(key=lambda c: -c[0])
        if scored[0][0] < 50.0:
            raise RuntimeError(f"No Tidal artist found matching '{query}'.")
        # Tidal can list one artist twice, such as 'Cheer Chen' and '陳綺貞 (Cheer Chen)'.
        return [(aid, name) for n, (score, aid, name) in enumerate(scored[:3]) if n == 0 or score >= 88.0]

    async def _fetch_itunes_artist_discography(
        self,
        artist_name: str,
        storefronts: tuple[str, ...] = ("US", "JP"),
    ) -> list[DiscographyAlbum]:
        """Fetch official Apple Music albums: the US store, plus JP albums the US store doesn't have."""
        clean_artist = (artist_name or "").strip()
        if not clean_artist:
            return []

        async def _query_store(store: str) -> list[DiscographyAlbum]:
            params: dict[str, str] = {
                "term": clean_artist[:160],
                "entity": "album",
                "attribute": "artistTerm",
                "limit": "60",
                "country": store,
            }
            try:
                results = await self._itunes_request("search", params)
            except SearchUnavailable:
                return []

            out: list[DiscographyAlbum] = []
            for item in results:
                if not isinstance(item, dict):
                    continue
                if str(item.get("wrapperType") or "").lower() not in ("collection", ""):
                    continue
                if str(item.get("collectionType") or "Album").lower() != "album":
                    continue
                cand_artist = str(item.get("artistName") or "").strip()
                slug = extract_apple_artist_slug(item.get("artistViewUrl"))
                if not cand_artist:
                    continue
                if not names_artist(cand_artist, clean_artist) and not (
                    slug and names_artist(slug.replace("-", " "), clean_artist)
                ):
                    continue
                col_name = str(item.get("collectionName") or "").strip()
                col_id = str(item.get("collectionId") or "").strip()
                col_url = clean_apple_album_url(item.get("collectionViewUrl"))
                track_count = int(item.get("trackCount") or 0)
                if not col_name or not col_url or track_count <= 0:
                    continue
                rel_date = str(item.get("releaseDate") or "").strip()[:10]
                explicit = str(item.get("collectionExplicitness") or "").lower() == "explicit"
                out.append(
                    DiscographyAlbum(
                        album_id=f"apple_{store.lower()}_{col_id or track_count}",
                        title=col_name,
                        artist=clean_artist,
                        url=col_url,
                        release_type="",
                        track_count=track_count,
                        release_date=rel_date,
                        explicit=explicit,
                        is_hires=False,
                        is_lossless=True,
                        version="",
                        platform="apple",
                        streamable=True,
                        page=str(item.get("artistId") or ""),
                    )
                )
            return out

        batches = await asyncio.gather(*(_query_store(s) for s in storefronts))
        merged: list[DiscographyAlbum] = []
        seen_ids: set[str] = set()
        seen_titles: set[str] = set()
        for batch in batches:
            for alb in batch:
                item_id = alb.album_id.rsplit("_", 1)[-1]
                core = _normalize_album_compare(alb.title, strip_editions=True)
                if item_id in seen_ids or ("/us/" not in alb.url and core in seen_titles):
                    continue
                seen_ids.add(item_id)
                seen_titles.add(core)
                merged.append(alb)
        return merged

    @staticmethod
    def _tidal_next_url(link: str) -> str | None:
        """Tidal's link to the next page, which leaves out the '/v2' its API needs."""
        if not link or link.startswith("http"):
            return link or None
        path = link if link.startswith("/") else "/" + link
        return "https://openapi.tidal.com" + (path if path.startswith("/v2/") else "/v2" + path)

    async def _fetch_tidal_artist_albums(
        self, artist_id: str, artist_name: str, country: str
    ) -> list[DiscographyAlbum]:
        """Every release Tidal lists for an artist, unavailable ones included."""
        raw_albums: list[DiscographyAlbum] = []
        seen_ids: set[str] = set()
        next_url: str | None = (
            f"https://openapi.tidal.com/v2/artists/{artist_id}/relationships/albums"
            f"?countryCode={country}&include=albums"
        )
        pages = 0
        max_pages = 20  # 20 releases each, singles included

        while next_url and pages < max_pages:
            data = await self._tidal_get_request(next_url)
            if not data:
                break
            pages += 1
            included = data.get("included") or []
            albums_by_id: dict[str, dict[str, Any]] = {}
            if isinstance(included, list):
                for item in included:
                    if isinstance(item, dict) and str(item.get("type") or "").lower() == "albums":
                        aid = str(item.get("id") or "").strip()
                        if aid:
                            albums_by_id[aid] = item

            rel_refs = data.get("data") or []
            ordered_ids: list[str] = []
            if isinstance(rel_refs, list):
                for ref in rel_refs:
                    if isinstance(ref, dict):
                        aid = str(ref.get("id") or "").strip()
                        if aid in albums_by_id and aid not in ordered_ids:
                            ordered_ids.append(aid)
            for aid in albums_by_id:
                if aid not in ordered_ids:
                    ordered_ids.append(aid)

            for aid in ordered_ids:
                if aid in seen_ids:
                    continue
                seen_ids.add(aid)
                item = albums_by_id[aid]
                attrs = item.get("attributes") or {}
                title = str(attrs.get("title") or "").strip()
                if not title:
                    continue

                # Verify primary artist relationship when Tidal returns it, blocking misattributed spam.
                rel_arts = ((item.get("relationships") or {}).get("artists") or {}).get("data")
                if isinstance(rel_arts, list) and rel_arts:
                    art_ids = {
                        str(ref.get("id") or "").strip()
                        for ref in rel_arts
                        if isinstance(ref, dict) and ref.get("id") is not None
                    }
                    if art_ids and artist_id not in art_ids:
                        continue

                streamable = self._is_tidal_item_streamable(attrs)
                version = str(attrs.get("version") or "").strip()
                full_title = (
                    f"{title} ({version})"
                    if version and version.lower() not in title.lower()
                    else title
                )
                raw_type = str(attrs.get("type") or attrs.get("albumType") or "").strip().upper()
                track_count = int(attrs.get("numberOfItems") or 0)
                if "numberOfItems" in attrs and track_count <= 0:
                    streamable = False
                release_date = str(attrs.get("releaseDate") or "").strip()
                explicit = bool(attrs.get("explicit", False))
                media_tags = [str(t).upper() for t in (attrs.get("mediaTags") or [])]
                is_hires = "HIRES_LOSSLESS" in media_tags
                is_lossless = is_hires or ("LOSSLESS" in media_tags)
                raw_albums.append(
                    DiscographyAlbum(
                        album_id=aid,
                        title=full_title,
                        artist=artist_name,
                        url=f"https://tidal.com/browse/album/{aid}",
                        release_type=raw_type,
                        track_count=track_count,
                        release_date=release_date,
                        explicit=explicit,
                        is_hires=is_hires,
                        is_lossless=is_lossless,
                        version=version,
                        platform="tidal",
                        streamable=streamable,
                    )
                )

            links = data.get("links") or {}
            raw_next = str(links.get("next") or "").strip() if isinstance(links, dict) else ""
            next_url = self._tidal_next_url(raw_next)

            # Ensure include=albums & countryCode stay present on relative cursor URLs.
            if next_url and "include=" not in next_url:
                sep = "&" if "?" in next_url else "?"
                next_url = f"{next_url}{sep}include=albums"
            if next_url and "countryCode=" not in next_url:
                sep = "&" if "?" in next_url else "?"
                next_url = f"{next_url}{sep}countryCode={country}"
        return raw_albums

    async def _fetch_qobuz_artist_discography(self, artist_name: str) -> list[DiscographyAlbum]:
        """Fetch an artist's albums from Qobuz."""
        if not self.qobuz_configured() or not artist_name.strip():
            return []

        def _box(data: dict[str, Any] | None, kind: str) -> list[dict[str, Any]]:
            items = ((data or {}).get(kind) or {}).get("items") or []
            return [i for i in items if isinstance(i, dict)]

        def _credit(item: dict[str, Any]) -> str:
            return str((item.get("artist") or {}).get("name") or "")

        found = _box(await self.qobuz_client.catalog_search(artist_name, kind="artists", limit=10), "artists")
        wanted = normalize_artist(artist_name)
        same = [a for a in found if normalize_artist(str(a.get("name") or "")) == wanted]
        artist = next(iter(same or [a for a in found if names_artist(str(a.get("name") or ""), artist_name)]), None)
        items = await self.qobuz_client.get_artist_albums(str(artist["id"])) if artist and artist.get("id") else []
        if not items:
            items = _box(await self.qobuz_client.catalog_search(artist_name, kind="albums", limit=25), "albums")
        return [
            DiscographyAlbum(
                album_id=f"qobuz_{item['id']}",
                title=self._with_version(str(item["title"]), str(item.get("version") or "")),
                artist=artist_name,
                url=f"https://open.qobuz.com/album/{item['id']}",
                release_type="",
                track_count=int(item.get("tracks_count") or 0),
                release_date=str(item.get("release_date_original") or "")[:10],
                explicit=bool(item.get("parental_warning")),
                is_hires=bool(item.get("hires") or int(item.get("maximum_bit_depth") or 0) >= 24),
                is_lossless=True,
                platform="qobuz",
                streamable=item.get("streamable") is not False,
            )
            for item in items
            if item.get("id") and item.get("title") and names_artist(_credit(item) or artist_name, artist_name)
        ]

    async def resolve_tidal_discography(
        self,
        artist_or_url: str,
        *,
        include_eps: bool = True,
        include_singles: bool = False,
        max_albums: int = 100,
        merge_apple: bool = True,
        merge_qobuz: bool = False,
    ) -> DiscographyResult:
        """List an artist's releases on Tidal, plus those that only Qobuz or Apple Music (US, JP) have."""
        if not self.tidal_configured():
            raise ValueError(
                "Tidal Client ID and Secret are required for Smart Discography. Configure them in Setup & Settings."
            )
        if time.monotonic() < self._tidal_cooldown_until:
            raise RuntimeError("Tidal API is temporarily rate-limited; try again shortly.")

        cache_key = (
            "discography", artist_or_url.strip().lower(), include_eps, include_singles, max_albums, merge_apple,
            merge_qobuz,
        )
        cached_ok, cached = self._cache_get(cache_key)
        if cached_ok and cached is not None:
            return cached  # type: ignore[return-value]
        country = self._tidal_country()
        artist_id = artist_name = ""
        raw_albums: list[DiscographyAlbum] = []
        for candidate_id, candidate_name in await self._resolve_tidal_artists(artist_or_url, country):
            albums = await self._fetch_tidal_artist_albums(candidate_id, candidate_name, country)
            if not artist_id or len(albums) > len(raw_albums):
                artist_id, artist_name, raw_albums = candidate_id, candidate_name, albums
            if any(
                a.streamable and _classify_release_type(a.release_type, a.track_count, a.title) == "ALBUM"
                for a in albums
            ):
                break

        combined_raw = list(raw_albums)

        def _core(album: DiscographyAlbum) -> str:
            return _normalize_album_compare(album.title, strip_editions=True) or normalize_title(album.title)

        extras = []
        if merge_qobuz:
            extras.append(await self._fetch_qobuz_artist_discography(artist_name))
        if merge_apple:
            apple = await self._fetch_itunes_artist_discography(artist_name, storefronts=("US", "JP"))
            # Two artists can have the very same name. The right one has albums that Tidal lists too.
            on_tidal = {_core(a) for a in raw_albums}
            pages = {a.page for a in apple if _core(a) in on_tidal}
            extras.append([a for a in apple if a.page in pages] if pages else apple)
        for albums in extras:
            known = {_core(a) for a in combined_raw if a.streamable}
            combined_raw += [a for a in albums if _core(a) and _core(a) not in known]

        filtered = filter_discography_albums(
            combined_raw,
            include_eps=include_eps,
            include_singles=include_singles,
            max_albums=max_albums,
        )
        result = DiscographyResult(
            artist_id=artist_id,
            artist_name=artist_name,
            artist_url=f"https://tidal.com/browse/artist/{artist_id}",
            albums=filtered,
            total_raw=len(combined_raw),
            filtered_out=max(0, len(combined_raw) - len(filtered)),
        )
        if filtered:
            self._cache_set(cache_key, result)
        return result

    async def resolve_tidal_album(
        self,
        album: str,
        artists: str = "",
        *,
        exclude_urls: set[str] | None = None,
    ) -> ResolvedAlbum | None:
        """Resolve an exact Tidal album URL via openapi.tidal.com/v2/searchResults (single US/configured region)."""
        if not self.tidal_configured():
            return None
        if not await self._wait_for_tidal():
            return None

        alb_clean = (album or "").strip()
        art_clean = (artists or "").strip()
        if not alb_clean:
            return None

        use_cache = not exclude_urls
        country = self._tidal_country()
        cache_key = ("tidal_album", alb_clean.lower(), art_clean.lower(), 0, country)
        if use_cache:
            cached_ok, cached_val = self._cache_get(cache_key)
            if cached_ok:
                return cached_val  # type: ignore[return-value]

        queries = self._build_search_queries(alb_clean, art_clean)
        best: ResolvedAlbum | None = None
        complete = True
        for query in queries:
            data = await self._tidal_search_request(
                query, country, include="albums,albums.artists"
            )
            if data is None:
                complete = False
                continue
            cand = self._pick_best_tidal_album_candidate(
                data, alb_clean, art_clean, country, exclude_urls=exclude_urls
            )
            if cand is not None and (best is None or cand.score > best.score):
                best = cand
                if best.score >= 95.0:
                    break

        if use_cache and (best is not None or complete):
            self._cache_set(cache_key, best)
        return best

    def _pick_best_tidal_album_candidate(
        self,
        payload: dict[str, Any],
        target_album: str,
        target_artists: str,
        country: str,
        *,
        exclude_urls: set[str] | None = None,
    ) -> ResolvedAlbum | None:
        included = payload.get("included") or []
        if not isinstance(included, list):
            return None

        artists_by_id: dict[str, str] = {}
        albums_by_id: dict[str, dict[str, Any]] = {}
        for item in included:
            if not isinstance(item, dict):
                continue
            itype = str(item.get("type") or "").lower()
            iid = str(item.get("id") or "").strip()
            if not iid:
                continue
            if itype == "artists":
                name = str((item.get("attributes") or {}).get("name") or "").strip()
                if name:
                    artists_by_id[iid] = name
            elif itype == "albums":
                albums_by_id[iid] = item

        if not albums_by_id:
            return None

        ordered_ids: list[str] = []
        raw_data = payload.get("data")
        data_items = (
            raw_data
            if isinstance(raw_data, list)
            else ([raw_data] if isinstance(raw_data, dict) else [])
        )
        for res in data_items:
            if not isinstance(res, dict):
                continue
            rel_albums = ((res.get("relationships") or {}).get("albums") or {}).get("data") or []
            if isinstance(rel_albums, list):
                for ref in rel_albums:
                    if isinstance(ref, dict):
                        aid = str(ref.get("id") or "").strip()
                        if aid in albums_by_id and aid not in ordered_ids:
                            ordered_ids.append(aid)
        for aid in albums_by_id:
            if aid not in ordered_ids:
                ordered_ids.append(aid)

        min_accept = (
            self._MIN_ACCEPT_SCORE
            if target_artists.strip()
            else self._MIN_ACCEPT_SCORE_NO_ARTIST
        )
        best: ResolvedAlbum | None = None
        for rank_idx, aid in enumerate(ordered_ids[:15]):
            url = f"https://tidal.com/browse/album/{aid}"
            if exclude_urls and url in exclude_urls:
                continue
            item = albums_by_id[aid]
            attrs = item.get("attributes") or {}
            if not self._is_tidal_item_streamable(attrs):
                continue
            title = str(attrs.get("title") or "").strip()
            version = str(attrs.get("version") or "").strip()
            full_title = (
                f"{title} ({version})" if version and version.lower() not in title.lower() else title
            )
            track_count = int(attrs.get("numberOfItems") or 0)
            media_tags = [str(t).upper() for t in (attrs.get("mediaTags") or [])]
            is_hires = "HIRES_LOSSLESS" in media_tags
            is_lossless = is_hires or ("LOSSLESS" in media_tags)

            art_names: list[str] = []
            rel_arts = ((item.get("relationships") or {}).get("artists") or {}).get("data") or []
            if isinstance(rel_arts, list):
                for aref in rel_arts:
                    if isinstance(aref, dict):
                        art_id = str(aref.get("id") or "").strip()
                        if art_id in artists_by_id and artists_by_id[art_id] not in art_names:
                            art_names.append(artists_by_id[art_id])
            artist_str = ", ".join(art_names)

            sc = score_api_album_candidate(
                cand_title=full_title,
                cand_artist=artist_str,
                track_count=track_count,
                target_album=target_album,
                target_artists=target_artists,
                is_lossless_tagged=is_lossless,
                is_hires_tagged=is_hires,
            )
            if sc < min_accept:
                continue
            sc += max(0.0, 2.0 - rank_idx * 0.15)
            cand = ResolvedAlbum(
                platform="tidal",
                url=url,
                title=full_title,
                artist=artist_str,
                track_count=track_count,
                storefront=country,
                score=sc,
                bit_depth=24 if is_hires else (16 if is_lossless else 0),
                is_hires=is_hires,
            )
            if best is None or cand.score > best.score:
                best = cand
        return best

    def _pick_best_tidal_candidate(
        self,
        payload: dict[str, Any],
        target_title: str,
        target_artists: str,
        target_duration: int,
        country: str,
        *,
        exclude_urls: set[str] | None = None,
    ) -> ResolvedTrack | None:
        included = payload.get("included") or []
        if not isinstance(included, list):
            return None

        artists_by_id: dict[str, str] = {}
        tracks_by_id: dict[str, dict[str, Any]] = {}
        for item in included:
            if not isinstance(item, dict):
                continue
            itype = str(item.get("type") or "").lower()
            iid = str(item.get("id") or "").strip()
            if not iid:
                continue
            if itype == "artists":
                name = str((item.get("attributes") or {}).get("name") or "").strip()
                if name:
                    artists_by_id[iid] = name
            elif itype == "tracks":
                tracks_by_id[iid] = item

        if not tracks_by_id:
            return None

        # Preserve Tidal's relevance order from data.relationships.tracks.data (supports list or dict data).
        ordered_ids: list[str] = []
        raw_data = payload.get("data")
        data_items = raw_data if isinstance(raw_data, list) else ([raw_data] if isinstance(raw_data, dict) else [])
        for res in data_items:
            if not isinstance(res, dict):
                continue
            rel_tracks = ((res.get("relationships") or {}).get("tracks") or {}).get("data") or []
            if isinstance(rel_tracks, list):
                for ref in rel_tracks:
                    if isinstance(ref, dict):
                        tid = str(ref.get("id") or "").strip()
                        if tid in tracks_by_id and tid not in ordered_ids:
                            ordered_ids.append(tid)
        for tid in tracks_by_id:
            if tid not in ordered_ids:
                ordered_ids.append(tid)

        min_accept = self._MIN_ACCEPT_SCORE if target_artists.strip() else self._MIN_ACCEPT_SCORE_NO_ARTIST
        best: ResolvedTrack | None = None
        for rank_idx, tid in enumerate(ordered_ids[:15]):
            url = f"https://tidal.com/browse/track/{tid}"
            if exclude_urls and url in exclude_urls:
                continue
            item = tracks_by_id[tid]
            attrs = item.get("attributes") or {}
            if not self._is_tidal_item_streamable(attrs):
                continue
            title = str(attrs.get("title") or "").strip()
            version = str(attrs.get("version") or "").strip()
            if version and version.lower() not in title.lower():
                full_title = f"{title} ({version})"
            else:
                full_title = title
            dur = parse_iso8601_duration(attrs.get("duration"))
            media_tags = [str(t).upper() for t in (attrs.get("mediaTags") or [])]
            is_hires = "HIRES_LOSSLESS" in media_tags
            is_lossless = is_hires or ("LOSSLESS" in media_tags)

            # Resolve track artist names from relationships.artists.data.
            art_names: list[str] = []
            rel_arts = ((item.get("relationships") or {}).get("artists") or {}).get("data") or []
            if isinstance(rel_arts, list):
                for aref in rel_arts:
                    if isinstance(aref, dict):
                        aid = str(aref.get("id") or "").strip()
                        if aid in artists_by_id and artists_by_id[aid] not in art_names:
                            art_names.append(artists_by_id[aid])
            artist_str = ", ".join(art_names)

            sc = score_api_track_candidate(
                cand_title=full_title,
                cand_artist=artist_str,
                cand_duration=dur,
                target_title=target_title,
                target_artists=target_artists,
                target_duration=target_duration,
                is_lossless_tagged=is_lossless,
                is_hires_tagged=is_hires,
            )
            if sc < min_accept:
                continue
            sc += max(0.0, 2.0 - rank_idx * 0.15)
            cand = ResolvedTrack(
                platform="tidal",
                url=url,
                title=full_title,
                artist=artist_str,
                duration=dur,
                storefront=country,
                score=sc,
                bit_depth=24 if is_hires else (16 if is_lossless else 0),
                is_hires=is_hires,
            )
            if _better(cand, best, target_duration):
                best = cand
        return best

    # ── Qobuz Catalog API (user_auth_token + auto-scraped X-App-Id) ───────────

    @staticmethod
    def _qobuz_sample_rate_hz(raw_sr: Any) -> int:
        try:
            sr = float(raw_sr or 0)
        except (TypeError, ValueError):
            return 0
        if sr <= 0:
            return 0
        return int(round(sr * 1000)) if sr < 1000 else int(round(sr))

    @staticmethod
    def _qobuz_track_artist(item: dict[str, Any]) -> str:
        names: list[str] = []
        perf = item.get("performer")
        if isinstance(perf, dict):
            pname = str(perf.get("name") or "").strip()
            if pname:
                names.append(pname)
        alb = item.get("album")
        if isinstance(alb, dict):
            a_art = alb.get("artist")
            if isinstance(a_art, dict):
                aname = str(a_art.get("name") or "").strip()
                if aname and aname.lower() not in {n.lower() for n in names}:
                    names.append(aname)
        return ", ".join(names)

    async def resolve_qobuz(
        self,
        title: str,
        artists: str = "",
        duration: int = 0,
        *,
        min_bit_depth: int = 0,
        exclude_urls: set[str] | None = None,
    ) -> ResolvedTrack | None:
        """Resolve an exact Qobuz track URL via catalog/search with exact bit-depth metadata."""
        if not self.qobuz_configured():
            return None
        t_clean = (title or "").strip()
        a_clean = (artists or "").strip()
        if not t_clean:
            return None

        use_cache = not exclude_urls
        cache_key = ("qobuz", t_clean.lower(), a_clean.lower(), int(duration or 0), int(min_bit_depth or 0))
        if use_cache:
            cached_ok, cached_val = self._cache_get(cache_key)
            if cached_ok:
                return cached_val

        min_accept = self._MIN_ACCEPT_SCORE if a_clean else self._MIN_ACCEPT_SCORE_NO_ARTIST
        queries = self._build_search_queries(t_clean, a_clean)
        best: ResolvedTrack | None = None
        complete = True

        for query in queries:
            data = await self.qobuz_client.catalog_search(query, kind="tracks", limit=10)
            if not isinstance(data, dict):
                complete = False
                continue
            tracks_box = data.get("tracks") or {}
            items = tracks_box.get("items") if isinstance(tracks_box, dict) else None
            if not isinstance(items, list):
                continue
            for rank_idx, item in enumerate(items[:10]):
                if not isinstance(item, dict):
                    continue
                if item.get("streamable") is False:
                    continue
                tid = str(item.get("id") or "").strip()
                t_name = str(item.get("title") or "").strip()
                version = str(item.get("version") or "").strip()
                if version and version.lower() not in t_name.lower():
                    full_title = f"{t_name} ({version})"
                else:
                    full_title = t_name
                if not tid or not full_title:
                    continue
                url = f"https://open.qobuz.com/track/{tid}"
                if exclude_urls and url in exclude_urls:
                    continue
                if _is_unwanted_concert(str((item.get("album") or {}).get("title") or ""), t_clean, duration):
                    continue

                bit_depth = int(item.get("maximum_bit_depth") or 0)
                sample_rate = self._qobuz_sample_rate_hz(item.get("maximum_sampling_rate"))
                is_hires = bool(item.get("hires") or item.get("hires_streamable") or bit_depth >= 24)
                if bit_depth == 0 and is_hires:
                    bit_depth = 24
                elif bit_depth == 0:
                    bit_depth = 16
                if min_bit_depth and bit_depth < min_bit_depth:
                    continue

                a_name = self._qobuz_track_artist(item)
                dur = int(item.get("duration") or 0)
                sc = score_api_track_candidate(
                    cand_title=full_title,
                    cand_artist=a_name,
                    cand_duration=dur,
                    target_title=t_clean,
                    target_artists=a_clean,
                    target_duration=int(duration or 0),
                    is_lossless_tagged=(bit_depth >= 16),
                    is_hires_tagged=is_hires,
                )
                if sc < min_accept:
                    continue
                sc += max(0.0, 2.0 - rank_idx * 0.15)
                cand = ResolvedTrack(
                    platform="qobuz",
                    url=url,
                    title=full_title,
                    artist=a_name,
                    duration=dur,
                    storefront="QOBUZ",
                    score=sc,
                    bit_depth=bit_depth,
                    sample_rate=sample_rate,
                    is_hires=is_hires,
                )
                if _better(cand, best, int(duration or 0)):
                    best = cand
            if best is not None and best.score >= 95.0 and same_length(int(duration or 0), best.duration):
                break

        if use_cache and (best is not None or complete):
            self._cache_set(cache_key, best)
        return best

    async def resolve_qobuz_album(
        self,
        album: str,
        artists: str = "",
        *,
        exclude_urls: set[str] | None = None,
    ) -> ResolvedAlbum | None:
        """Resolve an exact Qobuz album URL via catalog/search."""
        if not self.qobuz_configured():
            return None
        alb_clean = (album or "").strip()
        art_clean = (artists or "").strip()
        if not alb_clean:
            return None

        use_cache = not exclude_urls
        cache_key = ("qobuz_album", alb_clean.lower(), art_clean.lower(), 0)
        if use_cache:
            cached_ok, cached_val = self._cache_get(cache_key)
            if cached_ok:
                return cached_val  # type: ignore[return-value]

        min_accept = self._MIN_ACCEPT_SCORE if art_clean else self._MIN_ACCEPT_SCORE_NO_ARTIST
        queries = self._build_search_queries(alb_clean, art_clean)
        best: ResolvedAlbum | None = None
        complete = True

        for query in queries:
            data = await self.qobuz_client.catalog_search(query, kind="albums", limit=10)
            if not isinstance(data, dict):
                complete = False
                continue
            albums_box = data.get("albums") or {}
            items = albums_box.get("items") if isinstance(albums_box, dict) else None
            if not isinstance(items, list):
                continue
            for rank_idx, item in enumerate(items[:10]):
                if not isinstance(item, dict):
                    continue
                if item.get("streamable") is False:
                    continue
                aid = str(item.get("id") or "").strip()
                a_title = str(item.get("title") or "").strip()
                version = str(item.get("version") or "").strip()
                if version and version.lower() not in a_title.lower():
                    full_title = f"{a_title} ({version})"
                else:
                    full_title = a_title
                if not aid or not full_title:
                    continue
                url = f"https://open.qobuz.com/album/{aid}"
                if exclude_urls and url in exclude_urls:
                    continue

                art_obj = item.get("artist") or {}
                a_name = str(art_obj.get("name") or "").strip() if isinstance(art_obj, dict) else ""
                track_count = int(item.get("tracks_count") or 0)
                bit_depth = int(item.get("maximum_bit_depth") or 0)
                sample_rate = self._qobuz_sample_rate_hz(item.get("maximum_sampling_rate"))
                is_hires = bool(item.get("hires") or item.get("hires_streamable") or bit_depth >= 24)
                if bit_depth == 0:
                    bit_depth = 24 if is_hires else 16

                sc = score_api_album_candidate(
                    cand_title=full_title,
                    cand_artist=a_name,
                    track_count=track_count,
                    target_album=alb_clean,
                    target_artists=art_clean,
                    is_lossless_tagged=(bit_depth >= 16),
                    is_hires_tagged=is_hires,
                )
                if sc < min_accept:
                    continue
                sc += max(0.0, 2.0 - rank_idx * 0.15)
                cand = ResolvedAlbum(
                    platform="qobuz",
                    url=url,
                    title=full_title,
                    artist=a_name,
                    track_count=track_count,
                    storefront="QOBUZ",
                    score=sc,
                    bit_depth=bit_depth,
                    sample_rate=sample_rate,
                    is_hires=is_hires,
                )
                if best is None or cand.score > best.score:
                    best = cand
            if best is not None and best.score >= 95.0:
                break

        if use_cache and (best is not None or complete):
            self._cache_set(cache_key, best)
        return best

    # ── Apple iTunes Search API ──────────────────────────────────────────────
    #
    # Songs and albums come from the US store, or from the Japanese one when nobody else has them. The
    # other stores are read only to learn a song's original-script name.

    async def _itunes_request(self, endpoint: str, params: dict[str, str]) -> list[dict[str, Any]]:
        """Ask iTunes for results. Raises SearchUnavailable instead of pretending nothing was found."""
        await self.pacer.wait_turn()
        if params.get("country") == "JP" and endpoint == "search":
            params = {**params, "lang": "en_us"}
        url = f"https://itunes.apple.com/{endpoint}?{urllib.parse.urlencode(params)}"
        headers = {"Accept": "application/json", "User-Agent": "BitChordArchiver/1.0"}
        try:
            status, _, data = await self._fetch_json("GET", url, headers)
        except Exception as exc:
            if self.logs:
                self.logs.warn("resolver", f"iTunes ({params.get('country')}) error: {exc}")
            raise SearchUnavailable(str(exc)) from exc
        if status in (403, 429):
            wait = self.pacer.refused()
            if self.logs:
                self.logs.warn("resolver", f"Apple refused a search (HTTP {status}); pausing {wait:.0f}s")
            raise SearchUnavailable(f"HTTP {status}")
        if status != 200 or not isinstance(data, dict):
            raise SearchUnavailable(f"HTTP {status}")
        self.pacer.accepted()
        items = data.get("results")
        return [i for i in items if isinstance(i, dict)] if isinstance(items, list) else []

    async def _itunes_search(self, query: str, country: str, entity: str) -> list[dict[str, Any]]:
        limit = "25" if has_foreign_script(query) else "10"
        return await self._itunes_request(
            "search", {"term": query[:200], "entity": entity, "limit": limit, "country": country}
        )

    async def _local_names(
        self, items: list[dict[str, Any]], stores: tuple[str, ...], id_key: str, title_key: str
    ) -> dict[str, tuple[tuple[str, str], ...]]:
        """Names the same items carry in other stores, keyed by Apple ID."""
        ids = list(dict.fromkeys(str(i[id_key]) for i in items if i.get(id_key)))[:50]
        names: dict[str, list[tuple[str, str]]] = {}
        for store in stores if ids else ():
            for item in await self._itunes_request("lookup", {"id": ",".join(ids), "country": store}):
                title = str(item.get(title_key) or "").strip()
                if title and item.get(id_key):
                    names.setdefault(str(item[id_key]), []).append(
                        (title, str(item.get("artistName") or "").strip())
                    )
        return {key: tuple(val) for key, val in names.items()}

    async def resolve_itunes(
        self, title: str, artists: str = "", duration: int = 0
    ) -> ResolvedTrack | None:
        """Find a song in the US Apple Music store, recognising it by its original-script name too."""
        t_clean = (title or "").strip()
        a_clean = (artists or "").strip()
        if not t_clean:
            return None
        cache_key = ("apple", t_clean.lower(), a_clean.lower(), int(duration or 0))
        cached_ok, cached_val = self._cache_get(cache_key)
        if cached_ok:
            return cached_val

        best: ResolvedTrack | None = None
        seen: dict[str, dict[str, Any]] = {}
        stores = local_name_stores(t_clean, a_clean)
        queries = self._build_search_queries(t_clean, a_clean)
        try:
            if stores and has_foreign_script(t_clean) and len(split_bilingual_title_variants(t_clean)) == 1:
                # No English title to search for: ask the song's home store, then find the same
                # track ID in the US store.
                best = await self._resolve_via_home_store(t_clean, a_clean, int(duration or 0), stores)
                queries = queries[:1]
            for query in queries if best is None else ():
                results = await self._itunes_search(query, "US", "song")
                found = self._pick_best_itunes_candidate(results, t_clean, a_clean, int(duration or 0), "US")
                if found is not None and _better(found, best, int(duration or 0)):
                    best = found
                if best is not None and same_length(int(duration or 0), best.duration):
                    break
                for item in results:
                    seen.setdefault(str(item.get("trackId") or ""), item)
            if best is None and seen and stores:
                items = [i for key, i in seen.items() if key]
                names = await self._local_names(items, stores, "trackId", "trackName")
                best = self._pick_best_itunes_candidate(
                    items, t_clean, a_clean, int(duration or 0), "US", names=names
                )
        except SearchUnavailable:
            return best
        self._cache_set(cache_key, best)
        return best

    async def resolve_itunes_japan(self, title: str, artists: str = "", duration: int = 0) -> ResolvedTrack | None:
        """Find a song in the Japanese store. It has songs that the US store lacks, many Indian ones among them."""
        t_clean, a_clean, length = (title or "").strip(), (artists or "").strip(), int(duration or 0)
        if not t_clean:
            return None
        cache_key = ("apple_jp", t_clean.lower(), a_clean.lower(), length)
        cached_ok, cached_val = self._cache_get(cache_key)
        if cached_ok:
            return cached_val
        best: ResolvedTrack | None = None
        try:
            for query in self._build_search_queries(t_clean, a_clean)[:2]:
                results = await self._itunes_search(query, "JP", "song")
                found = self._pick_best_itunes_candidate(results, t_clean, a_clean, length, "JP")
                if found is not None and _better(found, best, length):
                    best = found
                if best is not None and same_length(length, best.duration):
                    break
        except SearchUnavailable:
            return best
        self._cache_set(cache_key, best)
        return best

    async def find_song_name(
        self, title: str, artists: str = "", duration: int = 0, video_id: str = ""
    ) -> song_names.SongName | None:
        """Learn a song's catalog title, artist and length from YouTube Music, for any script."""
        clean = strip_title_clutter(title)
        if not clean or time.monotonic() < self._names_paused_until:
            return None
        key = ("song_name", clean.lower(), artists.lower(), video_id)
        ok, known = self._cache_get(key)
        if ok:
            return known
        credit = limit_artists_for_query(artists, max_artists=2)
        headers = {
            "Content-Type": "application/json",
            "Origin": "https://music.youtube.com",
            "User-Agent": "Mozilla/5.0",
        }
        try:
            status, _, data = await self._fetch_json(
                "POST", song_names.SEARCH_URL, headers, song_names.search_body(f"{clean} {credit}".strip())
            )
        except Exception as exc:
            self.names_failed += 1
            if self.logs:
                self.logs.warn("resolver", f"YouTube Music search error: {exc}")
            return None
        if status != 200:
            self._pause_names(status)
            return None
        results = song_names.parse_results(data)
        # BitChord's own video is the requested song by definition.
        best = next((r for r in results if video_id and r.video_id == video_id), None)
        if best is None:
            lengths = self._home_lengths.get((clean.lower(), artists.lower()), ())

            def _confirmed(artist_id: str) -> song_names.SongName | None:
                return next(
                    (
                        r
                        for r in results
                        if song_names.is_same_song(r, clean, artists, lengths, duration, artist_id)
                    ),
                    None,
                )

            best = _confirmed("")
            if best is None and results and has_foreign_script(artists):
                best = _confirmed(await self._youtube_artist_id(credit, headers))
        self._cache_set(key, best)
        return best

    def _pause_names(self, status: int) -> None:
        self.names_failed += 1
        self._names_paused_until = time.monotonic() + 120.0
        if self.logs:
            self.logs.warn("resolver", f"YouTube Music refused a request (HTTP {status}); pausing 120s")

    def names_paused(self) -> bool:
        return time.monotonic() < self._names_paused_until

    async def similar_songs(self, video_id: str) -> list[song_names.SongName]:
        """About 50 songs that YouTube Music plays after this one. Raises SearchUnavailable without an answer."""
        songs = await self._read_songs(song_names.RADIO_URL, song_names.radio_body(video_id))
        return [s for s in songs if s.video_id != video_id]

    async def songs_by_id(self, video_ids: list[str]) -> list[song_names.SongName]:
        """What YouTube Music knows about these songs, in one request. Raises SearchUnavailable without an answer."""
        return await self._read_songs(song_names.QUEUE_URL, song_names.queue_body(video_ids))

    async def _read_songs(self, url: str, body: bytes) -> list[song_names.SongName]:
        if self.names_paused():
            raise SearchUnavailable("it refused an earlier request")
        headers = {
            "Content-Type": "application/json",
            "Origin": "https://music.youtube.com",
            "User-Agent": "Mozilla/5.0",
        }

        def _read() -> tuple[int, list[song_names.SongName]]:
            # Half a megabyte of JSON: read here, in its own thread, so nothing else has to wait for it.
            status, _, raw = self._http_fetch("POST", url, headers, body, self._HTTP_TIMEOUT * 2)
            return status, song_names.parse_radio(json.loads(raw)) if status == 200 else []

        try:
            status, songs = await netutil.run_blocking(_read)
        except Exception as exc:
            raise SearchUnavailable(str(exc)) from exc
        if status != 200:
            self._pause_names(status)
            raise SearchUnavailable(f"HTTP {status}")
        return songs

    async def _youtube_artist_id(self, artists: str, headers: dict[str, str]) -> str:
        key = ("youtube_artist", artists.lower())
        ok, known = self._cache_get(key)
        if ok:
            return known
        try:
            status, _, data = await self._fetch_json(
                "POST", song_names.SEARCH_URL, headers, song_names.search_body(artists, artists=True)
            )
        except Exception:
            return ""
        if status != 200:
            return ""
        artist_id = song_names.first_artist_id(data)
        self._cache_set(key, artist_id)
        return artist_id

    async def _resolve_via_home_store(
        self, title: str, artists: str, duration: int, stores: tuple[str, ...]
    ) -> ResolvedTrack | None:
        credit = limit_artists_for_query(artists, max_artists=2)
        for store in stores:
            if store in _STORES_WITHOUT_SONG_SEARCH:
                continue
            items = await self._itunes_search(f"{title} {credit}".strip(), store, "song")
            matches = self._matching_songs(items, title, artists, duration)
            if not matches and artists:
                # The store may spell the artist differently: 'Palmy' for 'ปาล์มมี่'.
                by_title = self._matching_songs(items, title, "", duration)
                if by_title:
                    artist_ids = await self._artist_ids(credit, store)
                    matches = [i for i in by_title if str(i.get("artistId") or "") in artist_ids]
            if not matches:
                continue
            # The best match shows which recording is meant. The same title by a changed line-up, or
            # with a clearly different length, is a cover or a re-recording.
            top = matches[0]
            top_length = int(top.get("trackTimeMillis") or 0)
            if len(self._home_lengths) > self._CACHE_MAX:
                self._home_lengths.clear()
            self._home_lengths[(title.lower(), artists.lower())] = (int(round(top_length / 1000)),)
            matches = [
                i
                for i in matches[:10]
                if normalize_artist(i.get("artistName")) == normalize_artist(top.get("artistName"))
                and abs(int(i.get("trackTimeMillis") or 0) - top_length) <= 15000
            ]
            ids = [str(i["trackId"]) for i in matches]
            sold = {
                str(i.get("trackId")): i
                for i in await self._itunes_request("lookup", {"id": ",".join(ids), "country": "US"})
            }
            for item in matches:
                listed = sold.get(str(item["trackId"]))
                if listed is None:
                    continue
                url = clean_apple_track_url(str(listed.get("trackViewUrl") or ""), track_id=listed["trackId"])
                return ResolvedTrack(
                    platform="apple",
                    url=url,
                    title=str(listed.get("trackName") or ""),
                    artist=str(listed.get("artistName") or ""),
                    duration=int(round(int(listed.get("trackTimeMillis") or 0) / 1000)),
                    storefront="US",
                    score=95.0,
                    artist_slug=extract_apple_artist_slug(listed.get("artistViewUrl")),
                    names=((str(item.get("trackName") or ""), str(item.get("artistName") or "")),),
                )
        return None

    def _matching_songs(
        self, items: list[dict[str, Any]], title: str, artists: str, duration: int
    ) -> list[dict[str, Any]]:
        """Store results that are the requested song, best first. Studio albums before live ones."""
        accept = self._MIN_ACCEPT_SCORE if artists else 60.0
        scored = []
        for rank, item in enumerate(items):
            if not item.get("trackId") or not item.get("trackName"):
                continue
            score = score_api_track_candidate(
                str(item["trackName"]),
                str(item.get("artistName") or ""),
                int(round(int(item.get("trackTimeMillis") or 0) / 1000)),
                title,
                artists,
                duration,
            )
            if score < accept:
                continue
            if _LIVE_ALBUM_RE.search(str(item.get("collectionName") or "")) and "live" not in title.lower():
                score -= 5.0
            fits = same_length(duration, int(round(int(item.get("trackTimeMillis") or 0) / 1000)))
            scored.append((not fits, -score, rank, item))
        return [item for *_, item in sorted(scored, key=lambda s: s[:3])]

    async def _artist_ids(self, artists: str, store: str) -> set[str]:
        """Apple's IDs for an artist name in one store."""
        key = ("apple_artist", artists.lower(), store)
        ok, known = self._cache_get(key)
        if ok:
            return known
        items = await self._itunes_request(
            "search", {"term": artists[:120], "entity": "musicArtist", "limit": "2", "country": store}
        )
        ids = {str(i["artistId"]) for i in items if i.get("artistId")}
        self._cache_set(key, ids)
        return ids

    async def resolve_itunes_album(
        self, album: str, artists: str = "", *, store: str = "US", track_count: int = 0
    ) -> ResolvedAlbum | None:
        """Find an album in one Apple Music store. With ``track_count`` it must not have fewer songs, and may be a single."""
        alb_clean = (album or "").strip()
        art_clean = (artists or "").strip()
        if not alb_clean:
            return None
        cache_key: tuple[Any, ...] = ("apple_album", alb_clean.lower(), art_clean.lower(), store)
        if track_count and cache_key not in self._known_albums:
            cache_key += (track_count,)
        cached_ok, cached_val = self._cache_get(cache_key)
        if cached_ok:
            return cached_val  # type: ignore[return-value]

        best: ResolvedAlbum | None = None
        seen: dict[str, dict[str, Any]] = {}
        try:
            for query in self._build_search_queries(alb_clean, art_clean):
                results = await self._itunes_search(query, store, "album")
                best = self._pick_best_itunes_album_candidate(
                    results, alb_clean, art_clean, store, wanted_tracks=track_count
                )
                if best is not None:
                    break
                for item in results:
                    seen.setdefault(str(item.get("collectionId") or ""), item)
            stores = local_name_stores(alb_clean, art_clean) if store == "US" else ()
            if best is None and seen and stores:
                items = [i for key, i in seen.items() if key]
                names = await self._local_names(items, stores, "collectionId", "collectionName")
                best = self._pick_best_itunes_album_candidate(
                    items, alb_clean, art_clean, store, names=names, wanted_tracks=track_count
                )
        except SearchUnavailable:
            return best
        self._cache_set(cache_key, best)
        return best

    # ── Album track lists ────────────────────────────────────────────────────

    async def album_tracks(self, platform: str, url: str) -> list[AlbumTrack]:
        """List the songs of an album, or [] when the list can't be read."""
        item_id = extract_url_item_id(url)
        if not item_id:
            return []
        try:
            if platform == "apple":
                m = _APPLE_PATH_RE.match(urllib.parse.urlsplit(url).path)
                items = await self._itunes_request(
                    "lookup",
                    {
                        "id": item_id,
                        "entity": "song",
                        "limit": "200",
                        "country": m.group("store").upper() if m else "US",
                    },
                )
                return [
                    AlbumTrack(
                        str(i["trackName"]),
                        str(i.get("artistName") or ""),
                        int(round(int(i.get("trackTimeMillis") or 0) / 1000)),
                    )
                    for i in items
                    if i.get("trackName") and str(i.get("kind") or "song") == "song"
                ]
            if platform == "tidal":
                return await self._tidal_album_tracks(item_id)
            if platform == "qobuz":
                data = await self.qobuz_client.get_album(item_id)
                items = ((data or {}).get("tracks") or {}).get("items") or []
                return [
                    AlbumTrack(
                        self._with_version(str(i.get("title") or ""), str(i.get("version") or "")),
                        self._qobuz_track_artist(i) or str(((data or {}).get("artist") or {}).get("name") or ""),
                        int(i.get("duration") or 0),
                    )
                    for i in items
                    if isinstance(i, dict) and i.get("title")
                ]
        except SearchUnavailable:
            pass
        return []

    async def track_details(self, platform: str, item_id: str) -> AlbumTrack | None:
        """What a store calls the track behind a link, or None when it can't be read."""
        store = "US"
        if platform == "apple":
            try:
                for store in ("US", "JP"):
                    items = await self._itunes_request("lookup", {"id": item_id, "country": store})
                    item = next((i for i in items if i.get("trackName")), {})
                    if item:
                        break
            except SearchUnavailable:
                return None
            title, artist = str(item.get("trackName") or ""), str(item.get("artistName") or "")
            seconds = round(int(item.get("trackTimeMillis") or 0) / 1000)
        elif platform == "qobuz":
            item = await self.qobuz_client.get_track(item_id) or {}
            title, artist = str(item.get("title") or ""), self._qobuz_track_artist(item)
            title = self._with_version(title, str(item.get("version") or ""))
            seconds = int(item.get("duration") or 0)
        else:
            data = await self._tidal_get_request(
                f"https://openapi.tidal.com/v2/tracks/{item_id}?countryCode={self._tidal_country()}&include=artists"
            )
            item = ((data or {}).get("data") or {}).get("attributes") or {}
            title = self._with_version(str(item.get("title") or ""), str(item.get("version") or ""))
            artist = ", ".join(
                str((i.get("attributes") or {}).get("name") or "")
                for i in (data or {}).get("included") or []
                if str(i.get("type") or "").lower() == "artists" and (i.get("attributes") or {}).get("name")
            )
            seconds = parse_iso8601_duration(item.get("duration"))
        return AlbumTrack(title, artist, seconds, store) if title else None

    @staticmethod
    def _with_version(title: str, version: str) -> str:
        version = version.strip()
        return f"{title} ({version})" if version and version.lower() not in title.lower() else title

    async def _tidal_album_tracks(self, album_id: str) -> list[AlbumTrack]:
        country = self._tidal_country()
        next_url = (
            f"https://openapi.tidal.com/v2/albums/{album_id}/relationships/items"
            f"?countryCode={country}&include=items,items.artists"
        )
        tracks: dict[str, AlbumTrack] = {}
        for _ in range(15):
            data = await self._tidal_get_request(next_url)
            if data is None:
                return []
            included = [i for i in data.get("included") or [] if isinstance(i, dict)]
            artists = {
                str(i.get("id")): str((i.get("attributes") or {}).get("name") or "")
                for i in included
                if str(i.get("type") or "").lower() == "artists"
            }
            for item in included:
                if str(item.get("type") or "").lower() != "tracks":
                    continue
                attrs = item.get("attributes") or {}
                refs = ((item.get("relationships") or {}).get("artists") or {}).get("data") or []
                credit = ", ".join(
                    artists[str(ref.get("id"))] for ref in refs if artists.get(str(ref.get("id")))
                )
                if attrs.get("title"):
                    tracks[str(item.get("id"))] = AlbumTrack(
                        self._with_version(str(attrs["title"]), str(attrs.get("version") or "")),
                        credit,
                        parse_iso8601_duration(attrs.get("duration")),
                    )
            raw_next = str((data.get("links") or {}).get("next") or "").strip()
            if not raw_next:
                break
            next_url = str(self._tidal_next_url(raw_next))
            for param in (f"countryCode={country}", "include=items,items.artists"):
                if param.split("=")[0] + "=" not in next_url:
                    next_url += ("&" if "?" in next_url else "?") + param
        return list(tracks.values())

    def _pick_best_itunes_album_candidate(
        self,
        results: list[dict[str, Any]],
        target_album: str,
        target_artists: str,
        country: str,
        *,
        names: dict[str, tuple[tuple[str, str], ...]] | None = None,
        wanted_tracks: int = 0,
    ) -> ResolvedAlbum | None:
        min_accept = (
            self._MIN_ACCEPT_SCORE
            if target_artists.strip()
            else self._MIN_ACCEPT_SCORE_NO_ARTIST
        )
        best: ResolvedAlbum | None = None
        for rank_idx, item in enumerate(results[:50]):
            if not isinstance(item, dict):
                continue
            if str(item.get("wrapperType") or "").lower() not in ("collection", ""):
                continue
            if str(item.get("collectionType") or "Album").lower() != "album":
                continue
            col_name = str(item.get("collectionName") or "").strip()
            artist_name = str(item.get("artistName") or "").strip()
            raw_url = str(item.get("collectionViewUrl") or "").strip()
            url = clean_apple_album_url(raw_url)
            if not col_name or not url:
                continue

            track_count = int(item.get("trackCount") or 0)
            if track_count < wanted_tracks or (wanted_tracks == 1 and track_count > 3):
                continue
            slug = extract_apple_artist_slug(item.get("artistViewUrl"))
            aliases = (slug,) if slug and slug.lower() != artist_name.lower() else ()

            sc = score_api_album_candidate(
                cand_title=col_name,
                cand_artist=artist_name,
                track_count=track_count,
                target_album=target_album,
                target_artists=target_artists,
                extra_artist_aliases=aliases,
                other_names=(names or {}).get(str(item.get("collectionId") or ""), ()),
                is_single=0 < wanted_tracks <= 3,
            )
            if sc < min_accept:
                continue
            sc += max(0.0, 2.0 - rank_idx * 0.15)
            cand = ResolvedAlbum(
                platform="apple",
                url=url,
                title=col_name,
                artist=artist_name,
                track_count=track_count,
                storefront=country,
                score=sc,
                artist_slug=slug,
            )
            if best is None or cand.score > best.score:
                best = cand
        return best

    def _pick_best_itunes_candidate(
        self,
        results: list[dict[str, Any]],
        target_title: str,
        target_artists: str,
        target_duration: int,
        country: str,
        *,
        names: dict[str, tuple[tuple[str, str], ...]] | None = None,
    ) -> ResolvedTrack | None:
        min_accept = self._MIN_ACCEPT_SCORE if target_artists.strip() else self._MIN_ACCEPT_SCORE_NO_ARTIST
        best: ResolvedTrack | None = None
        for rank_idx, item in enumerate(results[:50]):
            if not isinstance(item, dict):
                continue
            if str(item.get("wrapperType") or "").lower() not in ("track", ""):
                continue
            if str(item.get("kind") or "song").lower() != "song":
                continue
            track_name = str(item.get("trackName") or "").strip()
            artist_name = str(item.get("artistName") or "").strip()
            raw_url = str(item.get("trackViewUrl") or "").strip()
            track_id = item.get("trackId") or ""
            if not track_name or not raw_url:
                continue
            if _is_unwanted_concert(str(item.get("collectionName") or ""), target_title, target_duration):
                continue

            dur_ms = int(item.get("trackTimeMillis") or 0)
            dur = int(round(dur_ms / 1000.0)) if dur_ms > 0 else 0
            slug = extract_apple_artist_slug(item.get("artistViewUrl"))
            aliases = (slug,) if slug and slug.lower() != artist_name.lower() else ()

            sc = score_api_track_candidate(
                cand_title=track_name,
                cand_artist=artist_name,
                cand_duration=dur,
                target_title=target_title,
                target_artists=target_artists,
                target_duration=target_duration,
                extra_artist_aliases=aliases,
                other_names=(names or {}).get(str(track_id), ()),
            )
            if sc < min_accept:
                continue
            url = clean_apple_track_url(raw_url, track_id=track_id)
            if not url:
                continue
            sc += max(0.0, 2.0 - rank_idx * 0.15)
            cand = ResolvedTrack(
                platform="apple",
                url=url,
                title=track_name,
                artist=artist_name,
                duration=dur,
                storefront=country,
                score=sc,
                artist_slug=slug,
                names=(names or {}).get(str(track_id), ()),
            )
            if _better(cand, best, target_duration):
                best = cand
        return best

    @staticmethod
    def _build_search_queries(title: str, artists: str) -> list[str]:
        """Full title first, then the English half, the original half, and the first artist alone."""
        variants = split_bilingual_title_variants(title) or [title]
        halves = sorted(variants[1:], key=has_foreign_script)
        credit = limit_artists_for_query(artists, max_artists=2)
        first = limit_artists_for_query(artists, max_artists=1)
        pairs = [(v, credit) for v in (variants[0], *halves)]
        if first != credit:
            pairs += [(v, first) for v in (halves or variants[:1])]
        queries = list(dict.fromkeys(f"{v} {a}".strip() for v, a in pairs))
        return queries[:5]
