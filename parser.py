from __future__ import annotations

from difflib import SequenceMatcher
from functools import lru_cache
import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Callable, Sequence

# Version / arrangement tokens that distinguish distinct recordings of the same song.
_VERSION_KEYWORDS = (
    "radio edit",
    "extended mix",
    "extended version",
    "club mix",
    "original mix",
    "piano version",
    "sped up",
    "music box",
    "acoustic",
    "unplugged",
    "instrumental",
    "karaoke",
    "rehearsal",
    "acapella",
    "a cappella",
    "orchestral",
    "nightcore",
    "stripped",
    "sessions",
    "session",
    "slowed",
    "reverb",
    "lofi",
    "lo-fi",
    "remix",
    "live",
    "demo",
    "cover",
    "dub",
    "vip",
    "extended",
)

_VERSION_TOKEN_RE = re.compile(
    r"\b("
    + "|".join(re.escape(k).replace(r"\ ", r"\s+") for k in _VERSION_KEYWORDS)
    + r")\b",
    re.IGNORECASE,
)

# Noise parentheticals / brackets stripped when normalizing titles.
_NOISE_BRACKET_RE = re.compile(
    r"[\(\[\{（【]\s*(?:official(?:\s+(?:audio|video|music\s+video|visualizer|lyric\s+video|hd|4k))?"
    r"|audio|video|music\s+video|visualizer|lyrics?|lyric\s+video|full\s+song|full\s+audio"
    r"|remaster(?:ed)?(?:\s+\d{4})?|hd|hq|hi[\s-]?res(?:\s+lossless)?|lossless"
    r"|explicit|clean|album\s+version|single\s+version|digital\s+master"
    r"|feat\.?[^)\]\}）】]*|ft\.?[^)\]\}）】]*|from\s+[^)\]\}）】]*)\s*[\)\]\}）】]",
    re.IGNORECASE,
)

_ANY_BRACKET_RE = re.compile(r"[\(\[\{（【]([^)\]\}）】]+)[\)\]\}）】]")
_TRAILING_DASH_RE = re.compile(r"\s+[-–—]\s+([^–—]+)$")
_ARTIST_SPLIT_RE = re.compile(r"\s*(?:,|&|\bfeat\.?\b|\bft\.?\b|/|;|·|、|\band\b|\bx\b)\s*", re.IGNORECASE)
_WS_RE = re.compile(r"\s+")

_URL_RE = re.compile(
    r"(https?://(?:(?:listen\.|www\.)?tidal\.com|(?:open\.|play\.|www\.)?qobuz\.com|(?:beta\.)?music\.apple\.com|(?:open\.|play\.)?spotify\.com|(?:music\.|www\.|m\.)?youtube\.com|youtu\.be)/\S+)",
    re.IGNORECASE,
)
_TRAILING_PUNCT = ".,);]>\'\"!?"

_QUALITY_COLON_RE = re.compile(
    r"Quality\s*:\s*(\d+)\s*-?\s*bit\s*[-/\s]+\s*(\d+(?:\.\d+)?)\s*kHz\s+(ALAC|FLAC)\b",
    re.IGNORECASE | re.DOTALL,
)
_SEVERAL_QUALITIES_RE = re.compile(r"Quality\s*:\s*([^\n]*\|[^\n]*)", re.IGNORECASE)
_LISTED_QUALITY_RE = re.compile(r"(\d+)\s*-?\s*bit\s*[-/\s]+\s*(\d+(?:\.\d+)?)\s*kHz\s+(ALAC|FLAC)\b", re.IGNORECASE)
_QUALITY_FMT_FIRST_RE = re.compile(
    r"\b(FLAC|ALAC)\s+(\d+)\s*-?\s*bit\s*[-/\s]+\s*(\d+(?:\.\d+)?)\s*kHz\b",
    re.IGNORECASE | re.DOTALL,
)
_QUALITY_LABEL_RE = re.compile(
    r"(?:BITRATE|QUALITY)\s*[➺→:\-]+\s*(?:(FLAC|ALAC)\s*)?(\d+)\s*-?\s*bit\s*[-/\s]+\s*(\d+(?:\.\d+)?)\s*kHz(?:\s*(FLAC|ALAC))?",
    re.IGNORECASE | re.DOTALL,
)
_QUALITY_LOSSY_RE = re.compile(
    r"(?:BITRATE|QUALITY)\s*[➺→:\-]+\s*.*\b(AAC|MP3|OPUS|OGG|WMA)\b",
    re.IGNORECASE,
)
_QUALITY_PAIR_RE = re.compile(
    r"(\d+)\s*-?\s*bit\s*[-/\s]+\s*(\d+(?:\.\d+)?)\s*kHz",
    re.IGNORECASE | re.DOTALL,
)

_CAPTION_SONG_RE = re.compile(r"^\s*(?:SONG|Track)\s*[➺→:\-]+\s*(.+?)\s*$", re.IGNORECASE | re.MULTILINE)
_CAPTION_ARTIST_RE = re.compile(r"^\s*ARTIST\s*[➺→:\-]+\s*(.+?)\s*$", re.IGNORECASE | re.MULTILINE)
_CAPTION_ALBUM_ARROW_RE = re.compile(r"^\s*ALBUM\s*[➺→:\-]+\s*(.+?)\s*$", re.IGNORECASE | re.MULTILINE)
_CAPTION_ALBUM_COLON_RE = re.compile(
    r"^\s*Album\s*:\s*(.+?)(?:\s*\[\d{4}\])?(?:\s+by\s+(.+?))?\s*$",
    re.IGNORECASE | re.MULTILINE,
)
_CAPTION_DURATION_RE = re.compile(
    r"^\s*DURATION\s*[➺→:\-]+\s*(\d+(?::\d{2}){1,2})\s*$",
    re.IGNORECASE | re.MULTILINE,
)
_INLINE_DURATION_RE = re.compile(r"\b(\d{1,2}):(\d{2})\b")

_IGNORED_EXTS = {
    ".zip", ".rar", ".7z", ".tar", ".gz", ".jpg", ".jpeg", ".png", ".webp",
    ".gif", ".txt", ".lrc", ".nfo", ".pdf", ".cue", ".log", ".json",
}
_FLAC_EXTS = {".flac"}
_ALAC_EXTS = {".m4a", ".alac"}
_LOSSY_AUDIO_EXTS = {".mp3", ".aac", ".opus", ".ogg", ".wma"}
_FLAC_MIMES = {"audio/flac", "audio/x-flac"}
_ALAC_MIMES = {"audio/mp4", "audio/x-m4a", "audio/alac", "audio/m4a"}
_ANY_AUDIO_MIMES = _FLAC_MIMES | _ALAC_MIMES | {"audio/mpeg", "audio/ogg", "audio/opus", "audio/aac", "audio/wav", "audio/x-wav"}

_NON_TRACK_WORDS = ("album", "artist", "playlist", "music video")
_NON_ALBUM_WORDS = ("track", "song", "artist", "playlist", "music video")
_UNWANTED_CANDIDATE_WORDS = (
    "cover",
    "karaoke",
    "music box",
    "8-bit",
    "lullaby",
    "tribute",
    "originally performed",
    "in the style of",
    "made famous by",
    "piano version",
    "instrumental",
    "slowed",
    "reverb",
    "remix",
    "mixed",
    "live",
    "acoustic",
    "sped up",
    "nightcore",
)
_UNWANTED_ALBUM_WORDS = (
    "instrumental",
    "instrumentals",
    "karaoke",
    "music box",
    "8-bit",
    "lullaby",
    "tribute",
    "cover",
    "covers",
    "piano version",
    "slowed",
    "sped up",
    "reverb",
    "nightcore",
    "chopped",
    "slopped",
    "screwed",
)
_ALBUM_PREFIX_RE = re.compile(r"^album\s*(?:[-–—:]\s*|\s+)(.+)$", re.IGNORECASE)
_DISCOGRAPHY_PREFIX_RE = re.compile(r"^(?:artist|discography)\s*(?:[-–—:]\s*|\s+)(.+)$", re.IGNORECASE)
_ALBUM_BY_RE = re.compile(r"^(.+?)\s+\bby\b\s+(.+)$", re.IGNORECASE)
_EXPLICIT_TAG_RE = re.compile(r"\s*\[(?:e|m|explicit|clean)\]\s*", re.IGNORECASE)
_ALBUM_EDITION_BRACKET_RE = re.compile(
    r"[\(\[\{（【]\s*(?:[^)\]\}）】]*\b(?:edition|version|deluxe|expanded|complete|anniversary|bonus|remaster(?:ed)?|explicit|clean|apple\s+music|standard|special)\b[^)\]\}）】]*)\s*[\)\]\}）】]",
    re.IGNORECASE,
)
_TRACK_COUNT_RE = re.compile(r"\b(\d+)\s+tracks?\b", re.IGNORECASE)

_BOT_ERROR_PHRASES = (
    "no results",
    "no tracks found",
    "nothing found",
    "not found",
    "no track",
    "failed to download",
    "download failed",
    "search failed",
    "error occurred",
    "an error",
    "unavailable",
    "cancelled",
    "canceled",
    "timeout",
    "timed out",
    "invalid link",
    "invalid url",
    "unsupported link",
    "unsupported url",
    "could not find",
    "couldn't find",
    "try again later",
    "try again in",
    "rate limit",
    "too many downloads",
    "too many requests",
    "access denied",
    "premium only",
    "downloader error",
    "error detected",
    "failed to get",
    "not available in",
    "no playable stream",
    "invalid song url",
    "unable to resolve",
    "concurrent request limit",
)
_BOT_ACTIVE_MARKERS = (
    "status:",
    "progress:",
    "downloading",
    "processing",
    "uploading",
    "added to queue",
    "zipping",
    "searching for",
    "total tracks:",  # the summary of an album or playlist, which may say a song is unavailable
)


@dataclass(frozen=True)
class AudioQuality:
    format: str  # "flac", "alac", "lossy", "wav", etc.
    bit_depth: int
    sample_rate: float  # kHz, e.g., 44.1, 48.0, 96.0, 192.0

    @property
    def rank(self) -> tuple[int, float]:
        return (self.bit_depth, self.sample_rate)

    def label(self) -> str:
        sr = f"{self.sample_rate:g}"
        return f"{self.bit_depth}-bit / {sr} kHz {self.format.upper()}"


@dataclass
class ParsedTrack:
    title: str
    artist: str
    album: str
    norm_title: str
    norm_artist: str
    version_tag: str
    duration: int
    format: str
    bit_depth: int
    sample_rate: float
    file_size: int
    file_name: str
    source_bot: str
    caption: str

    @property
    def quality_rank(self) -> tuple[int, float]:
        return (self.bit_depth, self.sample_rate)


@dataclass(frozen=True)
class ParsedRequest:
    kind: str  # "song", "tidal_url", "qobuz_url", "apple_url"
    query: str
    title: str = ""
    artists: str = ""
    album: str = ""
    duration: int = 0
    is_album: bool = False
    dedupe_key: str = ""


@lru_cache(maxsize=4096)
def nfkc(text: str | None) -> str:
    """Normalize stylized Unicode fonts (some bots write their captions in them) to standard form."""
    if not text:
        return ""
    return unicodedata.normalize("NFKC", _INVISIBLE_RE.sub("", text))


# Byte-order marks, zero-width spaces and direction marks. Joiners stay: Indic and Persian words need them.
_INVISIBLE_RE = re.compile("[\ufeff\u200b\u200e\u200f\u2060\u202a-\u202e\u2066-\u2069]")


def clean_text(value: Any, limit: int = 300) -> str:
    """Text from outside, made safe to store: one line, no invisible or broken characters, not endless."""
    if not isinstance(value, (str, int, float)) or isinstance(value, bool):
        return ""
    text = _INVISIBLE_RE.sub("", str(value)[: limit * 4])
    text = text.encode("utf-8", "ignore").decode("utf-8").replace("\x00", "")
    return " ".join(text.split())[:limit].strip()


@lru_cache(maxsize=4096)
def _strip_punctuation_keep_scripts(text: str) -> str:
    """Keep letters, digits, combining marks (Indic/Arabic/Kana), and spaces."""
    out: list[str] = []
    for ch in text:
        cat = unicodedata.category(ch)
        if cat[0] in ("L", "N", "M"):
            out.append(ch)
        else:
            out.append(" ")
    return _WS_RE.sub(" ", "".join(out)).strip()


def _canonical_version_token(raw: str) -> str:
    low = _WS_RE.sub(" ", raw.lower().strip()).replace("lo-fi", "lofi")
    if low == "a cappella":
        return "acapella"
    if low == "sessions":
        return "session"
    if low == "extended version":
        return "extended"
    return low


@lru_cache(maxsize=4096)
def extract_version_tag(title: str | None) -> str:
    """Extract canonical arrangement tags (live, acoustic, remix, etc.) so variants stay distinct."""
    if not title:
        return ""
    text = nfkc(title)
    found: set[str] = set()

    for match in _ANY_BRACKET_RE.finditer(text):
        inner = match.group(1)
        for vmatch in _VERSION_TOKEN_RE.finditer(inner):
            found.add(_canonical_version_token(vmatch.group(1)))

    dash = _TRAILING_DASH_RE.search(text)
    if dash:
        tail = dash.group(1)
        for vmatch in _VERSION_TOKEN_RE.finditer(tail):
            found.add(_canonical_version_token(vmatch.group(1)))

    return "+".join(sorted(found))


# Words that only ever describe an upload, never the song itself.
_CLUTTER_CORE = {
    "official", "video", "audio", "lyric", "lyrics", "letra", "visualizer", "visualiser",
    "mv", "m/v", "hd", "hq", "uhd", "4k", "8k", "1080p", "720p",
}
_CLUTTER_FILLER = {
    "music", "full", "song", "with", "color", "colour", "coded", "han", "rom", "eng", "kan",
    "sub", "subs", "english", "clip", "performance", "remaster", "remastered", "and", "the", "in",
}
_CLUTTER_TOKEN_RE = re.compile(r"m/v|[^\s/|,&+·•:]+", re.IGNORECASE)
_TRAILING_CLUTTER_RE = re.compile(
    r"\s+(?:official\s+(?:(?:music|lyric|lyrics|hd|4k)\s+)?(?:video|audio|mv|m/v|visuali[sz]er)"
    r"|(?:music|lyric|lyrics)\s+video|with\s+lyrics|m/?v)\s*$",
    re.IGNORECASE,
)
_SEGMENT_SPLIT_RE = re.compile(r"\s+[-–—|]+\s+")


def _is_clutter(text: str) -> bool:
    tokens = [t.strip("'\"“”().").lower() for t in _CLUTTER_TOKEN_RE.findall(text or "")]
    tokens = [t for t in tokens if t]
    if not any(t in _CLUTTER_CORE for t in tokens):
        return False
    return all(t in _CLUTTER_CORE or t in _CLUTTER_FILLER or re.fullmatch(r"\d{4}", t) for t in tokens)


@lru_cache(maxsize=4096)
def strip_title_clutter(title: str | None) -> str:
    """Drop upload wording such as '(Official Video)', '| Lyrics' or a trailing 'MV'. Never returns ''."""
    original = nfkc(title or "").strip()
    text = _ANY_BRACKET_RE.sub(lambda m: " " if _is_clutter(m.group(1)) else m.group(0), original)
    while True:
        parts = list(_SEGMENT_SPLIT_RE.finditer(text))
        if parts and _is_clutter(text[parts[-1].end():]):
            text = text[: parts[-1].start()]
            continue
        shorter = _TRAILING_CLUTTER_RE.sub("", text)
        if shorter == text or not shorter.strip():
            break
        text = shorter
    text = _WS_RE.sub(" ", text).strip()
    return text or original


@lru_cache(maxsize=4096)
def has_foreign_script(text: str | None) -> bool:
    """True when text has a letter from a non-Latin script (accented Latin such as 'é' doesn't count)."""
    return any(
        ch.isalpha() and not unicodedata.name(ch, "LATIN").startswith("LATIN") for ch in (text or "")
    )


def has_latin_letters(text: str | None) -> bool:
    return bool(re.search(r"[a-zA-Z]", text or ""))


_BILINGUAL_SPLIT_RE = re.compile(r"\s+[-–—/|]\s+")
_DASH_SUBTITLE_RE = re.compile(r"^[^-–—~〜]+[-–—~〜]$")
_NOT_A_TRANSLATION_RE = re.compile(
    r"\b(?:ver|version|edit|mix|size|inst|vocal|movie|album|single|full|short|original|remaster(?:ed)?"
    r"|english|japanese|korean|chinese|mandarin|cantonese|take|recording|session|reprise|interlude"
    r"|intro|outro|theme|opening|ending|part|pt|vol)\b|\d",
    re.IGNORECASE,
)
_FEAT_RE = re.compile(r"^\s*(?:feat|ft|with|from|prod)\b", re.IGNORECASE)


def split_bilingual_title_variants(title: str) -> list[str]:
    """Return the full title plus each language half of a bilingual one."""
    return list(_split_bilingual_title(title))


@lru_cache(maxsize=4096)
def _split_bilingual_title(title: str) -> list[str]:
    """Return [full title] plus each language half of titles like '革命道中 - On The Way' or '썸 (Some)'."""
    cleaned = strip_title_clutter(title)
    if not cleaned:
        return []
    variants = [cleaned]

    def _add(parts: list[str]) -> bool:
        parts = [p.strip() for p in parts if p and p.strip()]
        latin = [p for p in parts if has_latin_letters(p) and not has_foreign_script(p)]
        foreign = [p for p in parts if has_foreign_script(p)]
        if not latin or not foreign:
            return False
        for part in parts:
            if part not in variants:
                variants.append(part)
        return True

    parts = _BILINGUAL_SPLIT_RE.split(cleaned)
    if len(parts) >= 2:
        # A trailing '- xxx -' marks a different version in Japanese titles, not a translation.
        if not _DASH_SUBTITLE_RE.match(parts[-1].strip()):
            _add(parts)
        return variants
    m = _ANY_BRACKET_RE.search(cleaned)
    if m:
        inner = m.group(1).strip()
        if not (
            _FEAT_RE.match(inner) or _VERSION_TOKEN_RE.search(inner) or _NOT_A_TRANSLATION_RE.search(inner)
        ):
            rest = f"{cleaned[:m.start()]} {cleaned[m.end():]}"
            _add([_WS_RE.sub(" ", rest), inner])
    return variants


@lru_cache(maxsize=8192)
def title_names(title: str) -> frozenset[tuple[str, str]]:
    """Every (normalized title, version tag) a song can be found under in the Archive."""
    tag = extract_version_tag(title)
    return frozenset((norm, tag) for v in _split_bilingual_title(title) if (norm := normalize_title(v)))


def split_uploader_title(title: str, artists: str = "") -> tuple[str, str] | None:
    """Read 'Artist - Song' out of a video title whose artist field is only the uploader."""
    text = strip_title_clutter(title)
    m = re.search(r"\s+[-–—]\s+", text)
    if not m:
        return None
    left, right = text[: m.start()].strip(), text[m.end():].strip()
    if not left or not right or has_foreign_script(left) != has_foreign_script(right):
        return None
    if not normalize_title(right) or not normalize_artist(left):
        return None
    if normalize_title(right) == normalize_title(title) and normalize_artist(left) == normalize_artist(artists):
        return None
    return right, left


def without_guest(title: str) -> str:
    """'Despacito ft. Daddy Yankee' -> 'Despacito'. Stores name the guest in brackets or as an artist."""
    text = re.sub(r"(?<=\S)\s+(?:feat|ft|featuring)\b\.?\s+(?!of\b)[^\(\[]+", " ", title, flags=re.IGNORECASE)
    return text.strip() or title


def clean_artist_credit(artists: str | None) -> str:
    """Drop YouTube channel suffixes such as ' - Topic' and 'VEVO'."""
    text = (artists or "").strip()
    cleaned = re.sub(r"(?:\s*[-–—]\s*|\s+)topic$|vevo$", "", text, flags=re.IGNORECASE).strip()
    return cleaned or text


@lru_cache(maxsize=4096)
def normalize_title(title: str | None) -> str:
    """Normalize a song title while preserving non-Latin scripts."""
    if not title:
        return ""
    text = strip_title_clutter(title).lower()
    text = _NOISE_BRACKET_RE.sub(" ", text)

    # Remove bracketed segments that contain version tags already captured by extract_version_tag.
    def _drop_version_bracket(match: re.Match[str]) -> str:
        inner = match.group(1)
        if _VERSION_TOKEN_RE.search(inner):
            cleaned = _VERSION_TOKEN_RE.sub(" ", inner)
            cleaned = _strip_punctuation_keep_scripts(cleaned)
            return " " if not cleaned or cleaned in {"version", "mix", "edit", "ver", "take"} else f" {cleaned} "
        return match.group(0)

    text = _ANY_BRACKET_RE.sub(_drop_version_bracket, text)

    dash = _TRAILING_DASH_RE.search(text)
    if dash and _VERSION_TOKEN_RE.search(dash.group(1)):
        cleaned_tail = _VERSION_TOKEN_RE.sub(" ", dash.group(1))
        cleaned_tail = _strip_punctuation_keep_scripts(cleaned_tail)
        if not cleaned_tail or cleaned_tail in {"version", "mix", "edit", "ver", "take"}:
            text = text[: dash.start()]

    return _strip_punctuation_keep_scripts(text)


@lru_cache(maxsize=4096)
def normalize_artist(artist: str | None) -> str:
    if not artist:
        return ""
    text = nfkc(artist).lower().strip()
    if text in {"unknown", "unknown artist", "various", "various artists", "va"}:
        return ""
    return _strip_punctuation_keep_scripts(text)


_STORE_LINE_RE = re.compile(r"\bplatform\b\W*(\w[\w ]*)", re.IGNORECASE)


def names_a_store(artist: str | None, caption: str | None) -> bool:
    """Does the file name the store it is from ('Tidal') where the artist belongs?"""
    store = _STORE_LINE_RE.search(nfkc(caption))
    return store is not None and bool(artist) and normalize_artist(artist) == normalize_artist(store[1])


def _is_cjk(token: str) -> bool:
    for ch in token:
        cp = ord(ch)
        if (
            0x3040 <= cp <= 0x30FF
            or 0x4E00 <= cp <= 0x9FFF
            or 0xAC00 <= cp <= 0xD7AF
        ):
            return True
    return False


@lru_cache(maxsize=4096)
def artist_tokens(artist: str | None) -> frozenset[str]:
    norm = nfkc(artist).lower().strip()
    if not norm or norm in {"unknown", "unknown artist", "various", "various artists", "va"}:
        return frozenset()
    tokens: set[str] = set()
    for part in _ARTIST_SPLIT_RE.split(norm):
        cleaned = _strip_punctuation_keep_scripts(part)
        if cleaned and (len(cleaned) >= 2 or _is_cjk(cleaned)):
            tokens.add(cleaned)
    return frozenset(tokens)


def artists_match(artist_a: str | None, artist_b: str | None) -> bool:
    na = normalize_artist(artist_a)
    nb = normalize_artist(artist_b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    ta = artist_tokens(artist_a)
    tb = artist_tokens(artist_b)
    if ta and tb and (ta & tb):
        return True
    # Substring containment for single-artist credit vs "Primary Feat Guest".
    if len(na) >= 3 and na in nb:
        return True
    if len(nb) >= 3 and nb in na:
        return True
    # Word-level overlap fallback (skipping tiny articles).
    wa = {w for w in na.split() if len(w) >= 2 or _is_cjk(w)}
    wb = {w for w in nb.split() if len(w) >= 2 or _is_cjk(w)}
    # One shared word is not enough: 'One Direction' and 'One Dayline' are different bands.
    return bool(wa and wb) and len(wa & wb) >= 0.6 * min(len(wa), len(wb))


def title_alone_matches(query: str | None, title: str | None, artist: str | None = "") -> bool:
    """Whether a song fits a request that names no artist: the same title, or exactly 'title artist'."""
    plain = _ANY_BRACKET_RE.sub(" ", nfkc(query))
    asked = {normalize_title(query), normalize_title(plain)} - {""}
    name = normalize_title(title)
    if not name or not asked:
        return False
    if name in asked:
        return True
    title_words, artist_words = set(name.split()), set(normalize_artist(artist).split())
    return any(
        title_words <= words and words <= title_words | artist_words and words & artist_words
        for words in (set(a.split()) for a in asked)
    )


def artist_credited(artist_a: str | None, artist_b: str | None) -> bool:
    """True when both credits share a whole artist name, not just a word or part of one."""
    return bool(_credited_names(artist_a) & _credited_names(artist_b))


def names_artist(credit: str | None, artist: str | None) -> bool:
    """Whether a store's credit is for this very artist: 'The Neighbourhood Watch' isn't The Neighbourhood.

    Accents, 'and' for '&', and a second spelling in brackets make no difference.
    """
    def plain(text: str | None) -> str:
        letters = "".join(c for c in unicodedata.normalize("NFD", nfkc(text)) if unicodedata.category(c) != "Mn")
        return re.sub(r"\s*(?:&|\+|\band\b)\s*", " & ", letters, flags=re.IGNORECASE)

    def spellings(text: str) -> list[str]:
        return [text, *re.findall(r"[(\[]([^)\]]+)[)\]]", text)]

    return any(artist_credited(a, b) for a in spellings(plain(credit)) for b in spellings(plain(artist)))


@lru_cache(maxsize=4096)
def _credited_names(credit: str | None) -> frozenset[str]:
    plain = _ANY_BRACKET_RE.sub(" ", nfkc(credit or ""))
    whole = [normalize_artist(plain), normalize_artist(credit)]
    parts = [normalize_artist(p) for p in _ARTIST_SPLIT_RE.split(plain)]
    return frozenset(re.sub(r"^the ", "", n) for n in (*whole, *parts) if n)


def make_dedupe_key(title: str, artist: str = "", version_tag: str | None = None) -> str:
    vt = extract_version_tag(title) if version_tag is None else version_tag
    nt = normalize_title(title)
    na = normalize_artist(artist)
    return f"song:{nt}|{na}|{vt}"


_BRACKETS_RE = re.compile(r"[(\[{「『【〈《〔][^)\]}」』】〉》〕]*[)\]}」』】〉》〕]")
_GUESTS_RE = re.compile(r"\b(?:feat|ft|featuring)\b.*", re.DOTALL)
_MAYBE_SIGN_RE = re.compile(r"\S[^\w\s.·~〜'’‘`´ʼ]\S|_")  # rules most names out at once
_SIGN_IN_WORD_RE = re.compile(r"(?<=[^\W_])(?:[^\w\s.·~〜'’‘`´ʼ]|_)+(?=[^\W_])")


def searched_differently(title: str, artists: str = "") -> bool:
    """Whether BitChord looks for a song by a word that Telegram doesn't have.

    BitChord leaves signs inside of words out and searches for 'fen' and 'pnk'. To Telegram 'FE!N' is the two
    words 'fe' and 'n'. Apostrophes are no trouble: both make 'dont' of 'Don't'.
    """
    if not _MAYBE_SIGN_RE.search(f"{title} {artists}"):
        return False
    plain = _GUESTS_RE.sub("", _BRACKETS_RE.sub(" ", nfkc(title).lower()))
    for text in (plain, limit_artists_for_query(artists, 1)):
        letters = "".join(c for c in unicodedata.normalize("NFKC", text) if unicodedata.category(c)[0] != "M")
        if _SIGN_IN_WORD_RE.search(letters):
            return True
    return False


def make_album_dedupe_key(album: str, artist: str = "") -> str:
    core = _normalize_album_compare(album, strip_editions=True) or normalize_title(album)
    na = normalize_artist(artist)
    return f"album:{core}|{na}"


def same_length(wanted: int, found: int) -> bool:
    """Whether BitChord plays a file of this length for that song: it takes up to 10 seconds more or less.

    'Mann Mera' lasts 3:20 in the film and 3:48 as the original. An unknown length rules nothing out.
    """
    return not (wanted and found) or abs(int(wanted) - int(found)) <= 10


def tracks_match_for_dedupe(
    norm_title_a: str,
    norm_artist_a: str,
    version_tag_a: str,
    duration_a: int,
    norm_title_b: str,
    norm_artist_b: str,
    version_tag_b: str,
    duration_b: int,
    duration_tolerance: int = 3,
) -> bool:
    if not norm_title_a or not norm_title_b:
        return False
    if norm_title_a != norm_title_b:
        return False
    if (version_tag_a or "") != (version_tag_b or ""):
        return False
    if duration_a > 0 and duration_b > 0 and abs(duration_a - duration_b) > duration_tolerance:
        return False
    if norm_artist_a and norm_artist_b:
        return artists_match(norm_artist_a, norm_artist_b)
    # If one side lacks an artist tag, require matching duration within tolerance.
    if duration_a > 0 and duration_b > 0:
        return abs(duration_a - duration_b) <= duration_tolerance
    return True


def _parse_clock_duration(text: str) -> int:
    parts = text.strip().split(":")
    try:
        nums = [int(p) for p in parts]
    except ValueError:
        return 0
    if len(nums) == 2:
        return nums[0] * 60 + nums[1]
    if len(nums) == 3:
        return nums[0] * 3600 + nums[1] * 60 + nums[2]
    return 0


def listed_qualities(caption: str | None) -> list[AudioQuality]:
    """The qualities in the header of an album or playlist that names several: 'Quality: 24bit-96kHz FLAC | 16bit-…'."""
    line = _SEVERAL_QUALITIES_RE.search(nfkc(caption))
    found = _LISTED_QUALITY_RE.findall(line.group(1)) if line else []
    return [AudioQuality(format=f.lower(), bit_depth=int(b), sample_rate=float(r)) for b, r, f in found]


def read_flac_quality(head: bytes) -> tuple[int, float] | None:
    """Bit depth and sample rate (kHz) as a FLAC file states them in its first 26 bytes."""
    if len(head) < 26 or head[:4] != b"fLaC" or head[4] & 127:
        return None
    numbers = int.from_bytes(head[18:26], "big")  # 20 bits rate, 3 channels, 5 depth, 36 samples
    rate = numbers >> 44
    return ((numbers >> 36 & 31) + 1, rate / 1000) if rate else None


def parse_caption_quality(caption: str | None) -> AudioQuality | None:
    """Extract lossless format, bit depth, and sample rate (kHz) from NFKC-normalized caption."""
    if not caption:
        return None
    text = nfkc(caption)

    # 0. Several qualities, and nobody says which song has which: promise no more than the least of them.
    several = listed_qualities(text)
    if several and all(q.format == "flac" for q in several):
        return min(several, key=lambda q: (q.bit_depth, q.sample_rate))

    # 1. The Apple Music bot / the lossless bot format: "Quality: 24bit-96kHz ALAC"
    m = _QUALITY_COLON_RE.search(text)
    if m:
        return AudioQuality(
            format=m.group(3).lower(),
            bit_depth=int(m.group(1)),
            sample_rate=float(m.group(2)),
        )

    # 2. The backup bot format (handles line wrap): "FLAC 16-bit / 44.1\nkHz"
    m = _QUALITY_FMT_FIRST_RE.search(text)
    if m:
        return AudioQuality(
            format=m.group(1).lower(),
            bit_depth=int(m.group(2)),
            sample_rate=float(m.group(3)),
        )

    # 3. Generic BITRATE / QUALITY label line
    m = _QUALITY_LABEL_RE.search(text)
    if m:
        fmt = (m.group(1) or m.group(4) or "flac").lower()
        return AudioQuality(
            format=fmt,
            bit_depth=int(m.group(2)),
            sample_rate=float(m.group(3)),
        )

    return None


def parse_caption_metadata(caption: str | None) -> dict[str, Any]:
    """Extract title, artist, album, duration (seconds) from bot captions after NFKC normalization."""
    result: dict[str, Any] = {"title": "", "artist": "", "album": "", "duration": 0}
    if not caption:
        return result
    text = nfkc(caption)

    if m := _CAPTION_SONG_RE.search(text):
        result["title"] = m.group(1).strip()

    if m := _CAPTION_ARTIST_RE.search(text):
        result["artist"] = m.group(1).strip()

    if m := _CAPTION_ALBUM_ARROW_RE.search(text):
        result["album"] = m.group(1).strip()
    elif m := _CAPTION_ALBUM_COLON_RE.search(text):
        result["album"] = m.group(1).strip()
        if not result["artist"] and m.group(2):
            result["artist"] = m.group(2).strip()

    if m := _CAPTION_DURATION_RE.search(text):
        result["duration"] = _parse_clock_duration(m.group(1))

    return result


def _file_extension(file_name: str) -> str:
    lower = (file_name or "").strip().lower()
    dot = lower.rfind(".")
    return lower[dot:] if dot >= 0 else ""


def _split_filename_meta(file_name: str) -> tuple[str, str]:
    stem = (file_name or "").strip()
    if "." in stem:
        stem = stem.rsplit(".", 1)[0]
    stem = re.sub(r"^\d{1,3}[\s.\-_]+", "", stem).strip()
    for sep in (" - ", " – ", " — "):
        if sep in stem:
            left, right = stem.split(sep, 1)
            return right.strip(), left.strip()
    return stem, ""


def is_audio_file(file_name: str = "", mime_type: str = "") -> bool:
    """True if the file looks like an audio track (excludes .lrc, .zip, images, etc.)."""
    ext = _file_extension(file_name)
    mime = (mime_type or "").lower().strip()
    if ext in _IGNORED_EXTS:
        return False
    return (
        ext in _FLAC_EXTS
        or ext in _ALAC_EXTS
        or ext in _LOSSY_AUDIO_EXTS
        or ext == ".wav"
        or mime.startswith("audio/")
    )


def evaluate_bot_audio(
    bot_kind: str,
    file_name: str = "",
    mime_type: str = "",
    caption: str = "",
    audio_title: str = "",
    audio_performer: str = "",
    audio_duration: int = 0,
    file_size: int = 0,
) -> tuple[bool, str, ParsedTrack | None]:
    """Apply strict lossless quality filtering (>=16-bit) and return ParsedTrack when accepted."""
    ext = _file_extension(file_name)
    mime = (mime_type or "").lower().strip()

    if ext in _IGNORED_EXTS:
        return False, f"ignored non-audio file ({ext})", None

    is_flac = ext in _FLAC_EXTS or mime in _FLAC_MIMES
    is_alac_container = ext in _ALAC_EXTS or mime in _ALAC_MIMES
    quality = parse_caption_quality(caption)
    norm_caption = nfkc(caption)

    if bot_kind in {"backup", "lossless"}:
        if is_flac:
            if quality is not None:
                if quality.bit_depth < 16:
                    return False, f"rejected sub-16-bit FLAC ({quality.bit_depth}-bit)", None
                bit_depth, sample_rate = quality.bit_depth, quality.sample_rate
            else:
                bit_depth, sample_rate = 16, 44.1
            fmt = "flac"
        elif is_alac_container:
            if quality is None or quality.format != "alac":
                return False, f"rejected non-ALAC/lossy file ({ext or mime or 'unknown'}) from {bot_kind}", None
            if quality.bit_depth < 16:
                return False, f"rejected sub-16-bit ALAC ({quality.bit_depth}-bit)", None
            fmt = "alac"
            bit_depth, sample_rate = quality.bit_depth, quality.sample_rate
        else:
            return False, f"rejected non-lossless file ({ext or mime or 'unknown'}) from {bot_kind}", None

    elif bot_kind == "alac":
        if not is_alac_container:
            return False, f"rejected non-ALAC/M4A file ({ext or mime or 'unknown'}) from alac", None
        if quality is None or quality.format != "alac":
            return False, "rejected non-ALAC or missing ALAC quality caption from alac", None
        if quality.bit_depth < 16:
            return False, f"rejected sub-16-bit ALAC ({quality.bit_depth}-bit)", None
        fmt = "alac"
        bit_depth, sample_rate = quality.bit_depth, quality.sample_rate

    elif bot_kind == "archive_scan":
        if not (is_flac or is_alac_container or ext in _LOSSY_AUDIO_EXTS or mime in _ANY_AUDIO_MIMES):
            return False, f"not an audio file ({ext or mime or 'unknown'})", None
        if is_flac:
            fmt = "flac"
            bit_depth = quality.bit_depth if quality else 16
            sample_rate = quality.sample_rate if quality else 44.1
        elif quality is not None and quality.format in {"alac", "flac"}:
            fmt = quality.format
            bit_depth = quality.bit_depth
            sample_rate = quality.sample_rate
        elif is_alac_container and _QUALITY_LOSSY_RE.search(norm_caption):
            fmt = "aac"
            bit_depth, sample_rate = 0, 0.0
        elif ext in _LOSSY_AUDIO_EXTS:
            fmt = ext.lstrip(".")
            bit_depth, sample_rate = 0, 0.0
        else:
            fmt = ext.lstrip(".") or "audio"
            bit_depth, sample_rate = 0, 0.0
    else:
        return False, f"unknown bot kind: {bot_kind}", None

    cap_meta = parse_caption_metadata(caption)
    fn_title, fn_artist = _split_filename_meta(file_name)

    title = (audio_title or "").strip() or cap_meta["title"] or fn_title or "Unknown Title"
    artist = (audio_performer or "").strip() or cap_meta["artist"] or fn_artist
    album = cap_meta["album"]
    duration = int(audio_duration or 0) or int(cap_meta["duration"] or 0)

    version_tag = extract_version_tag(title)
    norm_title = normalize_title(title)
    norm_artist = normalize_artist(artist)

    track = ParsedTrack(
        title=title,
        artist=artist,
        album=album,
        norm_title=norm_title,
        norm_artist=norm_artist,
        version_tag=version_tag,
        duration=duration,
        format=fmt,
        bit_depth=bit_depth,
        sample_rate=sample_rate,
        file_size=int(file_size or 0),
        file_name=file_name or "",
        source_bot=bot_kind,
        caption=caption or "",
    )
    return True, "accepted", track


def classify_url(url: str) -> tuple[str | None, bool]:
    """Return (kind, is_album) for Tidal, Qobuz, Apple Music, or Spotify/Apple/YTM playlist URLs."""
    low = url.lower()
    if ("open.spotify.com/" in low or "play.spotify.com/" in low) and "/playlist/" in low:
        return "playlist_url", False
    if "music.apple.com/" in low and "/playlist/" in low:
        return "playlist_url", False
    if ("music.youtube.com/playlist" in low or "youtube.com/playlist" in low) and "list=" in low:
        return "playlist_url", False
    if "spotify.com/" in low and ("/track/" in low or "/album/" in low):
        return "shared_link", "/album/" in low
    if youtube_video_id(url):
        return "shared_link", False
    if "tidal.com/" in low:
        if "/artist/" in low and "/album/" not in low and "/track/" not in low:
            return "discography", True
        return "tidal_url", "/album/" in low and "/track/" not in low
    if "qobuz.com/" in low:
        return "qobuz_url", "/album/" in low and "/track/" not in low
    if "music.apple.com/" in low:
        return "apple_url", "/album/" in low and "i=" not in low
    return None, False


def limit_artists_for_query(artists: str | None, max_artists: int = 2) -> str:
    """Keep at most ``max_artists`` credited artists in search queries so multi-composer tracks match cleanly."""
    clean = nfkc(artists or "").strip()
    if not clean:
        return ""
    cap = max(1, int(max_artists or 2))
    parts = [p.strip() for p in _ARTIST_SPLIT_RE.split(clean) if p and p.strip()]
    if not parts:
        return clean
    unique: list[str] = []
    seen: set[str] = set()
    for p in parts:
        k = p.lower()
        if k not in seen:
            seen.add(k)
            unique.append(p)
        if len(unique) >= cap:
            break
    return ", ".join(unique)


def _split_song_line(line: str) -> tuple[str, str]:
    for sep in (" - ", " – ", " — "):
        if sep in line:
            left, right = line.split(sep, 1)
            return left.strip(), right.strip()
    return line.strip(), ""


def _parse_album_prefix(line: str) -> tuple[str, str] | None:
    """Detect 'Album-<name>' / 'Album - <name>' / 'Album: <name>' / 'Album <name>' prefix."""
    m = _ALBUM_PREFIX_RE.match(line.strip())
    if not m:
        return None
    rest = m.group(1).strip()
    if not rest:
        return None
    album_title, artists = _split_song_line(rest)
    if not artists:
        by_m = _ALBUM_BY_RE.match(rest)
        if by_m:
            album_title, artists = by_m.group(1).strip(), by_m.group(2).strip()
    return album_title, artists


def _parse_discography_prefix(line: str) -> str | None:
    """Detect 'Artist-<name>' / 'Artist: <name>' / 'Discography-<name>' / 'Discography: <name>'."""
    m = _DISCOGRAPHY_PREFIX_RE.match(line.strip())
    if not m:
        return None
    rest = m.group(1).strip()
    return rest or None


def parse_request_text(text: str | None) -> list[ParsedRequest]:
    """Parse album/discography prefixes, plain song+artist text, or supported music/playlist URLs."""
    if not text:
        return []
    text = text.encode("utf-8", "ignore").decode("utf-8")
    requests: list[ParsedRequest] = []
    seen_keys: set[str] = set()

    # Extract direct music URLs first.
    for match in _URL_RE.finditer(text):
        url = match.group(1).rstrip(_TRAILING_PUNCT)
        kind, is_album = classify_url(url)
        if not kind:
            continue
        key = f"url:{url.lower()}"
        if key not in seen_keys:
            seen_keys.add(key)
            requests.append(
                ParsedRequest(
                    kind=kind,
                    query=url,
                    is_album=is_album,
                    dedupe_key=key,
                )
            )

    if requests:
        return requests

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("/"):
            continue
        if link := re.search(r"https?://\S+", line):
            # Searching for the text of a link would find some random song.
            line = re.sub(r"https?://\S+", " ", line).strip(" -–—|")
            if not line:
                requests.append(ParsedRequest(kind="unsupported", query=link.group(0)))
                continue
        disco_artist = _parse_discography_prefix(line)
        if disco_artist is not None:
            dedupe_key = f"discography:{normalize_artist(disco_artist) or disco_artist.lower()}"
            if dedupe_key not in seen_keys:
                seen_keys.add(dedupe_key)
                requests.append(
                    ParsedRequest(
                        kind="discography",
                        query=disco_artist,
                        artists=disco_artist,
                        is_album=True,
                        dedupe_key=dedupe_key,
                    )
                )
            continue
        album_parsed = _parse_album_prefix(line)
        if album_parsed is not None:
            album_title, artists = album_parsed
            query = f"{album_title} {artists}".strip() if artists else album_title
            dedupe_key = f"album:{normalize_title(album_title)}|{normalize_artist(artists)}"
            if dedupe_key not in seen_keys:
                seen_keys.add(dedupe_key)
                requests.append(
                    ParsedRequest(
                        kind="alac_album",
                        query=query,
                        title=album_title,
                        artists=artists,
                        album=album_title,
                        is_album=True,
                        dedupe_key=dedupe_key,
                    )
                )
            continue
        title, artists = _split_song_line(line)
        query = f"{title} {artists}".strip() if artists else title
        dedupe_key = make_dedupe_key(title, artists)
        if dedupe_key not in seen_keys:
            seen_keys.add(dedupe_key)
            requests.append(
                ParsedRequest(
                    kind="song",
                    query=query,
                    title=title,
                    artists=artists,
                    dedupe_key=dedupe_key,
                )
            )
    return requests


def _extract_callback_bytes(btn_type: Any) -> bytes | None:
    data = getattr(btn_type, "data", None)
    if isinstance(data, (bytes, bytearray)) and data:
        return bytes(data)
    return None


def _render_rich_text(
    rt: Any,
    buttons_out: list[tuple[str, bytes | None]] | None = None,
) -> str:
    """Recursively render Telethon TypeRichText into plain text, collecting any inline TextButton."""
    if rt is None:
        return ""
    cls_name = type(rt).__name__
    if cls_name == "TextPlain":
        return str(getattr(rt, "text", "") or "")
    if cls_name == "TextEmpty":
        return ""
    if cls_name == "TextCustomEmoji":
        return str(getattr(rt, "alt", "") or "")
    if cls_name == "TextMath":
        return str(getattr(rt, "source", "") or "")
    if cls_name == "TextButton":
        label = _render_rich_text(getattr(rt, "text", None), None).strip()
        cb = _extract_callback_bytes(getattr(rt, "type", None))
        if buttons_out is not None and label:
            buttons_out.append((label, cb))
        return ""
    if cls_name == "TextConcat":
        return "".join(_render_rich_text(part, buttons_out) for part in (getattr(rt, "texts", None) or ()))
    inner = getattr(rt, "text", None)
    if isinstance(inner, str):
        return inner
    if inner is not None:
        return _render_rich_text(inner, buttons_out)
    return ""


def _walk_page_blocks(
    blocks: Any,
    text_lines: list[str],
    rich_btn_rows: list[list[tuple[str, bytes | None, bool]]],
) -> None:
    """Extract readable text lines and interactive buttons from Telegram Bot API 10.3 RichMessage blocks."""
    for block in blocks or ():
        if block is None:
            continue
        cls_name = type(block).__name__
        if cls_name == "PageBlockButtonRow":
            row_btns: list[tuple[str, bytes | None, bool]] = []
            for btn in getattr(block, "buttons", None) or ():
                label = _render_rich_text(getattr(btn, "text", None), None).strip()
                cb = _extract_callback_bytes(getattr(btn, "type", None))
                if label:
                    row_btns.append((label, cb, True))
            if row_btns:
                rich_btn_rows.append(row_btns)
        elif cls_name == "PageBlockTable":
            title_txt = _render_rich_text(getattr(block, "title", None), None).strip()
            if title_txt:
                text_lines.append(title_txt)
            for trow in getattr(block, "rows", None) or ():
                row_inline_btns: list[tuple[str, bytes | None]] = []
                cell_texts: list[str] = []
                for cell in getattr(trow, "cells", None) or ():
                    ct = _render_rich_text(getattr(cell, "text", None), row_inline_btns).strip()
                    if ct:
                        cell_texts.append(ct)
                if cell_texts:
                    text_lines.append(" ".join(cell_texts))
                if row_inline_btns:
                    rich_btn_rows.append([(lbl, cb, True) for lbl, cb in row_inline_btns])
        elif cls_name in ("PageBlockList", "PageBlockOrderedList"):
            for item in getattr(block, "items", None) or ():
                if hasattr(item, "blocks"):
                    _walk_page_blocks(getattr(item, "blocks", None), text_lines, rich_btn_rows)
                elif hasattr(item, "text"):
                    inline_btns: list[tuple[str, bytes | None]] = []
                    txt = _render_rich_text(getattr(item, "text", None), inline_btns).strip()
                    if txt:
                        text_lines.append(txt)
                    if inline_btns:
                        rich_btn_rows.append([(lbl, cb, True) for lbl, cb in inline_btns])
        elif hasattr(block, "blocks"):
            if hasattr(block, "title"):
                title_txt = _render_rich_text(getattr(block, "title", None), None).strip()
                if title_txt:
                    text_lines.append(title_txt)
            _walk_page_blocks(getattr(block, "blocks", None), text_lines, rich_btn_rows)
        elif hasattr(block, "items"):
            _walk_page_blocks(getattr(block, "items", None), text_lines, rich_btn_rows)
        elif hasattr(block, "cover"):
            _walk_page_blocks([getattr(block, "cover")], text_lines, rich_btn_rows)
        elif hasattr(block, "text"):
            inline_btns = []
            txt = _render_rich_text(getattr(block, "text", None), inline_btns).strip()
            if txt:
                text_lines.append(txt)
            if inline_btns:
                rich_btn_rows.append([(lbl, cb, True) for lbl, cb in inline_btns])


def extract_message_text(message: Any) -> str:
    """Extract readable text from standard messages and Bot API 10.3 RichMessages."""
    rich = getattr(message, "rich_message", None)
    if rich is not None:
        blocks = getattr(rich, "blocks", None)
        if blocks:
            text_lines: list[str] = []
            rich_btn_rows: list[list[tuple[str, bytes | None, bool]]] = []
            _walk_page_blocks(blocks, text_lines, rich_btn_rows)
            if text_lines:
                return "\n".join(text_lines)
    return str(getattr(message, "raw_text", None) or getattr(message, "message", None) or "")


def _extract_buttons_with_data(message: Any) -> list[list[tuple[str, bytes | None, bool]]]:
    """Return rows of (label, callback_data, is_rich) from ReplyInlineMarkup and RichMessage blocks."""
    rows: list[list[tuple[str, bytes | None, bool]]] = []
    buttons = getattr(message, "buttons", None)
    if buttons:
        for row in buttons:
            parsed_row = [(str(getattr(btn, "text", "") or ""), None, False) for btn in row]
            if parsed_row:
                rows.append(parsed_row)
    rich = getattr(message, "rich_message", None)
    if rich is not None:
        blocks = getattr(rich, "blocks", None)
        if blocks:
            text_lines: list[str] = []
            rich_btn_rows: list[list[tuple[str, bytes | None, bool]]] = []
            _walk_page_blocks(blocks, text_lines, rich_btn_rows)
            rows.extend(rich_btn_rows)
    return rows


def extract_button_matrix(message: Any) -> list[list[str]]:
    """Convert Telethon message.buttons and RichMessage buttons into a list of rows of labels."""
    return [[label for label, _, _ in row] for row in _extract_buttons_with_data(message)]


def get_button_callback_data(message: Any, row: int, col: int) -> bytes | None:
    """Return raw callback bytes when (row, col) comes from a RichMessage block button."""
    rows = _extract_buttons_with_data(message)
    if 0 <= row < len(rows) and 0 <= col < len(rows[row]):
        _, cb_data, is_rich = rows[row][col]
        if is_rich:
            return cb_data
    return None


def find_button(
    buttons: Sequence[Sequence[str]],
    predicate: Callable[[str], bool],
) -> tuple[int, int, str] | None:
    """Return (row_idx, col_idx, raw_text) for the first button matching predicate on NFKC text."""
    for r, row in enumerate(buttons):
        for c, raw_text in enumerate(row):
            if predicate(nfkc(raw_text).strip()):
                return r, c, raw_text
    return None


def _is_platform_button(text: str, keyword: str) -> bool:
    """True only for short unnumbered platform selector buttons (not track titles like 'Apple Music Awards')."""
    low = _WS_RE.sub(" ", text.lower()).strip()
    if keyword not in low or len(low) > 22:
        return False
    if re.match(r"^\d+\s*[.)\-:]", low):
        return False
    if " — " in text or " – " in text or " - " in text:
        return False
    return True


def find_tidal_button(buttons: Sequence[Sequence[str]]) -> tuple[int, int, str] | None:
    return find_button(buttons, lambda t: _is_platform_button(t, "tidal"))


def find_apple_button(buttons: Sequence[Sequence[str]]) -> tuple[int, int, str] | None:
    return find_button(buttons, lambda t: _is_platform_button(t, "apple"))


def is_backup_platform_picker(buttons: Sequence[Sequence[str]]) -> bool:
    """True only when buttons represent the backup bot's platform selector menu."""
    if find_apple_button(buttons) is None and find_tidal_button(buttons) is None:
        return False
    hits = 0
    for kw in ("apple", "tidal", "qobuz", "deezer", "spotify", "amazon"):
        if find_button(buttons, lambda t, k=kw: _is_platform_button(t, k)) is not None:
            hits += 1
    return hits >= 2


def find_cancel_button(buttons: Sequence[Sequence[str]]) -> tuple[int, int, str] | None:
    return find_button(buttons, lambda t: "cancel" in t.lower())


def find_close_button(buttons: Sequence[Sequence[str]]) -> tuple[int, int, str] | None:
    return find_button(buttons, lambda t: "close" in t.lower())


def find_tracks_tab_button(buttons: Sequence[Sequence[str]]) -> tuple[int, int, str] | None:
    """Find the 'Tracks' tab button when it is NOT already the active tab."""
    def _is_inactive_tracks(text: str) -> bool:
        low = text.lower()
        if "tracks" not in low:
            return False
        if "•" in text or "✓" in text:
            return False
        return len(low) <= 24

    return find_button(buttons, _is_inactive_tracks)


def find_albums_tab_button(buttons: Sequence[Sequence[str]]) -> tuple[int, int, str] | None:
    """Find the 'Albums' tab button when it is NOT already the active tab."""
    def _is_inactive_albums(text: str) -> bool:
        low = text.lower()
        if "albums" not in low:
            return False
        if "•" in text or "✓" in text:
            return False
        return len(low) <= 24

    return find_button(buttons, _is_inactive_albums)


def find_tg_unzip_button(buttons: Sequence[Sequence[str]]) -> tuple[int, int, str] | None:
    """Find 'Telegram (unZip)' / 'TG (unZip)' — strictly excluding 'TG (Zip + unZip)'."""
    def _is_tg_unzip(text: str) -> bool:
        low = _WS_RE.sub(" ", text.lower()).strip()
        if "+" in low or "zip +" in low or "gofile" in low:
            return False
        if "unzip" not in low:
            return False
        return "telegram" in low or low.startswith("tg ") or "tg (" in low or "tg(" in low

    return find_button(buttons, _is_tg_unzip)


def pick_best_lossless_button(
    buttons: Sequence[Sequence[str]],
) -> tuple[int, int, str, AudioQuality] | None:
    """Return the highest-resolution lossless (ALAC/FLAC/Lossless >=16-bit) button, or None if only lossy."""
    best: tuple[int, int, str, AudioQuality] | None = None
    lossy_markers = ("aac", "mp3", "opus", "ogg", "kbps", "atmos", "dolby", "cancel", "close")
    for r, row in enumerate(buttons):
        for c, raw_text in enumerate(row):
            clean = nfkc(raw_text).strip()
            low = clean.lower()
            has_alac = "alac" in low
            has_flac = "flac" in low
            has_lossless = "lossless" in low
            if not (has_alac or has_flac or has_lossless):
                continue
            if not (has_alac or has_flac) and any(m in low for m in lossy_markers):
                continue
            if any(m in low for m in ("aac", "mp3", "opus", "ogg", "atmos", "dolby")):
                continue

            m = _QUALITY_PAIR_RE.search(clean)
            if m:
                bit_depth = int(m.group(1))
                sample_rate = float(m.group(2))
            elif "hi-res" in low or "hires" in low or "hi res" in low:
                bit_depth, sample_rate = 24, 96.0
            else:
                bit_depth, sample_rate = 16, 44.1

            if bit_depth < 16:
                continue
            fmt = "alac" if has_alac else ("flac" if has_flac else "alac")
            qual = AudioQuality(format=fmt, bit_depth=bit_depth, sample_rate=sample_rate)
            if best is None or qual.rank > best[3].rank:
                best = (r, c, raw_text, qual)
    return best


def pick_best_flac_button(
    buttons: Sequence[Sequence[str]],
) -> tuple[int, int, str, AudioQuality] | None:
    """Alias for pick_best_lossless_button supporting both ALAC and FLAC quality buttons."""
    return pick_best_lossless_button(buttons)


def _token_overlap(tokens_a: set[str], tokens_b: set[str]) -> float:
    if not tokens_a or not tokens_b:
        return 0.0
    inter = len(tokens_a & tokens_b)
    union = len(tokens_a | tokens_b)
    return inter / union if union else 0.0


def score_track_candidate(
    candidate_text: str,
    target_title: str,
    target_artists: str = "",
    target_duration: int = 0,
) -> float:
    """Score a search result against the full title and each language half of a bilingual title."""
    variants = split_bilingual_title_variants(target_title) or [target_title]
    asked = extract_version_tag(target_title)
    best = -200.0
    for idx, variant in enumerate(variants):
        if idx and extract_version_tag(variant) != asked:
            continue
        best = max(best, _score_track_candidate(candidate_text, variant, target_artists, target_duration))
    return best


def _score_track_candidate(
    candidate_text: str,
    target_title: str,
    target_artists: str = "",
    target_duration: int = 0,
) -> float:
    clean = nfkc(candidate_text).strip()
    low = clean.lower()
    if not clean:
        return -200.0

    # Strip leading index markers ("#1 • ", "#1 · ", "1. ", "2) ")
    stripped = re.sub(r"^(?:#?\d+\s*[·•.)\-:]\s*)", "", clean).strip()
    stripped_low = stripped.lower()

    # Heavily penalize non-track items.
    for word in _NON_TRACK_WORDS:
        if re.search(rf"^\s*[^a-z0-9]{{0,6}}{re.escape(word)}\b", stripped_low):
            return -100.0

    # Separate title and artist segments.
    lines = [ln.strip() for ln in stripped.splitlines() if ln.strip()]
    first_line = lines[0] if lines else stripped
    cand_title = first_line
    cand_artist = " ".join(lines[1:]) if len(lines) > 1 else ""
    for sep in (" — ", " – ", " - "):
        if sep in first_line:
            p_title, p_artist = first_line.split(sep, 1)
            cand_title = p_title.strip()
            cand_artist = (p_artist + " " + cand_artist).strip()
            break

    # Remove leading "Track " label and Apple Music [E]/[M] tags if present.
    cand_title = re.sub(r"^[^a-z0-9]*track\s+", "", cand_title, flags=re.IGNORECASE).strip()
    cand_title_clean = _EXPLICIT_TAG_RE.sub(" ", cand_title).strip()
    target_title_clean = _EXPLICIT_TAG_RE.sub(" ", target_title).strip()

    t_norm = normalize_title(target_title_clean)
    c_norm = normalize_title(cand_title_clean)
    full_norm = _strip_punctuation_keep_scripts(low)
    full_words = full_norm.split()
    score = 0.0

    if t_norm and c_norm:
        if c_norm == t_norm:
            score += 60.0
        else:
            t_words = set(t_norm.split())
            c_words = set(c_norm.split())
            tok_ov = max(_token_overlap(t_words, c_words), _fuzzy_word_match_ratio(list(t_words), list(c_words)))
            score += 40.0 * tok_ov
            if t_norm in c_norm or c_norm in t_norm:
                score += 12.0
    elif t_norm and t_norm in full_norm:
        score += 35.0

    # Artist matching (when target_artists is provided, or inferred inside target_title).
    artist_query = target_artists.strip()
    if artist_query:
        if artists_match(cand_artist or stripped, artist_query):
            score += 35.0
        else:
            a_toks = [w for w in normalize_artist(artist_query).split() if len(w) >= 2 or _is_cjk(w)]
            cov = _fuzzy_word_coverage(a_toks, full_words)
            if cov > 0.0:
                score += 25.0 * cov
            elif cand_artist:
                # Reject title-only hits by a completely different artist (e.g. YoungBoy for なとり).
                score -= 55.0
    else:
        # Target might be combined "title artist" without delimiter.
        query_words = [w for w in _strip_punctuation_keep_scripts(nfkc(target_title_clean).lower()).split() if len(w) >= 2 or _is_cjk(w)]
        if query_words:
            score += 30.0 * _fuzzy_word_coverage(query_words, full_words)
        if title_alone_matches(target_title_clean, cand_title_clean, cand_artist):
            score = max(score, 90.0)

    if "hi-res lossless" in low:
        score += 5.0
    elif "lossless" in low:
        score += 3.0

    if target_duration > 0:
        dm = _INLINE_DURATION_RE.search(clean)
        if dm:
            cand_sec = int(dm.group(1)) * 60 + int(dm.group(2))
            diff = abs(cand_sec - target_duration)
            if diff <= 5:
                score += 15.0
            elif diff > 25:
                score -= 20.0

    # Penalize unwanted arrangement keywords (whole-word match) unless explicitly requested.
    target_all_low = nfkc(f"{target_title} {target_artists}").lower()
    for word in _UNWANTED_CANDIDATE_WORDS:
        if re.search(rf"\b{re.escape(word)}\b", low) and word not in target_all_low:
            score -= 45.0

    return score


@lru_cache(maxsize=4096)
def _normalize_album_compare(text: str | None, strip_editions: bool = False) -> str:
    """Normalize album titles for fuzzy matching (& <-> and, strip [E] and optional edition tags)."""
    if not text:
        return ""
    s = nfkc(text).lower()
    s = _EXPLICIT_TAG_RE.sub(" ", s)
    if strip_editions:
        s = _ALBUM_EDITION_BRACKET_RE.sub(" ", s)
        s = re.sub(r"\s*[-–—]\s*(?:single|ep)\s*$", "", s, flags=re.IGNORECASE)
    s = s.replace("&", " and ")
    # Some titles are nothing but a sign: '+', '÷' and '=' are three albums.
    return _strip_punctuation_keep_scripts(s) or " ".join(s.split())


@lru_cache(maxsize=16384)
def _similar_words(a: str, b: str) -> bool:
    """True for spellings that are at least 80% alike, such as 'Villans' and 'Villains'."""
    if len(a) < 4 or len(b) < 4 or 2 * min(len(a), len(b)) < 0.8 * (len(a) + len(b)):
        return False
    matcher = SequenceMatcher(None, a, b)
    return matcher.quick_ratio() >= 0.80 and matcher.ratio() >= 0.80


def _fuzzy_word_match_ratio(words_a: Sequence[str], words_b: Sequence[str]) -> float:
    """Fuzzy token similarity tolerating minor spelling typos (e.g. 'Villans' vs 'Villains')."""
    if not words_a or not words_b:
        return 0.0
    matched = 0
    for wa in words_a:
        if wa in words_b or any(_similar_words(wa, wb) for wb in words_b):
            matched += 1
    return matched / max(len(words_a), len(words_b))


def names_another_song(title: str, known: Sequence[str]) -> bool:
    """Whether a store's title belongs to a different song than every ``known`` title of the wanted one.

    Link lookups mix songs up: for 'Beautiful' by Malkit Singh one named his 'Tootak', of the same length.
    Half of the words have to fit. Titles in two different scripts can't be compared.
    """
    comparable = False
    for other in known:
        for a in map(normalize_title, split_bilingual_title_variants(title)):
            for b in map(normalize_title, split_bilingual_title_variants(other)):
                if a and b and (a in b or b in a or _fuzzy_word_coverage(a.split(), b.split()) >= 0.5):
                    return False
        comparable |= bool(normalize_title(other)) and has_foreign_script(other) == has_foreign_script(title)
    return bool(normalize_title(title)) and comparable


def _fuzzy_word_coverage(query_words: Sequence[str], pool_words: Sequence[str]) -> float:
    """Fraction of query_words that exact- or fuzzy-match some word in pool_words."""
    if not query_words or not pool_words:
        return 0.0
    matched = 0
    for qw in query_words:
        if qw in pool_words or any(
            _similar_words(qw, pw)
            or (len(pw) >= 3 and len(qw) > len(pw) and qw.startswith(pw))
            for pw in pool_words
        ):
            matched += 1
    return matched / len(query_words)


def score_album_candidate(
    candidate_text: str,
    target_album: str,
    target_artists: str = "",
) -> float:
    """Score an Apple Music bot search result entry strictly as an Album match."""
    clean = nfkc(candidate_text).strip()
    low = clean.lower()
    if not clean:
        return -200.0

    # Strip leading index markers ("#3 · ", "#3 • ", "3. ", "3) ")
    stripped = re.sub(r"^(?:#?\d+\s*[·•.)\-:]\s*)", "", clean).strip()
    lines = [ln.strip() for ln in stripped.splitlines() if ln.strip()]
    first_line = lines[0] if lines else stripped
    meta_text = " ".join(lines[1:]) if len(lines) > 1 else ""
    first_low = first_line.lower()

    # Strictly reject non-album items (Track, Artist, Music Video, Playlist).
    for word in _NON_ALBUM_WORDS:
        if re.search(rf"^\s*[^a-z0-9]{{0,6}}{re.escape(word)}\b", first_low):
            return -100.0
    if re.search(r"[·•]\s*artist\s*$", meta_text.lower()):
        return -100.0

    # Remove leading "Album " label (with optional disc emoji).
    cand_title = re.sub(
        r"^\s*[^a-z0-9]{0,6}album\b[\s:·•\-]*", "", first_line, flags=re.IGNORECASE
    ).strip()
    if not cand_title:
        return -100.0

    t_full = _normalize_album_compare(target_album, strip_editions=False)
    t_core = _normalize_album_compare(target_album, strip_editions=True) or t_full
    c_full = _normalize_album_compare(cand_title, strip_editions=False)
    c_core = _normalize_album_compare(cand_title, strip_editions=True) or c_full
    full_norm = _normalize_album_compare(f"{cand_title} {meta_text}", strip_editions=False)

    t_words = t_core.split()
    c_words = c_core.split()
    title_overlap = _fuzzy_word_match_ratio(t_words, c_words)
    cand_in_query = _fuzzy_word_coverage(c_words, t_words)

    score = 0.0
    if t_full and c_full:
        if c_full == t_full:
            score += 75.0
        elif t_core and c_core == t_core:
            score += 68.0
        else:
            sim_full = SequenceMatcher(None, t_full, c_full).ratio()
            sim_core = SequenceMatcher(None, t_core, c_core).ratio() if (t_core and c_core) else 0.0
            best_sim = max(sim_full, sim_core)
            score += 55.0 * best_sim + 25.0 * title_overlap
            if (len(t_core) >= 4 and t_core in c_core) or (len(c_core) >= 4 and c_core in t_core):
                score += 10.0

    # Artist matching (explicit artist or inline artist words inside target_album).
    artist_query = target_artists.strip()
    if artist_query:
        if artists_match(meta_text or stripped, artist_query):
            score += 35.0
        else:
            a_toks = [w for w in normalize_artist(artist_query).split() if len(w) >= 2 or _is_cjk(w)]
            a_cov = _fuzzy_word_coverage(a_toks, full_norm.split())
            if a_cov >= 0.5:
                score += 25.0 * a_cov
            else:
                return -100.0
    elif t_words and cand_in_query >= 0.5:
        # Handle combined queries like "Heroes & Villains Metro Boomin" without a dash.
        q_words = [w for w in t_full.split() if len(w) >= 2 or _is_cjk(w)]
        full_cov = _fuzzy_word_coverage(q_words, full_norm.split())
        if len(q_words) > len(c_words) and full_cov >= 0.8:
            score += 30.0 * full_cov

    # Track count & Single vs full album preference.
    target_all_low = nfkc(f"{target_album} {target_artists}").lower()
    tm = _TRACK_COUNT_RE.search(meta_text)
    if tm:
        track_count = int(tm.group(1))
        if track_count == 1 and "single" not in target_all_low:
            score -= 25.0
        elif track_count >= 5:
            score += 4.0
    if re.search(r"[-–—]\s*single\b", cand_title.lower()) and "single" not in target_all_low:
        score -= 25.0

    if "hi-res lossless" in low:
        score += 5.0
    elif "lossless" in low:
        score += 3.0

    # Penalize unwanted album variants unless explicitly requested.
    for word in _UNWANTED_ALBUM_WORDS:
        if re.search(rf"\b{re.escape(word)}\b", low) and word not in target_all_low:
            score -= 45.0

    return score


def _rank_tiebreak(idx: int) -> float:
    """Small preference for higher-ranked results so duplicate names deterministically pick the top one."""
    return max(0.0, 2.0 - idx * 0.25)


def pick_best_backup_result(
    buttons: Sequence[Sequence[str]],
    title: str,
    artists: str = "",
    duration: int = 0,
    min_score: float = 15.0,
) -> tuple[int, int, str, float] | None:
    """Select the best matching track button from the backup bot's search results (preferring top on ties)."""
    best: tuple[int, int, str, float] | None = None
    rank_idx = 0
    for r, row in enumerate(buttons):
        for c, raw_text in enumerate(row):
            clean = nfkc(raw_text).strip()
            low = clean.lower()
            if not clean or "cancel" in low or "close" in low:
                continue
            sc = score_track_candidate(clean, title, artists, duration)
            if sc >= 0.0:
                sc += _rank_tiebreak(rank_idx)
            rank_idx += 1
            if best is None or sc > best[3]:
                best = (r, c, raw_text, sc)
    if best is not None and best[3] >= min_score:
        return best
    return None


def _parse_alac_text_entries(msg_text: str) -> list[str]:
    """Extract numbered '#1 ...' entries from Apple Music bot message text."""
    text = nfkc(msg_text or "")
    matches = list(re.finditer(r"(?:^|\n)\s*#\d+\s*[·•.)\-:]", text))
    if not matches:
        return []
    entries: list[str] = []
    for idx, m in enumerate(matches):
        start = m.start()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        entries.append(text[start:end].strip())
    return entries


def _partition_alac_buttons(
    buttons: Sequence[Sequence[str]],
) -> tuple[list[tuple[int, int, str]], list[tuple[int, int, str]]]:
    download_btns: list[tuple[int, int, str]] = []
    row_text_btns: list[tuple[int, int, str]] = []

    _nav_words = (
        "top results", "tracks", "albums", "playlists", "artists",
        "music videos", "next", "prev", "previous", "close", "cancel", "requested by",
        "auto-closes",
    )

    for r, row in enumerate(buttons):
        for c, raw_text in enumerate(row):
            clean = nfkc(raw_text).strip()
            low = clean.lower()
            if "download" in low:
                download_btns.append((r, c, raw_text))
                continue
            if re.fullmatch(r"\d+\s*/\s*\d+", clean):
                continue
            if any(w in low for w in _nav_words):
                continue
            if clean:
                row_text_btns.append((r, c, raw_text))
    return download_btns, row_text_btns


def pick_best_alac_result(
    msg_text: str,
    buttons: Sequence[Sequence[str]],
    title: str,
    artists: str = "",
    duration: int = 0,
    min_score: float = 15.0,
) -> tuple[int, int, str, float] | None:
    """Select the inline Download button for the best matching track from the Apple Music bot."""
    download_btns, row_text_btns = _partition_alac_buttons(buttons)
    entries = _parse_alac_text_entries(msg_text)

    # Layout A: numbered entries in msg_text paired with Download buttons in order.
    if download_btns and entries:
        best: tuple[int, int, str, float] | None = None
        for idx, entry_text in enumerate(entries):
            if idx >= len(download_btns):
                break
            sc = score_track_candidate(entry_text, title, artists, duration)
            r, c, _ = download_btns[idx]
            if sc >= 0.0:
                sc += _rank_tiebreak(idx)
            if best is None or sc > best[3]:
                best = (r, c, entry_text.splitlines()[0], sc)
        if best is not None and best[3] >= min_score:
            return best
        return None

    # Layout B: inline track buttons paired with Download buttons on the same row.
    if download_btns and row_text_btns:
        dl_by_row = {r: (r, c, t) for r, c, t in download_btns}
        best = None
        for idx, (r, c, raw_text) in enumerate(row_text_btns):
            if r in dl_by_row:
                sc = score_track_candidate(raw_text, title, artists, duration)
                if sc >= 0.0:
                    sc += _rank_tiebreak(idx)
                dr, dc, _ = dl_by_row[r]
                if best is None or sc > best[3]:
                    best = (dr, dc, raw_text, sc)
        if best is not None and best[3] >= min_score:
            return best

    # Layout C: direct track-title buttons with no separate Download button.
    if row_text_btns and not download_btns:
        best = None
        for idx, (r, c, raw_text) in enumerate(row_text_btns):
            sc = score_track_candidate(raw_text, title, artists, duration)
            if sc >= 0.0:
                sc += _rank_tiebreak(idx)
            if best is None or sc > best[3]:
                best = (r, c, raw_text, sc)
        if best is not None and best[3] >= min_score:
            return best

    # Layout D: single Download button without parseable entries (e.g., direct track card).
    if len(download_btns) == 1 and not entries:
        r, c, raw_text = download_btns[0]
        return r, c, raw_text, 50.0

    return None


def pick_best_alac_album_result(
    msg_text: str,
    buttons: Sequence[Sequence[str]],
    album_title: str,
    artists: str = "",
    min_score: float = 80.0,
) -> tuple[int, int, str, float] | None:
    """Select the inline Download button for the best matching Album entry from the Apple Music bot (>= 80% confidence)."""
    download_btns, row_text_btns = _partition_alac_buttons(buttons)
    entries = _parse_alac_text_entries(msg_text)

    # Layout A: numbered entries in msg_text paired with Download buttons in order.
    if download_btns and entries:
        best: tuple[int, int, str, float] | None = None
        for idx, entry_text in enumerate(entries):
            if idx >= len(download_btns):
                break
            sc = score_album_candidate(entry_text, album_title, artists)
            if sc >= 0.0:
                sc += _rank_tiebreak(idx)
            r, c, _ = download_btns[idx]
            if best is None or sc > best[3]:
                best = (r, c, entry_text.splitlines()[0], sc)
        if best is not None and best[3] >= min_score:
            return best
        return None

    # Layout B: inline album buttons paired with Download buttons on the same row.
    if download_btns and row_text_btns:
        dl_by_row = {r: (r, c, t) for r, c, t in download_btns}
        best = None
        for idx, (r, c, raw_text) in enumerate(row_text_btns):
            if r in dl_by_row:
                sc = score_album_candidate(raw_text, album_title, artists)
                if sc >= 0.0:
                    sc += _rank_tiebreak(idx)
                dr, dc, _ = dl_by_row[r]
                if best is None or sc > best[3]:
                    best = (dr, dc, raw_text, sc)
        if best is not None and best[3] >= min_score:
            return best

    # Layout C: direct album-title buttons with no separate Download button.
    if row_text_btns and not download_btns:
        best = None
        for idx, (r, c, raw_text) in enumerate(row_text_btns):
            sc = score_album_candidate(raw_text, album_title, artists)
            if sc >= 0.0:
                sc += _rank_tiebreak(idx)
            if best is None or sc > best[3]:
                best = (r, c, raw_text, sc)
        if best is not None and best[3] >= min_score:
            return best

    # Layout D: single Download button on an Album card without numbered entries (must still meet min_score).
    if len(download_btns) == 1 and not entries:
        sc = score_album_candidate(msg_text or "", album_title, artists)
        if sc >= min_score:
            r, c, raw_text = download_btns[0]
            return r, c, raw_text, sc

    return None


def is_bot_error_text(text: str | None) -> bool:
    """Detect terminal bot failure messages while avoiding false positives on live status boards."""
    if not text:
        return False
    low = nfkc(text).lower().strip()
    is_status_board = "status:" in low or "progress:" in low
    if low.startswith("❌") and not is_status_board:
        return True
    if low.rstrip(". ").endswith("error detected, exiting"):
        return True  # The backup bot puts the whole download log in front of it
    if any(marker in low for marker in _BOT_ACTIVE_MARKERS):
        return False
    return any(phrase in low for phrase in _BOT_ERROR_PHRASES)


def is_concurrency_limit_text(text: str | None) -> bool:
    """True for the lossless bot's 'You have reached your concurrent request limit of 5'."""
    return "concurrent request limit" in nfkc(text or "").lower()


def is_link_lookup_text(text: str | None) -> bool:
    """True for messages that belong to the lossless bot's /altlinks command."""
    low = nfkc(text or "").lower()
    return "resolving music links" in low or "unable to resolve link" in low or (
        "platforms:" in low and "track:" in low
    )


def parse_link_lookup(text: str | None) -> dict[str, Any]:
    """Read title, artist and duration from an /altlinks answer."""
    clean = nfkc(text or "")
    title = re.search(r"Track:\s*(.+)", clean)
    artist = re.search(r"Artist:\s*(.+)", clean)
    length = re.search(r"Duration:\s*(?:(\d+)h:?)?\s*(\d+)m:?\s*(\d+)s", clean)
    seconds = 0
    if length:
        seconds = int(length.group(1) or 0) * 3600 + int(length.group(2)) * 60 + int(length.group(3))
    return {
        "title": title.group(1).strip() if title else "",
        "artist": artist.group(1).strip() if artist else "",
        "duration": seconds,
    }


def youtube_video_id(url: Any) -> str:
    """The video ID in a YouTube or YouTube Music link, or ''."""
    match = re.search(r"(?:youtube\.com/(?:\S*[?&]v=|shorts/|live/)|youtu\.be/)([\w-]{11})(?![\w-])", str(url or ""), re.ASCII)
    return match.group(1) if match else ""


def extract_message_urls(message: Any) -> list[str]:
    """Every link behind a message's text."""
    urls = [str(e.url) for e in getattr(message, "entities", None) or () if getattr(e, "url", None)]
    urls += re.findall(r"https?://\S+", extract_message_text(message))
    return list(dict.fromkeys(urls))


@dataclass(frozen=True)
class BoardTask:
    """One download on the lossless bot's status board."""

    id: str
    queued: bool
    song_upload_seconds: int = 0  # running time of a single song that is being uploaded


def is_status_board(text: str | None) -> bool:
    return "status board" in nfkc(text or "").lower()


def parse_status_board(text: str | None) -> list[BoardTask]:
    """The downloads on the lossless bot's status board, oldest first."""
    parts = re.split(r"Task ID:\s*([0-9a-f]+)", nfkc(text or ""))[1:]
    tasks = []
    for task_id, body in zip(parts[::2], parts[1::2]):
        seconds = 0
        elapsed = re.search(r"\(Elapsed\):.*\((?:(\d+)h\s*)?(?:(\d+)m\s*)?(\d+)s\)", body)
        if elapsed and "uploading single track" in body.lower():
            hours, minutes, secs = (int(n or 0) for n in elapsed.groups())
            seconds = hours * 3600 + minutes * 60 + secs
        tasks.append(BoardTask(task_id, re.search(r"Status:\s*Queued", body) is not None, seconds))
    return tasks


def cancelled_task_id(text: str | None) -> str:
    """The task in 'Task 964a0da9 has been successfully cancelled.', or ''."""
    match = re.search(r"task ([0-9a-f]{6,}) has been successfully cancell?ed", nfkc(text or ""), re.IGNORECASE)
    return match.group(1) if match else ""


def is_transient_bot_error(text: str | None) -> bool:
    """True for errors that usually succeed when the same link is sent again."""
    return "during file upload" in nfkc(text or "").lower()


_RATE_LIMIT_MARKER_RE = re.compile(
    r"\b(?:rate\s*limit(?:ed)?|too\s+many\s+(?:downloads|requests)|download\s+limit|cooldown|slow\s+down)\b",
    re.IGNORECASE,
)
_RETRY_CLAUSE_RE = re.compile(
    r"(?:try\s+again\s+in|retry\s+(?:in|after)|please\s+wait|wait(?:\s+for)?)\s+([^.!?\n]{1,40})",
    re.IGNORECASE,
)
_DURATION_PART_RE = re.compile(
    r"(\d+)\s*(h(?:ours?|rs?)?|m(?:in(?:ute)?s?)?|s(?:ec(?:ond)?s?)?)\b",
    re.IGNORECASE,
)


def _sum_duration_seconds(fragment: str) -> int:
    total = 0
    for amount_str, unit in _DURATION_PART_RE.findall(fragment):
        amount = int(amount_str)
        u = unit[0].lower()
        if u == "h":
            total += amount * 3600
        elif u == "m":
            total += amount * 60
        else:
            total += amount
    return total


def parse_rate_limit_seconds(text: str | None, default_seconds: int = 120) -> int | None:
    """Return cooldown seconds if ``text`` is a bot rate-limit reply, else None.

    Prefers the duration inside 'Try again in ...' / 'Wait ...' clauses so window descriptions
    like '10 downloads per 5 min. Try again in 83s.' accurately return 83 instead of 300.
    """
    if not text:
        return None
    low = nfkc(text).lower()
    if any(marker in low for marker in _BOT_ACTIVE_MARKERS):
        return None
    retry_match = _RETRY_CLAUSE_RE.search(low)
    has_marker = bool(_RATE_LIMIT_MARKER_RE.search(low))
    if not has_marker and not retry_match:
        return None
    if retry_match:
        secs = _sum_duration_seconds(retry_match.group(1))
        if secs > 0:
            return secs
    if has_marker:
        # Fallback if a rate-limit message states a single duration without 'try again in'.
        cleaned = re.sub(r"\bper\s+\d+\s*(?:h(?:ours?|rs?)?|m(?:in(?:ute)?s?)?|s(?:ec(?:ond)?s?)?)\b", "", low)
        secs = _sum_duration_seconds(cleaned)
        if secs > 0:
            return secs
        return max(10, int(default_seconds))
    return None


_RIP_URL_ITEM_ID_RE = re.compile(
    r"/(?:album|track)/([A-Za-z0-9_-]+)",
    re.IGNORECASE,
)
_APPLE_URL_TRACK_PARAM_RE = re.compile(r"[?&]i=(\d+)", re.IGNORECASE)
_APPLE_URL_PATH_ID_RE = re.compile(
    r"music\.apple\.com/[a-z]{2}/(?:song|album)/(?:[^/?#]+/)?(\d+)",
    re.IGNORECASE,
)
_FAILED_RIP_BRACKET_ID_RE = re.compile(
    r"\b(?:album|track|song|item|id)\s*[\[\(#:]+\s*([A-Za-z0-9_-]{4,})\s*[\]\)]?",
    re.IGNORECASE,
)
_FROM_ALBUM_RE = re.compile(
    r"""(?:\(|\[)\s*from\s+["'“”]?([^"'“”\)\]]{4,})["'“”]?\s*(?:\)|\])""",
    re.IGNORECASE,
)


def song_belongs_to_album(
    song_title: str,
    song_album: str,
    album_title: str,
    song_artists: str = "",
    album_artists: str = "",
) -> bool:
    """Return True if a song job clearly belongs to ``album_title`` (by album tag or '(From \"...\")' suffix)."""
    alb_core = _normalize_album_compare(album_title or "", strip_editions=True)
    if len(alb_core) < 4:
        return False

    # Check artist compatibility when both sides specify artists (soundtracks often have different track artists
    # when album_artists is 'Various Artists' or lists only the lead composer, so allow match if album core matches).
    song_alb_core = _normalize_album_compare(song_album or "", strip_editions=True)
    matched_name = False
    if song_alb_core and len(song_alb_core) >= 4:
        if song_alb_core == alb_core or (
            len(song_alb_core) >= 6
            and (song_alb_core in alb_core or alb_core in song_alb_core)
        ):
            matched_name = True

    if not matched_name and song_title:
        m = _FROM_ALBUM_RE.search(nfkc(song_title))
        if m:
            from_core = _normalize_album_compare(m.group(1), strip_editions=True)
            if from_core and len(from_core) >= 4:
                if from_core == alb_core or (
                    len(from_core) >= 6
                    and (from_core in alb_core or alb_core in from_core)
                ):
                    matched_name = True

    if not matched_name:
        return False

    # If matched via song_album (not explicit '(From "...")' soundtrack tag), guard against two unrelated
    # short-titled albums by different artists when artists are known and not soundtrack/various.
    s_art = (song_artists or "").strip()
    a_art = (album_artists or "").strip()
    if s_art and a_art and len(alb_core) < 12:
        a_low = a_art.lower()
        if "various" not in a_low and "soundtrack" not in (album_title or "").lower():
            if not artists_match(s_art, a_art):
                return False
    return True


def extract_url_item_id(url: str | None) -> str:
    """Extract the canonical track/album ID from a Tidal, Qobuz, or Apple Music URL."""
    if not url:
        return ""
    s = str(url).strip()
    if "music.apple.com/" in s.lower():
        m_i = _APPLE_URL_TRACK_PARAM_RE.search(s)
        if m_i:
            return m_i.group(1).strip()
        m_a = _APPLE_URL_PATH_ID_RE.search(s)
        if m_a:
            return m_a.group(1).strip()
    m = _RIP_URL_ITEM_ID_RE.search(s)
    return m.group(1).strip() if m else ""


def extract_failed_rip_id(text: str | None) -> str:
    """Extract a failed album/track ID from the lossless bot's error messages (e.g. 'Album [574866161] not found')."""
    if not text:
        return ""
    clean = nfkc(str(text))
    m_url = _URL_RE.search(clean)
    if m_url:
        uid = extract_url_item_id(m_url.group(1))
        if uid:
            return uid
    m_id = _FAILED_RIP_BRACKET_ID_RE.search(clean)
    if m_id:
        return m_id.group(1).strip()
    return ""

