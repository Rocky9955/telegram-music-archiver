"""Finds the catalog name of a song written in any script, using YouTube Music's own search."""
from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass
from difflib import SequenceMatcher
from functools import lru_cache
from typing import Any

from parser import (
    artist_credited,
    artists_match,
    extract_version_tag,
    has_foreign_script,
    nfkc,
    normalize_title,
    title_alone_matches,
    split_bilingual_title_variants,
)

SEARCH_URL = "https://music.youtube.com/youtubei/v1/search?prettyPrint=false"
QUEUE_URL = "https://music.youtube.com/youtubei/v1/music/get_queue?prettyPrint=false"
RADIO_URL = "https://music.youtube.com/youtubei/v1/next?prettyPrint=false"
_SONGS_ONLY = "EgWKAQIIAWoKEAkQBRAKEAMQBA%3D%3D"
_ARTISTS_ONLY = "EgWKAQIgAWoKEAkQChAFEAMQBA%3D%3D"
_LENGTH_RE = re.compile(r"^(?:(\d+):)?(\d{1,2}):(\d{2})$")


@dataclass(frozen=True)
class SongName:
    title: str
    artist: str
    duration: int = 0
    video_id: str = ""
    album: str = ""
    artist_id: str = ""
    cover: str = ""


_CONTEXT = {"client": {"clientName": "WEB_REMIX", "clientVersion": "1.20260101.01.00", "hl": "en", "gl": "US"}}


def search_body(query: str, *, artists: bool = False) -> bytes:
    return json.dumps({"context": _CONTEXT, "query": query[:200], "params": _ARTISTS_ONLY if artists else _SONGS_ONLY}).encode()


def radio_body(video_id: str) -> bytes:
    return json.dumps(
        {"context": _CONTEXT, "videoId": video_id, "playlistId": f"RDAMVM{video_id}", "isAudioOnly": True}
    ).encode()


def queue_body(video_ids: list[str]) -> bytes:
    return json.dumps({"context": _CONTEXT, "videoIds": video_ids}).encode()


def _seconds(length: str) -> int:
    found = _LENGTH_RE.match(length)
    return int(found.group(1) or 0) * 3600 + int(found.group(2)) * 60 + int(found.group(3)) if found else 0


def parse_radio(data: Any) -> list[SongName]:
    """The songs YouTube Music plays after a given one, without videos and other people's uploads."""
    found: list[SongName] = []

    def text(node: Any) -> str:
        return "".join(str(r.get("text") or "") for r in (node or {}).get("runs") or ())

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            item = node.get("playlistPanelVideoRenderer")
            if isinstance(item, dict):
                kind = str(
                    ((((item.get("navigationEndpoint") or {}).get("watchEndpoint") or {})
                      .get("watchEndpointMusicSupportedConfigs") or {}).get("watchEndpointMusicConfig") or {})
                    .get("musicVideoType") or ""
                )
                title, credit = text(item.get("title")), text(item.get("longBylineText")).split(" • ")
                video = str(item.get("videoId") or "")
                if title and credit[0] and video and kind == "MUSIC_VIDEO_TYPE_ATV":
                    album = credit[1] if len(credit) >= 3 else ""
                    pictures = (item.get("thumbnail") or {}).get("thumbnails") or [{}]
                    cover = re.sub(r"=w\d+-h\d+", "=w544-h544", str(pictures[-1].get("url") or ""))
                    length = _seconds(text(item.get("lengthText")))
                    found.append(SongName(title, credit[0], length, video, album, cover=cover))
                return
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(data)
    return found


def _browse_id(node: dict[str, Any]) -> str:
    endpoint = (node.get("navigationEndpoint") or {}).get("browseEndpoint") or {}
    return str(endpoint.get("browseId") or "")


def first_artist_id(data: Any) -> str:
    """YouTube Music's ID for the best match of an artist search."""
    if isinstance(data, dict):
        item = data.get("musicResponsiveListItemRenderer")
        if isinstance(item, dict):
            return _browse_id(item)
    values = data.values() if isinstance(data, dict) else data if isinstance(data, list) else ()
    return next((found for found in map(first_artist_id, values) if found), "")


def parse_results(data: Any, limit: int = 5) -> list[SongName]:
    found: list[SongName] = []

    def text(column: dict[str, Any]) -> str:
        runs = ((column.get("musicResponsiveListItemFlexColumnRenderer") or {}).get("text") or {}).get("runs")
        return "".join(str(r.get("text") or "") for r in runs or ())

    def walk(node: Any) -> None:
        if len(found) >= limit:
            return
        if isinstance(node, dict):
            item = node.get("musicResponsiveListItemRenderer")
            if isinstance(item, dict):
                columns = item.get("flexColumns") or []
                if len(columns) >= 2:
                    parts = [p.strip() for p in text(columns[1]).split(" • ")]
                    seconds = _seconds(parts[-1])
                    video = str((item.get("playlistItemData") or {}).get("videoId") or "")
                    album = parts[1] if len(parts) >= 3 else ""
                    if text(columns[0]) and parts and parts[0]:
                        runs = ((columns[1].get("musicResponsiveListItemFlexColumnRenderer") or {}).get("text") or {}).get("runs")
                        artist_id = _browse_id(runs[0]) if runs else ""
                        found.append(SongName(text(columns[0]), parts[0], seconds, video, album, artist_id))
                return
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(data)
    return found


# ── Comparing names across scripts ────────────────────────────────────────────

_CYRILLIC_BY_NAME = {"EN": "n", "EL": "l", "ER": "r", "ES": "s", "EF": "f", "EM": "m"}
_MARK_WORDS = {"SARA", "MAI", "SIGN", "MAITAIKHU", "THANTHAKHAT", "NIKHAHIT", "MARK", "VOWEL"}


@lru_cache(maxsize=4096)
def _sound(ch: str) -> str:
    """The consonants of one letter, read from its Unicode name ('KATAKANA LETTER SU' -> 's')."""
    if ch.isascii():
        return ch.lower() if ch.isalpha() else ""
    name = unicodedata.name(ch, "")
    if name.startswith("LATIN"):
        base = unicodedata.normalize("NFD", ch)[0].lower()
        return base if base.isascii() and base.isalpha() else ("d" if "ETH" in name or "STROKE" in name else "")
    if name.startswith("HANGUL SYLLABLE "):
        return name[16:].lower()
    m = re.match(
        r"^(CYRILLIC|HEBREW|ARABIC|GREEK|DEVANAGARI|BENGALI|TAMIL|TELUGU|GUJARATI|GURMUKHI|KATAKANA|HIRAGANA|THAI)"
        r" (?:(?:SMALL|CAPITAL|FINAL|LETTER|CHARACTER|SYMBOL) )*(.+)$",
        name,
    )
    if not m:
        return ""
    words = m.group(2).split()
    if words[0] in _MARK_WORDS or (m.group(1) in ("KATAKANA", "HIRAGANA") and " SMALL " in name):
        return ""
    if m.group(1) == "CYRILLIC":
        return _CYRILLIC_BY_NAME.get(words[-1], words[-1][0].lower())
    return words[0][0].lower()


_SAME_SOUND = str.maketrans({"c": "k", "q": "k", "x": "k", "v": "b", "f": "p", "l": "r", "z": "s", "j": "s"})


@lru_cache(maxsize=4096)
def sound_skeleton(text: str) -> str:
    """Consonants only, with letters that languages mix up merged: 'Aaoge Jab Tum' and 'आओगे जब तुम' agree."""
    sounds = "".join(_sound(ch) for ch in nfkc(text))
    for pair, single in (("sh", "s"), ("ch", "s"), ("ts", "t"), ("th", "t"), ("kh", "k"), ("gh", "g"), ("ph", "p")):
        sounds = sounds.replace(pair, single)
    sounds = re.sub(r"[aeiouhyw]", "", sounds).translate(_SAME_SOUND)
    return re.sub(r"(.)\1+", r"\1", sounds)


def _has_ideographs(text: str) -> bool:
    return any("\u4e00" <= ch <= "\u9fff" for ch in text)


def _characters_alike(a: str, b: str) -> bool:
    """True for simplified and traditional spellings: same length, most characters unchanged."""
    a, b = normalize_title(a), normalize_title(b)
    if len(a) != len(b) or len(a) < 3 or not (_has_ideographs(a) and _has_ideographs(b)):
        return False
    return sum(x == y for x, y in zip(a, b)) >= 0.5 * len(a)


def sounds_alike(a: str, b: str) -> bool:
    if _has_ideographs(a) or _has_ideographs(b):
        return False  # Characters say nothing about their sound here.
    x, y = sound_skeleton(a), sound_skeleton(b)
    if min(len(x), len(y)) < 2:
        return False
    return x == y or (min(len(x), len(y)) >= 3 and SequenceMatcher(None, x, y).ratio() >= 0.7)


def _plain(title: str) -> str:
    """Title without '(From "…")' and similar additions."""
    return re.sub(r"\s*[\(\[（【][^)\]）】]*[\)\]）】]", " ", nfkc(title)).strip() or title


def is_same_song(
    found: SongName,
    title: str,
    artists: str,
    home_durations: tuple[int, ...] = (),
    duration: int = 0,
    artist_id: str = "",
) -> bool:
    """Accept a search result only when its own data confirms it is the requested song.

    ``artist_id`` is YouTube Music's ID for the requested artist, which settles whether two spellings
    such as '安田成美' and 'Narumi Yasuda' are one person. A cover has the right title too, so a
    matching title alone is never enough.
    """
    if extract_version_tag(found.title) != extract_version_tag(title):
        return False
    if re.search(r"\blive\b", found.album, re.IGNORECASE) and "live" not in title.lower():
        return False
    if duration and found.duration and abs(duration - found.duration) > 12:
        return False

    if not artists.strip():
        return title_alone_matches(title, found.title, found.artist)

    asked = split_bilingual_title_variants(title)
    names = split_bilingual_title_variants(found.title)
    same_title = bool(
        {normalize_title(v) for v in (*asked, *map(_plain, asked))}
        & {normalize_title(v) for v in (*names, *map(_plain, names))}
        - {""}
    )
    crossed = has_foreign_script(title) != has_foreign_script(found.title) or not same_title
    alike_title = same_title or (
        crossed and any(sounds_alike(_plain(a), _plain(n)) for a in asked for n in names)
    )
    same_artist = bool(artist_id and artist_id == found.artist_id) or artist_credited(found.artist, artists) or artists_match(found.artist, artists)
    alike_artist = same_artist or sounds_alike(artists, found.artist)
    if any(_characters_alike(a, n) for a in asked for n in names) and (
        same_artist or _characters_alike(artists, found.artist)
    ):
        return True

    if alike_title and alike_artist:
        return True
    # A name written in characters can't be compared by sound, but the home store's recording can.
    known_length = any(abs(found.duration - d) <= 2 for d in home_durations if d and found.duration)
    return known_length and alike_artist
