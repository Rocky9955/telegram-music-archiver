from __future__ import annotations

import base64
import html
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import netutil
from dataclasses import dataclass
from typing import Any, Callable

from harvester import LogBuffer
from parser import nfkc, youtube_video_id

def _default_max_playlist_tracks() -> int:
    try:
        raw = int(str(os.environ.get("MAX_PLAYLIST_TRACKS") or "500").strip())
        return max(1, min(raw, 2000))
    except (TypeError, ValueError):
        return 500


MAX_PLAYLIST_TRACKS = _default_max_playlist_tracks()

HttpFetchFn = Callable[
    [str, str, dict[str, str], bytes | None, float],
    tuple[int, dict[str, str], bytes],
]

_SPOTIFY_PLAYLIST_RE = re.compile(
    r"https?://(?:open|play)\.spotify\.com/(?:intl-[a-z0-9-]+/)?playlist/([A-Za-z0-9]+)",
    re.IGNORECASE,
)
_APPLE_PLAYLIST_RE = re.compile(
    r"https?://music\.apple\.com/([a-z]{2})/playlist/(?:[^/?#]+/)?(pl\.[A-Za-z0-9._-]+)",
    re.IGNORECASE,
)
_APPLE_PLAYLIST_GENERIC_RE = re.compile(
    r"https?://music\.apple\.com/(?:([a-z]{2})/)?playlist/[^?#]+",
    re.IGNORECASE,
)
_NEXT_DATA_RE = re.compile(
    r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_APPLE_SSR_RE = re.compile(
    r'<script[^>]+id=["\']serialized-server-data["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_JSON_LD_RE = re.compile(
    r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_APPLE_JS_BUNDLE_RE = re.compile(
    r'["\'](/assets/index[~-][A-Za-z0-9._-]+\.js)["\']'
)
_APPLE_JWT_RE = re.compile(
    r"eyJhbGciOiJFUzI1NiIs[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
)
_YT_NOISE_SUFFIX_RE = re.compile(
    r"\s*[\(\[](?:official\s+(?:music\s+)?video|official\s+audio|official\s+lyric\s+video|"
    r"lyric\s+video|lyrics?|audio|hd|4k|mv|music\s+video|visualizer|visualiser|"
    r"official\s+visualizer)[\)\]]",
    re.IGNORECASE,
)
_YT_TOPIC_RE = re.compile(r"\s*-\s*Topic\s*$", re.IGNORECASE)
_CLOCK_RE = re.compile(r"^(?:(\d+):)?(\d{1,2}):(\d{2})$")
_VIEWS_RE = re.compile(r"^\d[\d.,]*\s*[KMB]?\s*(?:plays?|views?|listeners?)$", re.IGNORECASE)
_YEAR_RE = re.compile(r"^(?:19|20)\d{2}$")

_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


@dataclass(frozen=True)
class PlaylistTrack:
    title: str
    artists: str
    duration: int = 0
    album: str = ""

    @property
    def query(self) -> str:
        return f"{self.title} {self.artists}".strip() if self.artists else self.title


@dataclass(frozen=True)
class PlaylistResult:
    platform: str  # "spotify" | "apple" | "youtube_music"
    url: str
    name: str
    tracks: list[PlaylistTrack]
    total_reported: int
    truncated: bool = False
    cap_note: str = ""


def classify_playlist_url(url: str | None) -> str | None:
    """Return 'spotify', 'apple', 'youtube_music', or None if not a supported playlist link."""
    raw = (url or "").strip()
    if not raw:
        return None
    low = raw.lower()
    if ("open.spotify.com/" in low or "play.spotify.com/" in low) and "/playlist/" in low:
        return "spotify"
    if "music.apple.com/" in low and "/playlist/" in low:
        return "apple"
    if ("music.youtube.com/playlist" in low or "youtube.com/playlist" in low) and "list=" in low:
        return "youtube_music"
    return None


def _default_http_fetch(
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes | None,
    timeout: float,
) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=netutil.tls_context()) as resp:
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            # Guard memory with an 8 MiB ceiling on HTML/JS responses.
            return int(resp.status), resp_headers, resp.read(8 * 1024 * 1024)
    except urllib.error.HTTPError as exc:
        resp_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        data = b""
        try:
            data = exc.read(512 * 1024)
        except Exception:
            pass
        return int(exc.code), resp_headers, data


def _clean_space(text: str | None) -> str:
    if not text:
        return ""
    s = html.unescape(nfkc(str(text))).replace("\u00a0", " ")
    return re.sub(r"\s+", " ", s).strip()


def _parse_clock_seconds(raw: str | None) -> int:
    if not raw:
        return 0
    m = _CLOCK_RE.match(_clean_space(raw))
    if not m:
        return 0
    h = int(m.group(1) or 0)
    mi = int(m.group(2) or 0)
    s = int(m.group(3) or 0)
    return h * 3600 + mi * 60 + s


def _clean_youtube_title_artist(raw_title: str, raw_channel: str) -> tuple[str, str]:
    title = _YT_NOISE_SUFFIX_RE.sub("", _clean_space(raw_title)).strip(" -–—|")
    artist = _YT_TOPIC_RE.sub("", _clean_space(raw_channel)).strip()
    if artist.lower().endswith(" vevo"):
        artist = artist[:-5].strip()
    # If title looks like "Artist - Song" and channel is generic/VEVO/uploader, split cleanly.
    for sep in (" - ", " – ", " — "):
        if sep in title:
            left, right = title.split(sep, 1)
            left_s, right_s = left.strip(), right.strip()
            if left_s and right_s and (not artist or artist.lower() in left_s.lower() or "vevo" in raw_channel.lower()):
                artist = left_s
                title = right_s
            break
    return title or _clean_space(raw_title), artist


def _decode_jwt_exp(token: str) -> float:
    try:
        parts = token.split(".")
        if len(parts) < 2:
            return 0.0
        payload_b64 = parts[1] + "=" * (-len(parts[1]) % 4)
        payload = json.loads(base64.urlsafe_b64decode(payload_b64.encode("ascii")).decode("utf-8"))
        return float(payload.get("exp") or 0.0)
    except Exception:
        return 0.0


def _extract_yt_initial_data(html_text: str) -> dict[str, Any] | None:
    markers = ("var ytInitialData = ", "window[\"ytInitialData\"] = ", "ytInitialData = ")
    for marker in markers:
        pos = html_text.find(marker)
        if pos < 0:
            continue
        start = html_text.find("{", pos + len(marker))
        if start < 0:
            continue
        decoder = json.JSONDecoder()
        try:
            obj, _ = decoder.raw_decode(html_text, start)
            if isinstance(obj, dict):
                return obj
        except Exception:
            continue
    return None


class PlaylistImporter:
    """Zero-dependency playlist extractor for Spotify, Apple Music, and YouTube Music."""

    _HTTP_TIMEOUT = 10.0

    def __init__(
        self,
        logs: LogBuffer | None = None,
        http_fetch: HttpFetchFn | None = None,
        max_tracks: int | None = None,
        spotify_auth: Any | None = None,
    ) -> None:
        self.logs = logs
        self._http_fetch: HttpFetchFn = http_fetch or _default_http_fetch
        self.spotify_auth = spotify_auth
        cap = MAX_PLAYLIST_TRACKS if max_tracks is None else int(max_tracks or MAX_PLAYLIST_TRACKS)
        self.max_tracks = max(1, min(cap, 2000))
        self._apple_jwt: str = ""
        self._apple_jwt_exp: float = 0.0

    async def _fetch(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        return await netutil.run_blocking(
            self._http_fetch, method, url, headers, body, self._HTTP_TIMEOUT
        )

    async def extract(self, url: str) -> PlaylistResult:
        clean_url = (url or "").strip()
        platform = classify_playlist_url(clean_url)
        if platform == "spotify":
            return await self._extract_spotify(clean_url)
        if platform == "apple":
            return await self._extract_apple(clean_url)
        if platform == "youtube_music":
            return await self._extract_youtube_music(clean_url)
        raise ValueError(
            "Unsupported playlist URL. Supported: Spotify, Apple Music, and YouTube Music playlists."
        )

    async def read_link(self, url: str) -> dict[str, Any]:
        """Name the song or album behind a Spotify link, or the video behind a YouTube link."""
        headers = {"User-Agent": _BROWSER_UA, "Accept": "*/*"}
        if video_id := youtube_video_id(url):
            watch = urllib.parse.quote(f"https://www.youtube.com/watch?v={video_id}", safe="")
            status, _, raw = await self._fetch("GET", f"https://www.youtube.com/oembed?format=json&url={watch}", headers)
            info = json.loads(raw) if status == 200 else {}
            title, artists = _clean_youtube_title_artist(str(info.get("title") or ""), str(info.get("author_name") or ""))
            found = {"kind": "song", "title": title, "artists": artists, "duration": 0, "media_id": video_id}
        else:
            m = re.search(r"/(track|album)/([A-Za-z0-9]+)", url)
            if not m:
                raise ValueError("This link isn't supported.")
            status, _, raw = await self._fetch("GET", f"https://open.spotify.com/embed/{m.group(1)}/{m.group(2)}", headers)
            page = _NEXT_DATA_RE.search(raw.decode("utf-8", errors="replace")) if status == 200 else None
            props = (json.loads(page.group(1)).get("props") or {}).get("pageProps") or {} if page else {}
            entity = ((props.get("state") or {}).get("data") or {}).get("entity") or {}
            names = [str(a.get("name") or "") for a in entity.get("artists") or () if isinstance(a, dict)]
            found = {
                "kind": "song" if m.group(1) == "track" else "album",
                "title": _clean_space(entity.get("name")),
                "artists": _clean_space(", ".join(filter(None, names)) or entity.get("subtitle")),
                "duration": round(int(entity.get("duration") or 0) / 1000),
                "media_id": "",
            }
        if not found["title"]:
            raise ValueError("This link doesn't lead to a public song or album.")
        return found

    # ── Spotify Extractor (OAuth / sp_dc full pagination -> Public Embed fallback) ──

    @staticmethod
    def _parse_spotify_api_track(entry: Any) -> PlaylistTrack | None:
        """Parse both Dec 2026 Personal-tier ('item') and legacy ('track') playlist entry schemas."""
        if not isinstance(entry, dict):
            return None
        obj = entry.get("item")
        if isinstance(obj, dict) and isinstance(obj.get("track"), dict):
            obj = obj.get("track")
        if not isinstance(obj, dict):
            obj = entry.get("track")
        if not isinstance(obj, dict):
            return None
        item_type = str(obj.get("type") or "track").lower()
        if item_type and item_type != "track":
            return None
        title = _clean_space(obj.get("name"))
        if not title:
            return None
        artists_raw = obj.get("artists") or []
        names: list[str] = []
        if isinstance(artists_raw, list):
            for a in artists_raw:
                if isinstance(a, dict):
                    an = _clean_space(a.get("name"))
                    if an:
                        names.append(an)
        artists = ", ".join(names)
        album_obj = obj.get("album")
        album = _clean_space(album_obj.get("name")) if isinstance(album_obj, dict) else ""
        dur_ms = int(obj.get("duration_ms") or 0)
        dur = int(round(dur_ms / 1000.0)) if dur_ms > 0 else 0
        return PlaylistTrack(title=title, artists=artists, duration=dur, album=album)

    @staticmethod
    def _parse_pathfinder_track(entry: Any) -> PlaylistTrack | None:
        if not isinstance(entry, dict):
            return None
        data = (entry.get("itemV2") or {}).get("data") or entry.get("item") or {}
        if not isinstance(data, dict):
            return None
        typename = str(data.get("__typename") or "Track")
        if typename not in ("Track", "LocalTrack", ""):
            return None
        title = _clean_space(data.get("name"))
        if not title:
            return None
        artist_items = ((data.get("artists") or {}).get("items")) or []
        names: list[str] = []
        if isinstance(artist_items, list):
            for a in artist_items:
                if isinstance(a, dict):
                    prof = a.get("profile") or a
                    an = _clean_space(prof.get("name")) if isinstance(prof, dict) else ""
                    if an:
                        names.append(an)
        artists = ", ".join(names)
        album_obj = data.get("albumOfTrack") or {}
        album = _clean_space(album_obj.get("name")) if isinstance(album_obj, dict) else ""
        dur_obj = data.get("trackDuration") or data.get("duration") or {}
        dur_ms = int(dur_obj.get("totalMilliseconds") or 0) if isinstance(dur_obj, dict) else 0
        dur = int(round(dur_ms / 1000.0)) if dur_ms > 0 else 0
        return PlaylistTrack(title=title, artists=artists, duration=dur, album=album)

    async def _extract_spotify_api(
        self, url: str, playlist_id: str, token: Any
    ) -> PlaylistResult | None:
        headers = {
            "Authorization": f"Bearer {token.access_token}",
            "Accept": "application/json",
            "User-Agent": _BROWSER_UA,
        }
        if getattr(token, "client_token", ""):
            headers["client-token"] = token.client_token

        name = "Spotify Playlist"
        total_reported = 0

        # 1. Fetch playlist name & reported total count.
        meta_url = (
            f"https://api.spotify.com/v1/playlists/{playlist_id}"
            "?fields=name,items(total),tracks(total)"
        )
        m_status, _, m_raw = await self._fetch("GET", meta_url, headers)
        if m_status in (401, 403, 429):
            return None
        if m_status == 200 and m_raw:
            try:
                m_data = json.loads(m_raw.decode("utf-8", errors="replace"))
                name = _clean_space(m_data.get("name")) or name
                items_meta = m_data.get("items") or m_data.get("tracks") or {}
                if isinstance(items_meta, dict):
                    total_reported = int(items_meta.get("total") or 0)
            except Exception:
                pass

        # 2. Paginate playlist items (Dec 2026 '/items' endpoint, with legacy '/tracks' fallback).
        tracks: list[PlaylistTrack] = []
        endpoint_suffix = "items"
        next_url: str | None = (
            f"https://api.spotify.com/v1/playlists/{playlist_id}/{endpoint_suffix}"
            "?limit=100&offset=0&additional_types=track"
        )
        pages = 0
        max_pages = max(2, (self.max_tracks // 50) + 2)

        while next_url and len(tracks) < self.max_tracks and pages < max_pages:
            status, _, raw = await self._fetch("GET", next_url, headers)
            if status in (404, 405) and pages == 0 and endpoint_suffix == "items":
                endpoint_suffix = "tracks"
                next_url = (
                    f"https://api.spotify.com/v1/playlists/{playlist_id}/tracks"
                    "?limit=100&offset=0&additional_types=track"
                )
                continue
            if status != 200 or not raw:
                if pages == 0:
                    return None
                break
            pages += 1
            try:
                data = json.loads(raw.decode("utf-8", errors="replace"))
            except Exception:
                if pages == 0:
                    return None
                break

            page_total = int(data.get("total") or 0)
            if page_total > total_reported:
                total_reported = page_total
            items = data.get("items") or []
            if not isinstance(items, list) or not items:
                break

            for entry in items:
                tr = self._parse_spotify_api_track(entry)
                if tr is not None:
                    tracks.append(tr)
                    if len(tracks) >= self.max_tracks:
                        break

            nxt = data.get("next")
            next_url = str(nxt).strip() if isinstance(nxt, str) and nxt.strip() else None

        if not tracks:
            return None

        total_reported = max(total_reported, len(tracks))
        truncated = total_reported > len(tracks)
        cap_note = (
            f"Capped at {self.max_tracks} tracks out of {total_reported} (configured safety cap)."
            if truncated
            else ""
        )
        return PlaylistResult(
            platform="spotify",
            url=url,
            name=name,
            tracks=tracks,
            total_reported=total_reported,
            truncated=truncated,
            cap_note=cap_note,
        )

    async def _extract_spotify_pathfinder(
        self, url: str, playlist_id: str, token: Any
    ) -> PlaylistResult | None:
        if self.spotify_auth is None:
            return None
        hashes = await self.spotify_auth.get_pathfinder_hashes()
        h_playlist = hashes.get("fetchPlaylist") or ""
        h_contents = hashes.get("fetchPlaylistContents") or ""
        if not (h_playlist or h_contents):
            return None

        headers = {
            "Authorization": f"Bearer {token.access_token}",
            "Content-Type": "application/json;charset=UTF-8",
            "Accept": "application/json",
            "User-Agent": _BROWSER_UA,
            "Origin": "https://open.spotify.com",
            "Referer": "https://open.spotify.com/",
            "app-platform": "WebPlayer",
        }
        if getattr(token, "client_token", ""):
            headers["client-token"] = token.client_token

        uri = f"spotify:playlist:{playlist_id}"
        name = "Spotify Playlist"
        total_reported = 0
        tracks: list[PlaylistTrack] = []
        offset = 0
        page_limit = 100
        pages = 0
        max_pages = max(2, (self.max_tracks // page_limit) + 2)

        while len(tracks) < self.max_tracks and pages < max_pages:
            op_name = "fetchPlaylist" if (pages == 0 and h_playlist) else "fetchPlaylistContents"
            op_hash = h_playlist if op_name == "fetchPlaylist" else (h_contents or h_playlist)
            if not op_hash:
                break
            body = json.dumps(
                {
                    "variables": {
                        "uri": uri,
                        "offset": offset,
                        "limit": min(page_limit, self.max_tracks - len(tracks)),
                        "enableWatchFeedEntrypoint": False,
                    },
                    "operationName": op_name,
                    "extensions": {
                        "persistedQuery": {
                            "version": 1,
                            "sha256Hash": op_hash,
                        }
                    },
                }
            ).encode("utf-8")
            status, _, raw = await self._fetch(
                "POST",
                "https://api-partner.spotify.com/pathfinder/v2/query",
                headers,
                body,
            )
            if status != 200 or not raw:
                if pages == 0:
                    return None
                break
            pages += 1
            try:
                data = json.loads(raw.decode("utf-8", errors="replace"))
            except Exception:
                if pages == 0:
                    return None
                break

            pl = ((data.get("data") or {}).get("playlistV2")) or {}
            if not isinstance(pl, dict):
                break
            if pages == 1 and pl.get("name"):
                name = _clean_space(pl.get("name")) or name
            content = pl.get("content") or {}
            if not isinstance(content, dict):
                break
            tc = int(content.get("totalCount") or 0)
            if tc > total_reported:
                total_reported = tc
            items = content.get("items") or []
            if not isinstance(items, list) or not items:
                break
            for entry in items:
                tr = self._parse_pathfinder_track(entry)
                if tr is not None:
                    tracks.append(tr)
                    if len(tracks) >= self.max_tracks:
                        break
            offset += len(items)
            if total_reported and offset >= total_reported:
                break
            if len(items) < page_limit:
                break

        if not tracks:
            return None

        total_reported = max(total_reported, len(tracks))
        truncated = total_reported > len(tracks)
        cap_note = (
            f"Capped at {self.max_tracks} tracks out of {total_reported} (configured safety cap)."
            if truncated
            else ""
        )
        return PlaylistResult(
            platform="spotify",
            url=url,
            name=name,
            tracks=tracks,
            total_reported=total_reported,
            truncated=truncated,
            cap_note=cap_note,
        )

    async def _extract_spotify(self, url: str) -> PlaylistResult:
        m = _SPOTIFY_PLAYLIST_RE.search(url)
        if not m:
            raise ValueError("Invalid Spotify playlist URL")
        playlist_id = m.group(1)

        # 1. Try authenticated Spotify extraction first (OAuth -> sp_dc -> Client Credentials)
        #    for full pagination beyond the 100-track embed cap (and private playlists).
        auth_attempted = False
        if self.spotify_auth is not None:
            tokens = await self.spotify_auth.get_candidate_tokens()
            for tok in tokens:
                auth_attempted = True
                res = await self._extract_spotify_api(url, playlist_id, tok)
                if res is not None:
                    if self.logs:
                        self.logs.info(
                            "playlist",
                            f"Spotify playlist fetched via {tok.mode} ({len(res.tracks)}/{res.total_reported} tracks).",
                        )
                    return res
                if tok.mode == "sp_dc":
                    pf_res = await self._extract_spotify_pathfinder(url, playlist_id, tok)
                    if pf_res is not None:
                        if self.logs:
                            self.logs.info(
                                "playlist",
                                f"Spotify playlist fetched via sp_dc pathfinder ({len(pf_res.tracks)}/{pf_res.total_reported} tracks).",
                            )
                        return pf_res

        # 2. Fallback to public embed (__NEXT_DATA__, up to 100 tracks without auth).
        embed_url = f"https://open.spotify.com/embed/playlist/{playlist_id}"
        headers = {"User-Agent": _BROWSER_UA, "Accept": "text/html,application/xhtml+xml"}
        status, _, raw = await self._fetch("GET", embed_url, headers)
        if status != 200 or not raw:
            raise RuntimeError(f"Spotify playlist fetch failed (HTTP {status})")

        text = raw.decode("utf-8", errors="replace")
        nd = _NEXT_DATA_RE.search(text)
        if not nd:
            raise RuntimeError("Spotify embed page did not include playlist track data")
        try:
            data = json.loads(nd.group(1))
        except Exception as exc:
            raise RuntimeError(f"Failed parsing Spotify playlist JSON: {exc}") from exc

        entity = (
            (((data.get("props") or {}).get("pageProps") or {}).get("state") or {})
            .get("data", {})
            .get("entity")
            or {}
        )
        name = _clean_space(entity.get("name") or entity.get("title") or "Spotify Playlist")
        track_list = entity.get("trackList") or []
        if not isinstance(track_list, list):
            track_list = []

        tracks: list[PlaylistTrack] = []
        for item in track_list[: self.max_tracks]:
            if not isinstance(item, dict):
                continue
            title = _clean_space(item.get("title"))
            artists = _clean_space(item.get("subtitle"))
            if not title:
                continue
            dur_ms = int(item.get("duration") or 0)
            dur = int(round(dur_ms / 1000.0)) if dur_ms > 0 else 0
            tracks.append(PlaylistTrack(title=title, artists=artists, duration=dur))

        total_reported = int(entity.get("totalTracks") or len(track_list))
        cap_hit = len(track_list) >= 100 or total_reported > len(tracks)
        if cap_hit:
            cap_note = (
                "Fell back to Spotify public embed (100-track cap) because Spotify auth token was rejected; "
                "re-test Spotify in Setup & Settings."
                if auth_attempted
                else "Spotify public embed caps at 100 tracks. Connect Spotify OAuth or save your sp_dc cookie in Setup & Settings for full playlists."
            )
        else:
            cap_note = ""
        return PlaylistResult(
            platform="spotify",
            url=url,
            name=name,
            tracks=tracks,
            total_reported=max(total_reported, len(tracks)),
            truncated=cap_hit,
            cap_note=cap_note,
        )

    # ── Apple Music Public Playlist Extractor (AMP API paged + SSR fallback) ─

    async def _extract_apple(self, url: str) -> PlaylistResult:
        headers = {
            "User-Agent": _BROWSER_UA,
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-US,en;q=0.9",
        }
        status, _, raw = await self._fetch("GET", url, headers)
        if status != 200 or not raw:
            raise RuntimeError(f"Apple Music playlist fetch failed (HTTP {status})")
        html_text = raw.decode("utf-8", errors="replace")

        m = _APPLE_PLAYLIST_RE.search(url)
        storefront = (m.group(1) if m else "us").lower()
        playlist_id = m.group(2) if m else ""

        # Strategy 1: Public web-player JWT -> amp-api.music.apple.com (full pagination up to max_tracks).
        if playlist_id:
            jwt = await self._get_apple_web_jwt(html_text)
            if jwt:
                api_res = await self._fetch_apple_amp_playlist(
                    url, storefront, playlist_id, jwt
                )
                if api_res is not None and api_res.tracks:
                    return api_res

        # Strategy 2: Parse serialized-server-data embedded directly in the HTML page.
        ssr_res = self._parse_apple_ssr(url, html_text)
        if ssr_res is not None and ssr_res.tracks:
            return ssr_res

        # Strategy 3: Parse JSON-LD MusicPlaylist fallback.
        ld_res = self._parse_apple_json_ld(url, html_text)
        if ld_res is not None and ld_res.tracks:
            return ld_res

        raise RuntimeError("No tracks found in Apple Music playlist (playlist may be private)")

    async def _get_apple_web_jwt(self, html_text: str) -> str:
        now = time.time()
        if self._apple_jwt and now < (self._apple_jwt_exp - 60.0):
            return self._apple_jwt
        jm = _APPLE_JS_BUNDLE_RE.search(html_text)
        if not jm:
            return ""
        bundle_url = f"https://music.apple.com{jm.group(1)}"
        try:
            status, _, js_raw = await self._fetch(
                "GET", bundle_url, {"User-Agent": _BROWSER_UA, "Accept": "*/*"}
            )
            if status != 200 or not js_raw:
                return ""
            js_text = js_raw.decode("utf-8", errors="replace")
            tm = _APPLE_JWT_RE.search(js_text)
            if not tm:
                return ""
            tok = tm.group(0)
            exp = _decode_jwt_exp(tok)
            self._apple_jwt = tok
            self._apple_jwt_exp = exp if exp > now else (now + 3600.0)
            return tok
        except Exception:
            return ""

    async def _fetch_apple_amp_playlist(
        self, orig_url: str, storefront: str, playlist_id: str, jwt: str
    ) -> PlaylistResult | None:
        api_headers = {
            "Authorization": f"Bearer {jwt}",
            "Origin": "https://music.apple.com",
            "Referer": "https://music.apple.com/",
            "Accept": "application/json",
            "User-Agent": _BROWSER_UA,
        }
        # Fetch playlist name + first page of tracks.
        meta_url = f"https://amp-api.music.apple.com/v1/catalog/{storefront}/playlists/{playlist_id}"
        name = "Apple Music Playlist"
        tracks: list[PlaylistTrack] = []
        next_href: str | None = (
            f"/v1/catalog/{storefront}/playlists/{playlist_id}/tracks?limit=100"
        )

        try:
            st, _, raw = await self._fetch("GET", meta_url, api_headers)
            if st == 200 and raw:
                meta = json.loads(raw.decode("utf-8", errors="replace"))
                d0 = (meta.get("data") or [{}])[0]
                if isinstance(d0, dict):
                    name = _clean_space(
                        (d0.get("attributes") or {}).get("name") or name
                    )
                    rel_tracks = ((d0.get("relationships") or {}).get("tracks")) or {}
                    if isinstance(rel_tracks, dict) and rel_tracks.get("data"):
                        for item in rel_tracks["data"]:
                            tr = self._apple_amp_item_to_track(item)
                            if tr is not None:
                                tracks.append(tr)
                                if len(tracks) >= self.max_tracks:
                                    break
                        next_href = rel_tracks.get("next")
        except Exception:
            return None

        pages = 0
        truncated = False
        while next_href and len(tracks) < self.max_tracks and pages < 10:
            pages += 1
            page_url = (
                next_href
                if next_href.startswith("http")
                else f"https://amp-api.music.apple.com{next_href}"
            )
            try:
                st, _, raw = await self._fetch("GET", page_url, api_headers)
                if st != 200 or not raw:
                    break
                payload = json.loads(raw.decode("utf-8", errors="replace"))
                items = payload.get("data") or []
                if not isinstance(items, list) or not items:
                    break
                for item in items:
                    tr = self._apple_amp_item_to_track(item)
                    if tr is not None:
                        tracks.append(tr)
                        if len(tracks) >= self.max_tracks:
                            truncated = bool(payload.get("next")) or len(items) > 0
                            break
                next_href = payload.get("next")
            except Exception:
                break

        if next_href and len(tracks) >= self.max_tracks:
            truncated = True
        cap_note = (
            f"Playlist capped at {self.max_tracks} tracks per import."
            if truncated
            else ""
        )
        return PlaylistResult(
            platform="apple",
            url=orig_url,
            name=name,
            tracks=tracks,
            total_reported=len(tracks),
            truncated=truncated,
            cap_note=cap_note,
        )

    @staticmethod
    def _apple_amp_item_to_track(item: Any) -> PlaylistTrack | None:
        if not isinstance(item, dict):
            return None
        attrs = item.get("attributes") or {}
        if not isinstance(attrs, dict):
            return None
        title = _clean_space(attrs.get("name"))
        artists = _clean_space(attrs.get("artistName"))
        if not title:
            return None
        dur_ms = int(attrs.get("durationInMillis") or 0)
        dur = int(round(dur_ms / 1000.0)) if dur_ms > 0 else 0
        album = _clean_space(attrs.get("albumName"))
        return PlaylistTrack(title=title, artists=artists, duration=dur, album=album)

    def _parse_apple_ssr(self, orig_url: str, html_text: str) -> PlaylistResult | None:
        m = _APPLE_SSR_RE.search(html_text)
        if not m:
            return None
        try:
            root = json.loads(m.group(1))
        except Exception:
            return None

        name = "Apple Music Playlist"
        tracks: list[PlaylistTrack] = []
        seen: set[tuple[str, str]] = set()

        def _walk(node: Any) -> None:
            nonlocal name
            if len(tracks) >= self.max_tracks:
                return
            if isinstance(node, list):
                for el in node:
                    _walk(el)
                return
            if not isinstance(node, dict):
                return
            nid = str(node.get("id") or "")
            if nid.startswith("playlist-detail-header") or node.get("itemKind") == "playlistHeader":
                cand_name = _clean_space(node.get("title") or node.get("name"))
                if cand_name:
                    name = cand_name
            if nid.startswith("track-lockup") or node.get("itemKind") == "trackLockup":
                title = _clean_space(node.get("title"))
                artist = _clean_space(node.get("artistName"))
                if not artist:
                    sub_links = node.get("subtitleLinks") or []
                    if isinstance(sub_links, list):
                        parts = [
                            _clean_space(sl.get("title"))
                            for sl in sub_links
                            if isinstance(sl, dict) and sl.get("title")
                        ]
                        artist = ", ".join(p for p in parts if p)
                if title:
                    key = (title.lower(), artist.lower())
                    if key not in seen:
                        seen.add(key)
                        dur_ms = int(node.get("duration") or 0)
                        dur = int(round(dur_ms / 1000.0)) if dur_ms > 1000 else int(dur_ms)
                        tracks.append(PlaylistTrack(title=title, artists=artist, duration=dur))
                return
            for v in node.values():
                if isinstance(v, (dict, list)):
                    _walk(v)

        _walk(root)
        if not tracks:
            return None
        return PlaylistResult(
            platform="apple",
            url=orig_url,
            name=name,
            tracks=tracks,
            total_reported=len(tracks),
            truncated=len(tracks) >= self.max_tracks,
            cap_note=(
                f"Playlist capped at {self.max_tracks} tracks per import."
                if len(tracks) >= self.max_tracks
                else ""
            ),
        )

    def _parse_apple_json_ld(self, orig_url: str, html_text: str) -> PlaylistResult | None:
        for m in _JSON_LD_RE.finditer(html_text):
            try:
                obj = json.loads(m.group(1))
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            raw_tracks = obj.get("track") or []
            if not isinstance(raw_tracks, list) or not raw_tracks:
                continue
            name = _clean_space(obj.get("name") or "Apple Music Playlist")
            tracks: list[PlaylistTrack] = []
            for item in raw_tracks[: self.max_tracks]:
                if not isinstance(item, dict):
                    continue
                title = _clean_space(item.get("name"))
                by = item.get("byArtist")
                if isinstance(by, list):
                    artist = ", ".join(
                        _clean_space(a.get("name") if isinstance(a, dict) else a)
                        for a in by
                        if a
                    )
                elif isinstance(by, dict):
                    artist = _clean_space(by.get("name"))
                else:
                    artist = _clean_space(by)
                if title:
                    tracks.append(PlaylistTrack(title=title, artists=artist))
            if tracks:
                return PlaylistResult(
                    platform="apple",
                    url=orig_url,
                    name=name,
                    tracks=tracks,
                    total_reported=len(tracks),
                )
        return None

    # ── YouTube Music / YouTube Playlist Extractor (Paged via Innertube) ─────

    async def _extract_youtube_music(self, url: str) -> PlaylistResult:
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        list_id = (qs.get("list") or [""])[0].strip()
        if not list_id:
            raise ValueError("YouTube Music playlist URL is missing 'list=' parameter")

        # Strategy 1: YouTube Music WEB_REMIX Innertube browse API (clean song + artist metadata).
        ytm_res = await self._fetch_ytm_innertube(url, list_id)
        if ytm_res is not None and ytm_res.tracks:
            return ytm_res

        # Strategy 2: Standard YouTube playlist HTML + WEB continuation fallback.
        yt_res = await self._fetch_youtube_html_playlist(url, list_id)
        if yt_res is not None and yt_res.tracks:
            return yt_res

        raise RuntimeError(
            "No tracks found in YouTube Music playlist (ensure the playlist is Public or Unlisted)"
        )

    async def _fetch_ytm_innertube(
        self, orig_url: str, list_id: str
    ) -> PlaylistResult | None:
        browse_id = list_id if list_id.startswith("VL") else f"VL{list_id}"
        ctx = {
            "client": {
                "clientName": "WEB_REMIX",
                "clientVersion": "1.20260101.01.00",
                "hl": "en",
                "gl": "US",
            }
        }
        headers = {
            "Content-Type": "application/json",
            "User-Agent": _BROWSER_UA,
            "Origin": "https://music.youtube.com",
            "Referer": "https://music.youtube.com/",
        }
        body = json.dumps({"context": ctx, "browseId": browse_id}).encode("utf-8")
        try:
            st, _, raw = await self._fetch(
                "POST", "https://music.youtube.com/youtubei/v1/browse?prettyPrint=false", headers, body
            )
            if st != 200 or not raw:
                return None
            data = json.loads(raw.decode("utf-8", errors="replace"))
        except Exception:
            return None

        name = self._extract_ytm_playlist_name(data) or "YouTube Music Playlist"
        tracks: list[PlaylistTrack] = []
        cont = self._collect_ytm_tracks_and_continuation(data, tracks)

        pages = 0
        truncated = False
        while cont and len(tracks) < self.max_tracks and pages < 10:
            pages += 1
            c_url = (
                "https://music.youtube.com/youtubei/v1/browse?"
                + urllib.parse.urlencode({"continuation": cont, "prettyPrint": "false"})
            )
            c_body = json.dumps({"context": ctx, "continuation": cont}).encode("utf-8")
            try:
                st, _, raw = await self._fetch("POST", c_url, headers, c_body)
                if st != 200 or not raw:
                    break
                cdata = json.loads(raw.decode("utf-8", errors="replace"))
                before = len(tracks)
                cont = self._collect_ytm_tracks_and_continuation(cdata, tracks)
                if len(tracks) == before:
                    break
            except Exception:
                break

        if cont and len(tracks) >= self.max_tracks:
            truncated = True
        cap_note = (
            f"Playlist capped at {self.max_tracks} tracks per import."
            if truncated
            else ""
        )
        return PlaylistResult(
            platform="youtube_music",
            url=orig_url,
            name=name,
            tracks=tracks,
            total_reported=len(tracks),
            truncated=truncated,
            cap_note=cap_note,
        )

    @staticmethod
    def _extract_ytm_playlist_name(data: Any) -> str:
        header = data.get("header") if isinstance(data, dict) else None
        if isinstance(header, dict):
            for key in (
                "musicDetailHeaderRenderer",
                "musicEditablePlaylistDetailHeaderRenderer",
                "musicResponsiveHeaderRenderer",
            ):
                node = header.get(key)
                if isinstance(node, dict):
                    if "header" in node and isinstance(node["header"], dict):
                        inner = next(iter(node["header"].values()), None)
                        if isinstance(inner, dict):
                            node = inner
                    runs = (node.get("title") or {}).get("runs") or []
                    if runs and isinstance(runs[0], dict):
                        t = _clean_space(runs[0].get("text"))
                        if t:
                            return t
        # Two-column layout (2025/2026 YTM desktop layout)
        if isinstance(data, dict):
            contents = data.get("contents") or {}
            two_col = contents.get("twoColumnBrowseResultsRenderer") or {}
            tabs = two_col.get("tabs") or []
            if tabs and isinstance(tabs[0], dict):
                sec = (
                    ((tabs[0].get("tabRenderer") or {}).get("content") or {})
                    .get("sectionListRenderer", {})
                    .get("contents")
                    or []
                )
                for item in sec:
                    if isinstance(item, dict) and "musicResponsiveHeaderRenderer" in item:
                        runs = (
                            (item["musicResponsiveHeaderRenderer"].get("title") or {}).get("runs")
                            or []
                        )
                        if runs and isinstance(runs[0], dict):
                            t = _clean_space(runs[0].get("text"))
                            if t:
                                return t
        return ""

    def _collect_ytm_tracks_and_continuation(
        self, node: Any, out: list[PlaylistTrack]
    ) -> str:
        next_cont = ""

        def _walk(cur: Any) -> None:
            nonlocal next_cont
            if isinstance(cur, list):
                for el in cur:
                    _walk(el)
                return
            if not isinstance(cur, dict):
                return

            if "musicResponsiveListItemRenderer" in cur:
                if len(out) < self.max_tracks:
                    tr = self._parse_ytm_row(cur["musicResponsiveListItemRenderer"])
                    if tr is not None:
                        out.append(tr)
                return

            if "nextContinuationData" in cur and isinstance(cur["nextContinuationData"], dict):
                tok = str(cur["nextContinuationData"].get("continuation") or "").strip()
                if tok and not next_cont:
                    next_cont = tok
            if "continuationCommand" in cur and isinstance(cur["continuationCommand"], dict):
                tok = str(cur["continuationCommand"].get("token") or "").strip()
                if tok and not next_cont:
                    next_cont = tok

            for v in cur.values():
                if isinstance(v, (dict, list)):
                    _walk(v)

        _walk(node)
        return next_cont

    @staticmethod
    def _parse_ytm_row(row: dict[str, Any]) -> PlaylistTrack | None:
        flex = row.get("flexColumns") or []
        if not isinstance(flex, list) or not flex:
            return None

        def _col_runs(idx: int) -> list[dict[str, Any]]:
            if idx >= len(flex) or not isinstance(flex[idx], dict):
                return []
            r = flex[idx].get("musicResponsiveListItemFlexColumnRenderer") or {}
            runs = (r.get("text") or {}).get("runs") or []
            return [x for x in runs if isinstance(x, dict)]

        title_runs = _col_runs(0)
        title = _clean_space("".join(str(r.get("text") or "") for r in title_runs))
        if not title:
            return None

        artist_runs = _col_runs(1)
        linked_artists: list[str] = []
        plain_artists: list[str] = []
        for r in artist_runs:
            txt = _clean_space(r.get("text"))
            if not txt or txt in {"•", "·", "&", ",", "/"}:
                continue
            if _CLOCK_RE.match(txt) or _VIEWS_RE.match(txt) or _YEAR_RE.match(txt):
                continue
            if txt.lower() in {"song", "video", "episode"}:
                continue
            nav = r.get("navigationEndpoint") or {}
            browse = nav.get("browseEndpoint") or {}
            page_type = (
                ((browse.get("browseEndpointContextSupportedConfigs") or {})
                 .get("browseEndpointContextMusicConfig") or {})
                .get("pageType")
                or ""
            )
            if "ARTIST" in page_type or "USER_CHANNEL" in page_type:
                linked_artists.append(_YT_TOPIC_RE.sub("", txt).strip())
            elif "ALBUM" not in page_type:
                plain_artists.append(_YT_TOPIC_RE.sub("", txt).strip())

        artists_list = linked_artists or plain_artists[:2]
        artists = ", ".join(dict.fromkeys(a for a in artists_list if a))

        dur = 0
        fixed = row.get("fixedColumns") or []
        if isinstance(fixed, list):
            for fc in fixed:
                if not isinstance(fc, dict):
                    continue
                fr = fc.get("musicResponsiveListItemFixedColumnRenderer") or {}
                runs = (fr.get("text") or {}).get("runs") or []
                for r in runs:
                    if isinstance(r, dict):
                        sec = _parse_clock_seconds(r.get("text"))
                        if sec > 0:
                            dur = sec
                            break

        return PlaylistTrack(title=title, artists=artists, duration=dur)

    async def _fetch_youtube_html_playlist(
        self, orig_url: str, list_id: str
    ) -> PlaylistResult | None:
        yt_url = f"https://www.youtube.com/playlist?list={urllib.parse.quote(list_id)}"
        headers = {
            "User-Agent": _BROWSER_UA,
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-US,en;q=0.9",
        }
        try:
            st, _, raw = await self._fetch("GET", yt_url, headers)
            if st != 200 or not raw:
                return None
            data = _extract_yt_initial_data(raw.decode("utf-8", errors="replace"))
            if data is None:
                return None
        except Exception:
            return None

        name = _clean_space(
            (((data.get("metadata") or {}).get("playlistMetadataRenderer") or {}).get("title"))
            or "YouTube Playlist"
        )
        tracks: list[PlaylistTrack] = []
        cont = self._collect_youtube_web_tracks(data, tracks)

        web_ctx = {
            "client": {
                "clientName": "WEB",
                "clientVersion": "2.20260101.01.00",
                "hl": "en",
                "gl": "US",
            }
        }
        api_headers = {
            "Content-Type": "application/json",
            "User-Agent": _BROWSER_UA,
            "Origin": "https://www.youtube.com",
            "Referer": yt_url,
        }
        pages = 0
        truncated = False
        while cont and len(tracks) < self.max_tracks and pages < 10:
            pages += 1
            c_body = json.dumps({"context": web_ctx, "continuation": cont}).encode("utf-8")
            try:
                st, _, raw = await self._fetch(
                    "POST",
                    "https://www.youtube.com/youtubei/v1/browse?prettyPrint=false",
                    api_headers,
                    c_body,
                )
                if st != 200 or not raw:
                    break
                cdata = json.loads(raw.decode("utf-8", errors="replace"))
                before = len(tracks)
                cont = self._collect_youtube_web_tracks(cdata, tracks)
                if len(tracks) == before:
                    break
            except Exception:
                break

        if cont and len(tracks) >= self.max_tracks:
            truncated = True
        cap_note = (
            f"Playlist capped at {self.max_tracks} tracks per import."
            if truncated
            else ""
        )
        return PlaylistResult(
            platform="youtube_music",
            url=orig_url,
            name=name,
            tracks=tracks,
            total_reported=len(tracks),
            truncated=truncated,
            cap_note=cap_note,
        )

    def _collect_youtube_web_tracks(
        self, node: Any, out: list[PlaylistTrack]
    ) -> str:
        next_cont = ""

        def _walk(cur: Any) -> None:
            nonlocal next_cont
            if isinstance(cur, list):
                for el in cur:
                    _walk(el)
                return
            if not isinstance(cur, dict):
                return

            if "playlistVideoRenderer" in cur and isinstance(cur["playlistVideoRenderer"], dict):
                if len(out) < self.max_tracks:
                    vr = cur["playlistVideoRenderer"]
                    t_runs = (vr.get("title") or {}).get("runs") or []
                    raw_title = (
                        "".join(str(r.get("text") or "") for r in t_runs if isinstance(r, dict))
                        or str((vr.get("title") or {}).get("simpleText") or "")
                    )
                    b_runs = (vr.get("shortBylineText") or {}).get("runs") or []
                    raw_channel = "".join(
                        str(r.get("text") or "") for r in b_runs if isinstance(r, dict)
                    )
                    title, artist = _clean_youtube_title_artist(raw_title, raw_channel)
                    if title and title.lower() not in {"[deleted video]", "[private video]"}:
                        dur = int(vr.get("lengthSeconds") or 0)
                        out.append(PlaylistTrack(title=title, artists=artist, duration=dur))
                return

            if "continuationCommand" in cur and isinstance(cur["continuationCommand"], dict):
                tok = str(cur["continuationCommand"].get("token") or "").strip()
                if tok and not next_cont:
                    next_cont = tok

            for v in cur.values():
                if isinstance(v, (dict, list)):
                    _walk(v)

        _walk(node)
        return next_cont
