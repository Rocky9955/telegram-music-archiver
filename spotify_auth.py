from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
import secrets
import struct
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable

import netutil
from config import ConfigManager
from harvester import LogBuffer

HttpFetchFn = Callable[
    [str, str, dict[str, str], bytes | None, float],
    tuple[int, dict[str, str], bytes],
]

_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_SPOTIFY_HOME_URL = "https://open.spotify.com/"
_SPOTIFY_SERVER_TIME_URL = "https://open.spotify.com/api/server-time"
_SPOTIFY_WEB_TOKEN_URL = "https://open.spotify.com/api/token"
_SPOTIFY_CLIENT_TOKEN_URL = "https://clienttoken.spotify.com/v1/clienttoken"
_SPOTIFY_ME_URL = "https://api.spotify.com/v1/me"

# Community-maintained mirror of Spotify Web Player TOTP secrets (best-effort fallback when JS scraping changes).
_TOTP_SECRET_FEED_URLS = (
    "https://raw.githubusercontent.com/xyloflake/spot-secrets-go/main/secrets/secretDict.json",
    "https://raw.githubusercontent.com/Thereallo1026/spotify-secrets/refs/heads/main/secrets/secrets.json",
)

_SESSION_SCRIPT_RE = re.compile(
    r'<script[^>]+id=["\']session["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_WEB_PLAYER_JS_RE = re.compile(
    r'["\'](https://open\.spotifycdn\.com/cdn/build/web-player/web-player\.[A-Za-z0-9._-]+\.js)["\']'
)
_APP_VER_RE = re.compile(r'clientVersion["\']?\s*[:=]\s*["\']([0-9]+\.[0-9]+\.[0-9]+[^"\']*)["\']')
_PERSISTED_QUERY_RE = re.compile(
    r'["\'](fetchPlaylist(?:Contents)?)["\']\s*,\s*["\']query["\']\s*,\s*["\']([0-9a-f]{64})["\']'
)
_PERSISTED_QUERY_OBJ_RE = re.compile(
    r'operationName["\']?\s*:\s*["\'](fetchPlaylist(?:Contents)?)["\'][^}]{0,220}sha256Hash["\']?\s*:\s*["\']([0-9a-f]{64})["\']'
)
# Matches versioned XOR secret map objects in Spotify's web-player JS bundle, e.g. {secret:"...",version:61}
_JS_TOTP_OBJ_RE = re.compile(
    r'\{[^{}]{0,40}secret\s*:\s*["\']([^"\']{8,80})["\']\s*,\s*version\s*:\s*(\d{1,3})[^{}]{0,40}\}'
)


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
            return int(resp.status), resp_headers, resp.read(8 * 1024 * 1024)
    except urllib.error.HTTPError as exc:
        resp_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        data = b""
        try:
            data = exc.read(512 * 1024)
        except Exception:
            pass
        return int(exc.code), resp_headers, data


def derive_spotify_totp_secret(raw_secret: str | list[int] | bytes) -> bytes:
    """Derive raw HMAC-SHA1 key bytes from Spotify's XOR-obfuscated TOTP secret."""
    if isinstance(raw_secret, bytes):
        ords = list(raw_secret)
    elif isinstance(raw_secret, list):
        ords = [int(x) for x in raw_secret]
    else:
        ords = [ord(ch) for ch in str(raw_secret)]
    transformed = [val ^ ((idx % 33) + 9) for idx, val in enumerate(ords)]
    joined_digits = "".join(str(v) for v in transformed)
    return joined_digits.encode("utf-8")


def generate_totp(secret_bytes: bytes, timestamp_sec: float | None = None, step: int = 30, digits: int = 6) -> str:
    """Generate a standard RFC 6238 HMAC-SHA1 TOTP code without external dependencies."""
    ts = time.time() if timestamp_sec is None else float(timestamp_sec)
    counter = int(ts // step)
    msg = struct.pack(">Q", counter)
    digest = hmac.new(secret_bytes, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code_int = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    return str(code_int % (10**digits)).zfill(digits)


@dataclass(frozen=True)
class SpotifyToken:
    access_token: str
    expires_at: float
    mode: str  # "sp_dc"
    client_id: str = ""
    client_token: str = ""


class SpotifyAuthManager:
    """Persistent Spotify sp_dc Web-Player session cookie token manager."""

    _HTTP_TIMEOUT = 10.0
    _TOTP_CACHE_TTL = 6 * 3600.0

    def __init__(
        self,
        config_mgr: ConfigManager,
        logs: LogBuffer | None = None,
        http_fetch: HttpFetchFn | None = None,
    ) -> None:
        self.config_mgr = config_mgr
        self.logs = logs
        self._http_fetch: HttpFetchFn = http_fetch or _default_http_fetch
        self._lock = asyncio.Lock()

        # In-memory token cache (automatically refetched after restarts from persisted config.json).
        self._sp_dc_token: SpotifyToken | None = None

        # Cached live web-player metadata (TOTP secrets + Pathfinder persisted query hashes).
        self._totp_secrets: list[tuple[int, bytes]] = []
        self._totp_fetched_at: float = 0.0
        self._pathfinder_hashes: dict[str, str] = {}
        self._web_client_version: str = "1.2.60.0"

    def invalidate_cache(self) -> None:
        self._sp_dc_token = None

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

    # ── Persistent sp_dc Web-Player Cookie Exchange ───────────────────────────

    async def _discover_web_player_assets(self, sp_dc: str = "") -> tuple[SpotifyToken | None, list[tuple[int, bytes]]]:
        """Inspect open.spotify.com for an inline session token, live TOTP secrets, and Pathfinder hashes."""
        headers = {
            "User-Agent": _BROWSER_UA,
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-US,en;q=0.9",
        }
        if sp_dc:
            headers["Cookie"] = f"sp_dc={sp_dc}"

        inline_token: SpotifyToken | None = None
        secrets_found: list[tuple[int, bytes]] = []

        status, _, raw = await self._fetch("GET", _SPOTIFY_HOME_URL, headers)
        html_text = raw.decode("utf-8", errors="replace") if status == 200 and raw else ""

        if html_text:
            # 1. Check for inline authenticated session JSON first (zero TOTP needed when present).
            sm = _SESSION_SCRIPT_RE.search(html_text)
            if sm:
                try:
                    sess = json.loads(sm.group(1))
                    tok = str(sess.get("accessToken") or "").strip()
                    is_anon = bool(sess.get("isAnonymous", True))
                    exp_ms = int(sess.get("accessTokenExpirationTimestampMs") or 0)
                    cid = str(sess.get("clientId") or "").strip()
                    if tok and not is_anon:
                        ttl = max(60.0, (exp_ms / 1000.0) - time.time()) if exp_ms > 0 else 1800.0
                        inline_token = SpotifyToken(
                            access_token=tok,
                            expires_at=time.monotonic() + ttl,
                            mode="sp_dc",
                            client_id=cid,
                        )
                except Exception:
                    pass

            # 2. Fetch live web-player JS bundle to extract TOTP secrets + Pathfinder persisted query hashes.
            jm = _WEB_PLAYER_JS_RE.search(html_text)
            if jm:
                js_status, _, js_raw = await self._fetch(
                    "GET",
                    jm.group(1),
                    {"User-Agent": _BROWSER_UA, "Accept": "*/*"},
                )
                if js_status == 200 and js_raw:
                    js_text = js_raw.decode("utf-8", errors="replace")
                    vm = _APP_VER_RE.search(js_text)
                    if vm:
                        self._web_client_version = vm.group(1)
                    for op, h in _PERSISTED_QUERY_RE.findall(js_text):
                        self._pathfinder_hashes[op] = h
                    for op, h in _PERSISTED_QUERY_OBJ_RE.findall(js_text):
                        self._pathfinder_hashes.setdefault(op, h)
                    seen_vers: set[int] = set()
                    for raw_sec, ver_s in _JS_TOTP_OBJ_RE.findall(js_text):
                        ver = int(ver_s)
                        if ver not in seen_vers:
                            seen_vers.add(ver)
                            secrets_found.append((ver, derive_spotify_totp_secret(raw_sec)))
                    secrets_found.sort(key=lambda pair: pair[0], reverse=True)

        # 3. Fallback to community-maintained TOTP secret JSON feeds if bundle regex matched nothing.
        if not secrets_found:
            for feed_url in _TOTP_SECRET_FEED_URLS:
                fs, _, fraw = await self._fetch(
                    "GET",
                    feed_url,
                    {"User-Agent": _BROWSER_UA, "Accept": "application/json"},
                )
                if fs != 200 or not fraw:
                    continue
                try:
                    parsed = json.loads(fraw.decode("utf-8", errors="replace"))
                except Exception:
                    continue
                extracted = self._parse_secret_feed(parsed)
                if extracted:
                    secrets_found = extracted
                    break

        if secrets_found:
            self._totp_secrets = secrets_found
            self._totp_fetched_at = time.monotonic()

        return inline_token, secrets_found

    @staticmethod
    def _parse_secret_feed(parsed: Any) -> list[tuple[int, bytes]]:
        out: list[tuple[int, bytes]] = []
        if isinstance(parsed, dict):
            for k, v in parsed.items():
                if not str(k).isdigit():
                    continue
                ver = int(k)
                if isinstance(v, (list, str)):
                    out.append((ver, derive_spotify_totp_secret(v)))
        elif isinstance(parsed, list):
            for entry in parsed:
                if not isinstance(entry, dict):
                    continue
                ver_raw = entry.get("version")
                sec_raw = entry.get("secret")
                if ver_raw is not None and sec_raw:
                    try:
                        out.append((int(ver_raw), derive_spotify_totp_secret(sec_raw)))
                    except Exception:
                        continue
        out.sort(key=lambda pair: pair[0], reverse=True)
        return out

    async def _fetch_server_time(self) -> float:
        status, _, raw = await self._fetch(
            "GET",
            _SPOTIFY_SERVER_TIME_URL,
            {"User-Agent": _BROWSER_UA, "Accept": "application/json"},
        )
        if status == 200 and raw:
            try:
                data = json.loads(raw.decode("utf-8", errors="replace"))
                st = float(data.get("serverTime") or 0)
                if st > 1_000_000_000:
                    return st / 1000.0 if st > 10_000_000_000 else st
            except Exception:
                pass
        return time.time()

    async def _fetch_client_token(self, client_id: str) -> str:
        if not client_id:
            return ""
        payload = json.dumps(
            {
                "client_data": {
                    "client_version": self._web_client_version,
                    "client_id": client_id,
                    "js_sdk_data": {
                        "device_brand": "unknown",
                        "device_model": "unknown",
                        "os": "windows",
                        "os_version": "NT 10.0",
                        "device_id": secrets.token_hex(16),
                        "device_type": "computer",
                    },
                }
            }
        ).encode("utf-8")
        status, _, raw = await self._fetch(
            "POST",
            _SPOTIFY_CLIENT_TOKEN_URL,
            {
                "User-Agent": _BROWSER_UA,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            payload,
        )
        if status == 200 and raw:
            try:
                data = json.loads(raw.decode("utf-8", errors="replace"))
                return str(((data.get("granted_token") or {}).get("token")) or "").strip()
            except Exception:
                pass
        return ""

    async def get_sp_dc_token(self, force_refresh: bool = False) -> SpotifyToken | None:
        cfg = self.config_mgr.config
        sp_dc = (cfg.spotify_sp_dc or "").strip()
        if not sp_dc:
            return None
        now = time.monotonic()
        if not force_refresh and self._sp_dc_token and now < (self._sp_dc_token.expires_at - 60.0):
            return self._sp_dc_token

        async with self._lock:
            now = time.monotonic()
            if not force_refresh and self._sp_dc_token and now < (self._sp_dc_token.expires_at - 60.0):
                return self._sp_dc_token

            secrets_list = self._totp_secrets
            need_discover = force_refresh or not secrets_list or (now - self._totp_fetched_at) > self._TOTP_CACHE_TTL
            if need_discover:
                inline_tok, discovered = await self._discover_web_player_assets(sp_dc=sp_dc)
                if inline_tok is not None:
                    ct = await self._fetch_client_token(inline_tok.client_id)
                    self._sp_dc_token = SpotifyToken(
                        access_token=inline_tok.access_token,
                        expires_at=inline_tok.expires_at,
                        mode="sp_dc",
                        client_id=inline_tok.client_id,
                        client_token=ct,
                    )
                    return self._sp_dc_token
                secrets_list = discovered

            if not secrets_list:
                if self.logs:
                    self.logs.warn("spotify", "Could not discover Spotify Web Player TOTP secret for sp_dc exchange.")
                return None

            server_ts = await self._fetch_server_time()
            local_ts = time.time()

            for ver, sec_bytes in secrets_list[:4]:
                totp_local = generate_totp(sec_bytes, local_ts)
                totp_server = generate_totp(sec_bytes, server_ts)
                qs = urllib.parse.urlencode(
                    {
                        "reason": "init",
                        "productType": "web-player",
                        "totp": totp_local,
                        "totpServer": totp_server,
                        "totpVer": str(ver),
                    }
                )
                status, _, raw = await self._fetch(
                    "GET",
                    f"{_SPOTIFY_WEB_TOKEN_URL}?{qs}",
                    {
                        "User-Agent": _BROWSER_UA,
                        "Accept": "application/json",
                        "Cookie": f"sp_dc={sp_dc}",
                        "Referer": "https://open.spotify.com/",
                        "Origin": "https://open.spotify.com",
                    },
                )
                if status != 200 or not raw:
                    continue
                try:
                    data = json.loads(raw.decode("utf-8", errors="replace"))
                except Exception:
                    continue
                tok = str(data.get("accessToken") or "").strip()
                if not tok or bool(data.get("isAnonymous", False)):
                    if self.logs:
                        self.logs.warn("spotify", "Spotify rejected sp_dc cookie (returned anonymous session). Re-copy sp_dc.")
                    return None
                exp_ms = int(data.get("accessTokenExpirationTimestampMs") or 0)
                ttl = max(60.0, (exp_ms / 1000.0) - time.time()) if exp_ms > 0 else 1800.0
                cid = str(data.get("clientId") or "").strip()
                ct = await self._fetch_client_token(cid)
                self._sp_dc_token = SpotifyToken(
                    access_token=tok,
                    expires_at=time.monotonic() + ttl,
                    mode="sp_dc",
                    client_id=cid,
                    client_token=ct,
                )
                return self._sp_dc_token

            if self.logs:
                self.logs.warn("spotify", "Spotify sp_dc token exchange failed (TOTP rejected or cookie expired).")
            return None

    async def get_pathfinder_hashes(self) -> dict[str, str]:
        if not self._pathfinder_hashes:
            await self._discover_web_player_assets(sp_dc=self.config_mgr.config.spotify_sp_dc)
        return dict(self._pathfinder_hashes)

    async def get_candidate_tokens(self) -> list[SpotifyToken]:
        """Return active Spotify sp_dc session token when configured."""
        sp_dc_tok = await self.get_sp_dc_token()
        return [sp_dc_tok] if sp_dc_tok is not None else []

    async def _fetch_profile_display(self, access_token: str) -> str:
        status, _, raw = await self._fetch(
            "GET",
            _SPOTIFY_ME_URL,
            {
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json",
                "User-Agent": _BROWSER_UA,
            },
        )
        if status != 200 or not raw:
            return ""
        try:
            data = json.loads(raw.decode("utf-8", errors="replace"))
        except Exception:
            return ""
        name = str(data.get("display_name") or "").strip()
        uid = str(data.get("id") or "").strip()
        if name and uid and name.lower() != uid.lower():
            return f"{name} (@{uid})"
        return name or uid

    async def test_connection(self) -> dict[str, Any]:
        """Verify the configured Spotify sp_dc session cookie."""
        self.invalidate_cache()
        cfg = self.config_mgr.config
        if not cfg.spotify_sp_dc:
            raise ValueError("Paste your Spotify sp_dc session cookie first.")

        tok = await self.get_sp_dc_token(force_refresh=True)
        if tok is not None:
            display = await self._fetch_profile_display(tok.access_token) or "sp_dc Web Session"
            self.config_mgr.update(spotify_user_display=display)
            return {
                "ok": True,
                "mode": "sp_dc",
                "account": display,
                "message": f"Spotify sp_dc cookie verified ({display}). Saved persistently across restarts.",
            }

        raise RuntimeError(
            "Spotify sp_dc verification failed. Re-copy your sp_dc cookie from open.spotify.com "
            "(make sure you didn't log out)."
        )

    def disconnect(self) -> dict[str, Any]:
        self.invalidate_cache()
        self.config_mgr.update(spotify_sp_dc="", spotify_user_display="")
        if self.logs:
            self.logs.info("spotify", "Disconnected Spotify sp_dc cookie.")
        return self.config_mgr.public_summary()
