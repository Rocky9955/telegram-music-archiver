from __future__ import annotations

import asyncio
import json
import re
import time
import urllib.parse
from typing import Any, Callable

import netutil
from config import ConfigManager
from harvester import LogBuffer

HttpFetchFn = Callable[
    [str, str, dict[str, str], bytes | None, float],
    tuple[int, dict[str, str], bytes],
]

_QOBUZ_API_BASE = "https://www.qobuz.com/api.json/0.2"
_QOBUZ_LOGIN_URL = "https://play.qobuz.com/login"
_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_BUNDLE_SCRIPT_RE = re.compile(
    r'<script[^>]+src=["\']((?:https?://[^"\']+)?/[^"\']*bundle\.js(?:\?[^"\']*)?)["\']',
    re.IGNORECASE,
)
_APP_ID_PATTERNS = (
    re.compile(r'production:\{api:\{appId:"(\d{6,12})"'),
    re.compile(r'app_id\s*[:=]\s*["\'](\d{6,12})["\']'),
    re.compile(r'appId\s*[:=]\s*["\'](\d{6,12})["\']'),
)


class QobuzClient:
    """Lightweight Qobuz catalog client using X-User-Auth-Token + auto-scraped/auto-refreshed X-App-Id."""

    _HTTP_TIMEOUT = 10.0

    def __init__(
        self,
        config_mgr: ConfigManager,
        logs: LogBuffer | None = None,
        http_fetch: HttpFetchFn | None = None,
    ) -> None:
        self.config_mgr = config_mgr
        self.logs = logs
        self._http_fetch: HttpFetchFn = http_fetch or netutil.fetch
        self._lock = asyncio.Lock()
        self.cooldown_until: float = 0.0

    def invalidate_cache(self) -> None:
        """Forget rate-limit state after the credentials change."""
        self.cooldown_until = 0.0

    def is_configured(self) -> bool:
        return bool((self.config_mgr.config.qobuz_user_auth_token or "").strip())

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

    async def _scrape_app_id(self) -> str:
        """Scrape current Qobuz web-player app_id from play.qobuz.com/login -> bundle.js."""
        status, _, html_raw = await self._fetch(
            "GET",
            _QOBUZ_LOGIN_URL,
            {"User-Agent": _BROWSER_UA, "Accept": "text/html,application/xhtml+xml"},
        )
        if status != 200 or not html_raw:
            return ""
        html = html_raw.decode("utf-8", errors="replace")
        m_script = _BUNDLE_SCRIPT_RE.search(html)
        if not m_script:
            for pat in _APP_ID_PATTERNS:
                m_inline = pat.search(html)
                if m_inline:
                    return m_inline.group(1).strip()
            return ""
        bundle_url = f"https://play.qobuz.com{m_script.group(1)}"
        b_status, _, b_raw = await self._fetch(
            "GET",
            bundle_url,
            {"User-Agent": _BROWSER_UA, "Accept": "application/javascript,*/*"},
        )
        if b_status != 200 or not b_raw:
            return ""
        bundle_js = b_raw.decode("utf-8", errors="replace")
        for pat in _APP_ID_PATTERNS:
            m_id = pat.search(bundle_js)
            if m_id:
                return m_id.group(1).strip()
        return ""

    async def get_app_id(self, *, force_refresh: bool = False) -> str:
        cfg = self.config_mgr.config
        if not force_refresh and cfg.qobuz_app_id:
            return cfg.qobuz_app_id
        async with self._lock:
            cfg = self.config_mgr.config
            if not force_refresh and cfg.qobuz_app_id:
                return cfg.qobuz_app_id
            scraped = await self._scrape_app_id()
            if scraped:
                self.config_mgr.update(qobuz_app_id=scraped)
                if self.logs:
                    self.logs.info("qobuz", f"Auto-fetched Qobuz web player app_id ({scraped}).")
                return scraped
            return cfg.qobuz_app_id

    async def _api_get(
        self,
        endpoint: str,
        params: dict[str, str],
        *,
        token_override: str = "",
        app_id_override: str = "",
    ) -> tuple[int, dict[str, Any] | None]:
        if time.monotonic() < self.cooldown_until:
            return 429, None
        cfg = self.config_mgr.config
        token = (token_override or cfg.qobuz_user_auth_token or "").strip()
        if not token:
            return 401, None

        for attempt in range(2):
            app_id = (
                app_id_override.strip()
                if (app_id_override.strip() and attempt == 0)
                else await self.get_app_id(force_refresh=(attempt == 1))
            )
            if not app_id:
                return 0, None
            qs = urllib.parse.urlencode(params)
            url = f"{_QOBUZ_API_BASE}/{endpoint.lstrip('/')}?{qs}" if qs else f"{_QOBUZ_API_BASE}/{endpoint.lstrip('/')}"
            headers = {
                "X-App-Id": app_id,
                "X-User-Auth-Token": token,
                "Accept": "application/json",
                "User-Agent": _BROWSER_UA,
            }
            try:
                status, resp_headers, raw = await self._fetch("GET", url, headers)
            except Exception as exc:
                if self.logs:
                    self.logs.warn("qobuz", f"Qobuz API error on {endpoint}: {exc}")
                return 0, None

            if status == 429:
                retry_after = 30
                try:
                    retry_after = max(5, min(int(float(resp_headers.get("retry-after", "30"))), 300))
                except ValueError:
                    pass
                self.cooldown_until = time.monotonic() + retry_after
                if self.logs:
                    self.logs.warn("qobuz", f"Qobuz API rate-limited (429); pausing {retry_after}s")
                return 429, None

            data: dict[str, Any] | None = None
            if raw:
                try:
                    parsed = json.loads(raw.decode("utf-8", errors="replace"))
                    if isinstance(parsed, dict):
                        data = parsed
                except Exception:
                    data = None

            # Refresh app_id once automatically when Qobuz rotates it (HTTP 400 Invalid App ID).
            if status == 400 and attempt == 0 and not app_id_override.strip():
                if self.logs:
                    self.logs.warn("qobuz", "Qobuz app_id rejected (HTTP 400); refreshing from play.qobuz.com...")
                continue
            return status, data
        return 0, None

    async def verify_and_save(self, token: str = "", app_id: str = "") -> dict[str, Any]:
        """Validate X-User-Auth-Token against user/get, auto-scrape app_id if omitted, and persist."""
        clean_tok = (token or self.config_mgr.config.qobuz_user_auth_token or "").strip()
        clean_app = (app_id or "").strip()
        if not clean_tok:
            raise ValueError("Paste your Qobuz X-User-Auth-Token from play.qobuz.com DevTools first.")

        status, data = await self._api_get(
            "user/get",
            {},
            token_override=clean_tok,
            app_id_override=clean_app,
        )
        if status == 0:
            raise RuntimeError(
                "Could not determine Qobuz app_id automatically. Optionally paste X-App-Id from DevTools and retry."
            )
        if status != 200 or not isinstance(data, dict):
            msg = (data or {}).get("message") if isinstance(data, dict) else ""
            raise RuntimeError(
                f"Qobuz token verification failed (HTTP {status}{': ' + str(msg) if msg else ''}). "
                "Re-copy X-User-Auth-Token from a logged-in play.qobuz.com session."
            )

        display = (
            str(data.get("display_name") or "").strip()
            or str(data.get("login") or "").strip()
            or str(data.get("email") or "").strip()
            or "Qobuz Connected"
        )
        final_app_id = clean_app or self.config_mgr.config.qobuz_app_id
        self.config_mgr.update(
            qobuz_user_auth_token=clean_tok,
            qobuz_app_id=final_app_id,
            qobuz_user_display=display,
        )
        if self.logs:
            self.logs.info("qobuz", f"Qobuz token verified ({display}); saved persistently to config.json.")
        return {
            "ok": True,
            "account": display,
            "app_id": final_app_id,
            "message": f"Qobuz verified ({display}). Saved persistently across restarts.",
        }

    def disconnect(self) -> dict[str, Any]:
        self.config_mgr.update(qobuz_user_auth_token="", qobuz_user_display="")
        if self.logs:
            self.logs.info("qobuz", "Disconnected Qobuz credentials.")
        return self.config_mgr.public_summary()

    async def get_album(self, album_id: str) -> dict[str, Any] | None:
        """Fetch one album with its track list."""
        if not self.is_configured():
            return None
        status, data = await self._api_get("album/get", {"album_id": album_id, "limit": "500"})
        return data if status == 200 and isinstance(data, dict) else None

    async def get_artist_albums(self, artist_id: str) -> list[dict[str, Any]]:
        """Fetch an artist's releases."""
        status, data = await self._api_get(
            "artist/get", {"artist_id": artist_id, "extra": "albums", "limit": "200"}
        )
        items = ((data.get("albums") or {}).get("items") if isinstance(data, dict) else None) or []
        return [i for i in items if isinstance(i, dict)] if status == 200 else []

    async def get_track(self, track_id: str) -> dict[str, Any] | None:
        """Fetch one track's details."""
        if not self.is_configured():
            return None
        status, data = await self._api_get("track/get", {"track_id": track_id})
        return data if status == 200 and isinstance(data, dict) else None

    async def catalog_search(
        self, query: str, *, kind: str = "", limit: int = 10
    ) -> dict[str, Any] | None:
        """Query Qobuz /catalog/search returning tracks & albums with exact maximum_bit_depth / sampling_rate."""
        clean_q = (query or "").strip()
        if not clean_q or not self.is_configured():
            return None
        params: dict[str, str] = {
            "query": clean_q[:200],
            "limit": str(max(1, min(int(limit or 10), 25))),
        }
        if kind in ("tracks", "albums", "artists"):
            params["type"] = kind
        status, data = await self._api_get("catalog/search", params)
        if status != 200 or not isinstance(data, dict):
            return None
        return data
