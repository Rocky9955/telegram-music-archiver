from __future__ import annotations

import asyncio
import gzip
import hmac
import json
import math
import time
from collections import deque
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse

from backup import BackupError
from db import PRIORITY_LIVE
from config import hash_password, sign_session, verify_password, verify_session
from parser import (
    classify_url,
    clean_text,
    extract_version_tag,
    make_album_dedupe_key,
    make_dedupe_key,
    normalize_artist,
    normalize_title,
    youtube_video_id,
)

_SESSION_COOKIE = "archiver_session"
MAX_BODY = 1024 * 1024
_UI_PATH = Path(__file__).parent / "static" / "app.html"


def _request_base_url(request: Request) -> str:
    proto = (request.headers.get("x-forwarded-proto") or request.url.scheme).split(",")[0].strip()
    host = (
        request.headers.get("x-forwarded-host")
        or request.headers.get("host")
        or request.url.netloc
    ).split(",")[0].strip()
    return f"{proto}://{host}" if host else str(request.base_url).rstrip("/")


def _extract_webhook_token(request: Request) -> str:
    header_tok = (request.headers.get("X-Webhook-Token") or "").strip()
    if header_tok:
        return header_tok
    auth = (request.headers.get("Authorization") or "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return ""


def _parse_duration_seconds(value: Any) -> int:
    try:
        seconds = float(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0
    return round(seconds) if math.isfinite(seconds) and 0 < seconds <= 86400 else 0


async def _json_body(request: Request) -> dict[str, Any]:
    try:
        body = await request.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON object expected.")
    return body


class LoginGuard:
    """Slows down password guessing. Checking a password is also the most CPU-heavy thing a stranger can ask for."""

    WINDOW = 300.0
    PER_CLIENT = 8
    TOTAL = 60

    def __init__(self) -> None:
        self._wrong: deque[tuple[float, str]] = deque()

    @staticmethod
    def _client(request: Request) -> str:
        # The proxy in front of the server adds the real address last.
        forwarded = (request.headers.get("x-forwarded-for") or "").split(",")[-1].strip()
        return forwarded or (request.client.host if request.client else "")

    def check(self, request: Request) -> None:
        while self._wrong and self._wrong[0][0] < time.monotonic() - self.WINDOW:
            self._wrong.popleft()
        mine = sum(client == self._client(request) for _, client in self._wrong)
        if mine >= self.PER_CLIENT or len(self._wrong) >= self.TOTAL:
            raise HTTPException(status_code=429, detail="Too many wrong passwords. Try again in 5 minutes.")

    def note_wrong(self, request: Request) -> None:
        self._wrong.append((time.monotonic(), self._client(request)))


def _packed(request: Request, body: bytes, media_type: str) -> Response:
    """Send a long answer compressed: it then fits in one trip to the browser instead of two or three."""
    headers = {"Vary": "Accept-Encoding"}
    if len(body) > 1400 and "gzip" in request.headers.get("accept-encoding", ""):
        body = gzip.compress(body, compresslevel=4)
        headers["Content-Encoding"] = "gzip"
    return Response(body, media_type=media_type, headers=headers)


def _packed_json(request: Request, data: dict[str, Any]) -> Response:
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return _packed(request, text.encode("utf-8"), "application/json")


def _media_id(track: dict[str, Any]) -> str:
    """BitChord's ID for a song, which is its YouTube video ID. The link stands in when the ID is missing."""
    return str(track.get("media_id") or "").strip()[:128] or youtube_video_id(track.get("youtube_url"))


def create_app(runtime: Any, lifespan: Any = None) -> FastAPI:
    app = FastAPI(
        title="BitChord Telegram Music Archiver", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None
    )
    app.state.runtime = runtime
    login_guard = LoginGuard()

    @app.exception_handler(OverflowError)
    @app.exception_handler(UnicodeError)
    async def _bad_value(_: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"detail": "A value in this request can't be used."}, status_code=400)

    @app.middleware("http")
    async def _no_cache_headers(request: Request, call_next: Any) -> Response:
        size = request.headers.get("content-length") or "0"
        if not size.isdigit() or int(size) > MAX_BODY:
            return JSONResponse({"detail": "This request is too large."}, status_code=413)
        response = await call_next(request)
        if "cache-control" not in response.headers:
            response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        response.headers.setdefault("Pragma", "no-cache")
        response.headers.setdefault("Expires", "0")
        return response

    def require_admin(request: Request) -> str:
        cfg = runtime.config_mgr.config
        token = request.cookies.get(_SESSION_COOKIE)
        user = verify_session(token, cfg.session_secret)
        if not user:
            raise HTTPException(status_code=401, detail="Authentication required")
        return user

    def _set_session_cookie(response: Response, username: str = "admin") -> None:
        cfg = runtime.config_mgr.config
        cookie = sign_session(username, cfg.session_secret)
        response.set_cookie(
            key=_SESSION_COOKIE,
            value=cookie,
            httponly=True,
            samesite="lax",
            max_age=86400 * 7,
            path="/",
        )

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "ok": True,
            "telegram_connected": runtime.telegram_connected(),
            "configured": runtime.config_mgr.is_routing_configured(),
        }

    def _require_webhook_auth(request: Request) -> None:
        cfg = runtime.config_mgr.config
        if not cfg.webhook_token:
            raise HTTPException(status_code=503, detail="Webhook token not configured")
        provided = _extract_webhook_token(request)
        if not provided or not hmac.compare_digest(provided, cfg.webhook_token):
            raise HTTPException(status_code=401, detail="Invalid webhook token")

    async def _resolve_existing_mapping(
        media_id: str,
        ref_id: int | None,
        title: str,
        artists: str,
        duration: int,
    ) -> dict[str, Any] | None:
        cfg = runtime.config_mgr.config
        if media_id:
            existing_map = await runtime.db.get_media_mapping(media_id)
            # It may still name another version of the song than the one that was found now.
            if existing_map is not None and ref_id == (existing_map["track_id"] or existing_map["msg_id"]) > 0:
                return existing_map
        archive_chat_id = int(cfg.archive_channel_id or 0)
        if archive_chat_id == 0 or not ref_id:
            return None
        track = await runtime.db.find_track_by_id(int(ref_id))
        if track is None or int(track.get("archive_msg_id") or 0) <= 0:
            return None
        msg_id = int(track["archive_msg_id"])
        if media_id:
            return await runtime.db.upsert_media_mapping(
                media_id=media_id,
                chat_id=archive_chat_id,
                msg_id=msg_id,
                title=title or str(track.get("title") or ""),
                artists=artists or str(track.get("artist") or ""),
                duration=duration or int(track.get("duration") or 0),
                track_id=int(track["id"]),
            )
        return {
            "media_id": "",
            "chat_id": archive_chat_id,
            "msg_id": msg_id,
            "tdlib_msg_id": msg_id << 20,
            "title": title or str(track.get("title") or ""),
            "artists": artists or str(track.get("artist") or ""),
            "duration": duration or int(track.get("duration") or 0),
            "track_id": int(track["id"]),
        }

    @app.post("/missing")
    async def webhook_missing(request: Request) -> JSONResponse:
        _require_webhook_auth(request)

        is_test_header = (request.headers.get("X-Webhook-Test") or "").strip() == "1"
        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            raise HTTPException(status_code=422, detail="JSON object expected")

        if is_test_header or body.get("test") is True:
            return JSONResponse(
                status_code=200,
                content={
                    "status": "ok",
                    "message": "Webhook authenticated",
                    "supports_events": True,
                    "supports_mappings": True,
                },
            )

        title = clean_text(body.get("title"))
        if not title:
            raise HTTPException(status_code=422, detail="Field 'title' is required")

        artists = clean_text(body.get("artists") or body.get("artist"))
        album = clean_text(body.get("album"))
        duration = _parse_duration_seconds(body.get("duration"))
        media_id = _media_id(body)
        query = f"{title} {artists}".strip() if artists else title
        dedupe_key = make_dedupe_key(title, artists)

        status, ref_id = await runtime.db.enqueue_job(
            kind="song",
            query=query,
            title=title,
            artists=artists,
            album=album,
            duration=duration,
            dedupe_key=dedupe_key,
            source="webhook",
            norm_title=normalize_title(title),
            norm_artist=normalize_artist(artists),
            version_tag=extract_version_tag(title),
            media_id=media_id,
        )
        if status == "queued":
            runtime.wake_event.set()
            runtime.logs.info("webhook", f"Queued missing track: {query}")
            return JSONResponse(
                status_code=202,
                content={"status": "queued", "job_id": ref_id, "query": query},
            )
        content: dict[str, Any] = {"status": status, "id": ref_id, "query": query}
        if status == "already_queued" and ref_id:
            # Someone is listening to it now, so it goes ahead of everything that isn't live.
            runtime.worker.promote(ref_id, PRIORITY_LIVE)
            runtime.wake_event.set()
        if status == "already_archived":
            mapping = await _resolve_existing_mapping(
                media_id, ref_id, title, artists, duration
            )
            if mapping is not None:
                content["mapping"] = mapping
        return JSONResponse(status_code=200, content=content)

    @app.post("/missing/batch")
    async def webhook_missing_batch(request: Request) -> JSONResponse:
        _require_webhook_auth(request)

        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict) or not isinstance(body.get("tracks"), list):
            raise HTTPException(status_code=422, detail="JSON object with 'tracks' array expected")

        tracks = body["tracks"][:50]
        queued_count = 0
        archived_count = 0
        already_queued_count = 0
        results: list[dict[str, Any]] = []
        mappings: list[dict[str, Any]] = []

        for item in tracks:
            if not isinstance(item, dict):
                continue
            title = clean_text(item.get("title"))
            if not title:
                continue
            artists = clean_text(item.get("artists") or item.get("artist"))
            album = clean_text(item.get("album"))
            duration = _parse_duration_seconds(item.get("duration"))
            media_id = _media_id(item)
            source = str(item.get("source") or "webhook_queue").strip() or "webhook_queue"
            query = f"{title} {artists}".strip() if artists else title
            dedupe_key = make_dedupe_key(title, artists)

            status, ref_id = await runtime.db.enqueue_job(
                kind="song",
                query=query,
                title=title,
                artists=artists,
                album=album,
                duration=duration,
                dedupe_key=dedupe_key,
                source=source,
                norm_title=normalize_title(title),
                norm_artist=normalize_artist(artists),
                version_tag=extract_version_tag(title),
                media_id=media_id,
            )
            entry: dict[str, Any] = {"status": status, "id": ref_id, "query": query}
            if status == "queued":
                queued_count += 1
            elif status == "already_archived":
                archived_count += 1
                mapping = await _resolve_existing_mapping(
                    media_id, ref_id, title, artists, duration
                )
                if mapping is not None:
                    entry["mapping"] = mapping
                    mappings.append(mapping)
            elif status == "already_queued":
                already_queued_count += 1
            results.append(entry)

        if queued_count > 0:
            runtime.wake_event.set()
            runtime.logs.info(
                "webhook",
                f"Queue pre-check: {queued_count} missing track(s) queued "
                f"({archived_count} archived, {already_queued_count} already queued)",
            )

        return JSONResponse(
            status_code=202 if queued_count > 0 else 200,
            content={
                "status": "ok",
                "queued": queued_count,
                "already_archived": archived_count,
                "already_queued": already_queued_count,
                "results": results,
                "mappings": mappings,
            },
        )

    @app.post("/album")
    @app.post("/missing/album")
    async def webhook_missing_album(request: Request) -> JSONResponse:
        _require_webhook_auth(request)

        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            raise HTTPException(status_code=422, detail="JSON object expected")

        album = clean_text(body.get("album") or body.get("title"))
        if not album:
            raise HTTPException(status_code=422, detail="Field 'album' is required")

        artists = clean_text(body.get("artists") or body.get("artist"))
        source = str(body.get("source") or "webhook_album").strip() or "webhook_album"
        query = f"{album} {artists}".strip() if artists else album
        dedupe_key = make_album_dedupe_key(album, artists)

        status, ref_id = await runtime.db.enqueue_job(
            kind="album",
            query=query,
            title=album,
            artists=artists,
            album=album,
            dedupe_key=dedupe_key,
            source=source,
        )
        if status == "queued":
            runtime.wake_event.set()
            runtime.logs.info("webhook", f"Queued copied album: {query}")
            return JSONResponse(
                status_code=202,
                content={"status": "queued", "job_id": ref_id, "query": query},
            )
        if status == "already_archived":
            runtime.logs.info(
                "webhook", f"Skipped album lookup (already downloaded): {query}"
            )
        return JSONResponse(
            status_code=200,
            content={"status": status, "id": ref_id, "query": query},
        )

    @app.get("/mappings")
    @app.get("/missing/mappings")
    async def webhook_mappings(
        request: Request, since: str = "", limit: int = 2000
    ) -> Response:
        _require_webhook_auth(request)
        rows = await runtime.db.list_media_mappings(since=since, limit=limit)
        known = {row["media_id"] for row in rows}
        links = await runtime.harvester.name_links_for(request.headers.get("User-Agent") or "")
        cfg = runtime.config_mgr.config
        return _packed_json(
            request,
            {
                "status": "ok",
                "chat_id": int(cfg.archive_channel_id or 0),
                "latest_seq": int(runtime.archive_events.latest_seq),
                "mappings": rows + [link for link in links if link["media_id"] not in known],
            },
        )

    @app.get("/picks")
    @app.get("/missing/picks")
    async def webhook_picks(request: Request, day: str = "") -> Response:
        """Today's playlist. ``day`` is the one BitChord has: when it is the same, no songs are sent."""
        _require_webhook_auth(request)
        return _packed_json(request, await runtime.picks.today(day))

    @app.get("/events")
    @app.get("/missing/events")
    async def webhook_events(request: Request, since_seq: int = 0) -> StreamingResponse:
        _require_webhook_auth(request)
        last_id_raw = (request.headers.get("Last-Event-ID") or "").strip()
        replay_from = max(0, int(since_seq or 0))
        if last_id_raw.isdigit():
            replay_from = max(replay_from, int(last_id_raw))

        async def _stream():
            q = runtime.archive_events.subscribe()
            try:
                yield f": connected seq={runtime.archive_events.latest_seq}\n\n"
                sent_seq = replay_from
                if replay_from > 0:
                    for item in runtime.archive_events.since(replay_from):
                        seq = int(item.get("seq") or 0)
                        if seq <= sent_seq:
                            continue
                        sent_seq = seq
                        ev = str(item.get("event") or "archived")
                        yield f"id: {seq}\nevent: {ev}\ndata: {json.dumps(item)}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        item = await asyncio.wait_for(q.get(), timeout=20.0)
                        seq = int(item.get("seq") or 0)
                        if seq <= sent_seq:
                            continue
                        sent_seq = seq
                        ev = str(item.get("event") or "archived")
                        yield f"id: {seq}\nevent: {ev}\ndata: {json.dumps(item)}\n\n"
                    except asyncio.TimeoutError:
                        yield ": keep-alive\n\n"
            finally:
                runtime.archive_events.unsubscribe(q)

        return StreamingResponse(
            _stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache, no-store, must-revalidate",
                "X-Accel-Buffering": "no",
                "Connection": "keep-alive",
            },
        )

    # ── Web UI pages ──────────────────────────────────────────────────────────

    def _serve_ui(request: Request) -> Response:
        return _packed(request, _UI_PATH.read_bytes(), "text/html")

    @app.get("/login", response_class=HTMLResponse)
    async def login_page(request: Request) -> Response:
        return _serve_ui(request)

    @app.get("/", response_class=HTMLResponse)
    async def home_page(request: Request) -> Response:
        cfg = runtime.config_mgr.config
        if cfg.admin_password_hash and not verify_session(
            request.cookies.get(_SESSION_COOKIE), cfg.session_secret
        ):
            return RedirectResponse(url="/login", status_code=302)
        return _serve_ui(request)

    @app.get("/setup", response_class=HTMLResponse)
    async def setup_page(request: Request) -> Response:
        cfg = runtime.config_mgr.config
        if cfg.admin_password_hash and not verify_session(
            request.cookies.get(_SESSION_COOKIE), cfg.session_secret
        ):
            return RedirectResponse(url="/login", status_code=302)
        return _serve_ui(request)

    # ── Auth API ──────────────────────────────────────────────────────────────

    @app.get("/api/auth/state")
    async def auth_state(request: Request) -> dict[str, Any]:
        cfg = runtime.config_mgr.config
        authenticated = bool(
            verify_session(request.cookies.get(_SESSION_COOKIE), cfg.session_secret)
        )
        return {
            "has_password": bool(cfg.admin_password_hash),
            "authenticated": authenticated,
        }

    @app.post("/api/auth/setup-password")
    async def setup_password(request: Request) -> JSONResponse:
        cfg = runtime.config_mgr.config
        if cfg.admin_password_hash:
            # Changing an existing password requires an authenticated session.
            require_admin(request)
        body = await _json_body(request)
        password = str(body.get("password") or "")
        if len(password) < 6:
            raise HTTPException(
                status_code=400, detail="Password must be at least 6 characters."
            )
        runtime.config_mgr.update(admin_password_hash=hash_password(password))
        runtime.logs.info("auth", "Admin password configured.")
        resp = JSONResponse({"ok": True})
        _set_session_cookie(resp)
        return resp

    @app.post("/api/auth/login")
    async def login(request: Request) -> JSONResponse:
        cfg = runtime.config_mgr.config
        if not cfg.admin_password_hash:
            raise HTTPException(
                status_code=400, detail="Set an admin password first."
            )
        login_guard.check(request)
        body = await _json_body(request)
        password = str(body.get("password") or "")[:1024]
        if not verify_password(password, cfg.admin_password_hash):
            login_guard.note_wrong(request)
            raise HTTPException(status_code=401, detail="Invalid password.")
        resp = JSONResponse({"ok": True})
        _set_session_cookie(resp)
        return resp

    @app.post("/api/auth/logout")
    async def logout() -> JSONResponse:
        resp = JSONResponse({"ok": True})
        resp.delete_cookie(_SESSION_COOKIE, path="/")
        return resp

    # ── Setup Wizard API ──────────────────────────────────────────────────────

    @app.get("/api/setup/status")
    async def setup_status(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        base = _request_base_url(request)
        return {
            "config": runtime.config_mgr.public_summary(),
            "telegram_connected": runtime.telegram_connected(),
            "account": runtime.account_info,
            "routing_configured": runtime.config_mgr.is_routing_configured(),
            "webhook_url": f"{base}/missing",
        }

    @app.post("/api/setup/spotify/test")
    async def spotify_test(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        try:
            body = await _json_body(request)
        except Exception:
            body = {}
        if isinstance(body, dict) and "spotify_sp_dc" in body:
            runtime.config_mgr.update(spotify_sp_dc=body.get("spotify_sp_dc"))
            runtime.spotify_auth.invalidate_cache()
        try:
            res = await runtime.spotify_auth.test_connection()
            res["config"] = runtime.config_mgr.public_summary()
            return res
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/setup/spotify/disconnect")
    async def spotify_disconnect(
        _: str = Depends(require_admin),
    ) -> dict[str, Any]:
        summary = runtime.spotify_auth.disconnect()
        return {"ok": True, "config": summary}

    @app.post("/api/setup/qobuz/test")
    async def qobuz_test(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        try:
            body = await _json_body(request)
        except Exception:
            body = {}
        token = str(body.get("qobuz_user_auth_token") or "").strip() if isinstance(body, dict) else ""
        app_id = str(body.get("qobuz_app_id") or "").strip() if isinstance(body, dict) else ""
        if not token:
            token = runtime.config_mgr.config.qobuz_user_auth_token
        try:
            res = await runtime.qobuz_client.verify_and_save(token, app_id=app_id)
            res["config"] = runtime.config_mgr.public_summary()
            return res
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/setup/qobuz/disconnect")
    async def qobuz_disconnect(
        _: str = Depends(require_admin),
    ) -> dict[str, Any]:
        summary = runtime.qobuz_client.disconnect()
        return {"ok": True, "config": summary}

    @app.post("/api/setup/telegram/send-code")
    async def tg_send_code(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        body = await _json_body(request)
        try:
            api_id = int(body.get("api_id") or 0)
            api_hash = str(body.get("api_hash") or "")
            phone = str(body.get("phone") or "")
            return await runtime.send_login_code(api_id, api_hash, phone)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/setup/telegram/verify")
    async def tg_verify(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        body = await _json_body(request)
        try:
            return await runtime.verify_login_code(
                code=str(body.get("code") or ""),
                password=str(body.get("password") or ""),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/setup/telegram/reconnect")
    async def tg_reconnect(_: str = Depends(require_admin)) -> dict[str, Any]:
        try:
            return await runtime.reconnect_telegram()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/setup/telegram/logout")
    async def tg_logout(_: str = Depends(require_admin)) -> dict[str, Any]:
        await runtime.logout_telegram()
        return {"ok": True}

    @app.get("/api/setup/dialogs")
    async def setup_dialogs(_: str = Depends(require_admin)) -> dict[str, Any]:
        try:
            dialogs = await runtime.list_dialogs()
            return {"dialogs": dialogs}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/setup/save")
    async def setup_save(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        body = await _json_body(request)
        updated = await runtime.apply_routing_config(body)
        return {"ok": True, "config": updated}

    @app.post("/api/setup/rotate-webhook-token")
    async def rotate_webhook(_: str = Depends(require_admin)) -> dict[str, Any]:
        return {"webhook_token": runtime.rotate_webhook_token()}

    # ── Dashboard & Operations API ────────────────────────────────────────────

    @app.get("/api/status")
    async def api_status(_: str = Depends(require_admin)) -> dict[str, Any]:
        lib_stats = await runtime.db.get_library_stats()
        counters = await runtime.db.get_stats_counters()
        copies = await runtime.db.copy_counts()
        return {
            "telegram_connected": runtime.telegram_connected(),
            "account": runtime.account_info,
            "routing_configured": runtime.config_mgr.is_routing_configured(),
            "worker_running": runtime.worker.running,
            "worker_paused": bool(runtime.worker.paused),
            "current_job": runtime.worker.current_job,
            "active_lanes": runtime.worker.active_lanes_summary(),
            "running_count": await runtime.db.count_jobs("processing") + await runtime.db.count_jobs("archiving"),
            "pending_count": await runtime.db.count_jobs("pending") + await runtime.db.count_jobs("waiting"),
            "finished_count": await runtime.db.count_finished_jobs(),
            "failed_count": await runtime.db.count_jobs("failed"),
            "waiting_copies": copies["pending"],
            "failed_copies": copies["failed"],
            "bots_resolved": runtime.harvester.bot_id_by_kind,
            "library": lib_stats,
            "health": runtime.health.snapshot(),
            "counters": counters,
            "scan": runtime.harvester.scan_state,
            "discovery": runtime.discovery.status(),
            "backup_bot": runtime.worker.backup_status(),
            "backup": runtime.backup.status(),
            "picks": await runtime.picks.status(),
            "config": runtime.config_mgr.public_summary(),
        }

    @app.get("/api/queue")
    async def api_queue(
        request: Request, limit: int = 100, view: str = "", _: str = Depends(require_admin)
    ) -> Response:
        """``view`` is 'active' for running and waiting jobs, 'finished' for the rest, or empty for all."""
        rows = await runtime.db.list_queue(limit=max(1, min(limit, 500)), view=view)
        for row in rows:
            if row["kind"] == "spotify_playlist":
                row["songs"], row["songs_arrived"] = await runtime.db.playlist_progress(int(row["id"]))
        return _packed_json(request, {"items": rows})

    @app.get("/api/queue/failed")
    async def api_queue_failed(
        request: Request, kind: str = "", q: str = "", limit: int = 300, _: str = Depends(require_admin)
    ) -> Response:
        rows = await runtime.db.list_failed_jobs(
            limit=max(1, min(limit, 500)),
            kind_filter=kind,
            search=q,
        )
        return _packed_json(request, {"items": rows, "count": len(rows)})

    @app.post("/api/queue/pause")
    async def api_queue_pause(_: str = Depends(require_admin)) -> dict[str, Any]:
        runtime.worker.pause()
        return {"ok": True, "worker_paused": True}

    @app.post("/api/queue/resume")
    async def api_queue_resume(_: str = Depends(require_admin)) -> dict[str, Any]:
        runtime.worker.resume()
        return {"ok": True, "worker_paused": False}

    @app.post("/api/bots/backup")
    async def api_backup_bot(request: Request, _: str = Depends(require_admin)) -> dict[str, Any]:
        runtime.worker.use_backup((await _json_body(request)).get("on") is True)
        return runtime.worker.backup_status()

    @app.post("/api/discovery/start")
    async def api_discovery_start(request: Request, _: str = Depends(require_admin)) -> dict[str, Any]:
        try:
            runtime.discovery.start_now(songs=(await _json_body(request)).get("songs") is True)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return runtime.discovery.status()

    @app.post("/api/discovery/stop")
    async def api_discovery_stop(_: str = Depends(require_admin)) -> dict[str, Any]:
        runtime.discovery.stop_now()
        return runtime.discovery.status()

    @app.get("/api/backup")
    async def api_backup(_: str = Depends(require_admin)) -> dict[str, Any]:
        return await runtime.backup.overview()

    @app.post("/api/backup/{what}")
    async def api_backup_start(what: str, request: Request, _: str = Depends(require_admin)) -> dict[str, Any]:
        try:
            if what == "save":
                runtime.backup.save_now()
            elif what == "restore":
                runtime.backup.restore(int((await _json_body(request)).get("id") or 0))
            else:
                raise HTTPException(status_code=404, detail="Not found")
        except (BackupError, ValueError, TypeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return runtime.backup.status()

    @app.post("/api/queue/retry-all-failed")
    async def api_queue_retry_all_failed(_: str = Depends(require_admin)) -> dict[str, Any]:
        count = await runtime.db.retry_all_failed()
        runtime.harvester.wake_copier()
        if count > 0:
            runtime.wake_event.set()
            runtime.logs.info("queue", f"Re-queued {count} failed job(s).")
        return {"ok": True, "retried": count}

    @app.post("/api/queue/cancel-all-pending")
    async def api_queue_cancel_all_pending(_: str = Depends(require_admin)) -> dict[str, Any]:
        count = await runtime.db.cancel_all_pending()
        if count > 0:
            runtime.logs.info("queue", f"Cancelled {count} pending job(s).")
        return {"ok": True, "cancelled": count}

    @app.post("/api/queue/clear-failed")
    async def api_queue_clear_failed(_: str = Depends(require_admin)) -> dict[str, Any]:
        deleted = await runtime.db.clear_failed_jobs()
        return {"ok": True, "deleted": deleted}

    @app.post("/api/queue/manual")
    async def api_queue_manual(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        body = await _json_body(request)
        text = str(body.get("text") or "").strip()
        if not text:
            raise HTTPException(status_code=400, detail="Enter a song name or music URL.")
        outcomes = await runtime.harvester.process_request_text(text, source="web_ui")
        return {
            "results": [{"status": s, "id": rid} for s, rid in outcomes],
            "count": len(outcomes),
        }

    @app.post("/api/playlist/import")
    async def api_playlist_import(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        body = await _json_body(request)
        url = str(body.get("url") or "").strip()
        if not url:
            raise HTTPException(
                status_code=400,
                detail="Enter a Spotify, Apple Music, or YouTube Music playlist URL.",
            )
        try:
            summary = await runtime.harvester.import_playlist_url(
                url, source="playlist_webui"
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "ok": True,
            "platform": summary["platform"],
            "url": summary["url"],
            "name": summary["name"],
            "total_found": summary["total_found"],
            "total_reported": summary["total_reported"],
            "queued": summary["queued"],
            "in_one_go": summary["in_one_go"],
            "already_archived": summary["already_archived"],
            "already_queued": summary["already_queued"],
            "truncated": summary["truncated"],
            "cap_note": summary["cap_note"],
        }

    @app.post("/api/discography/import")
    async def api_discography_import(
        request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        body = await _json_body(request)
        artist = str(body.get("artist") or body.get("query") or "").strip()
        if not artist:
            raise HTTPException(
                status_code=400,
                detail="Enter an artist name or Tidal artist URL.",
            )
        include_eps = bool(body.get("include_eps", True))
        include_singles = bool(body.get("include_singles", False))
        dry_run = bool(body.get("dry_run", False))
        urls = body.get("urls")
        if urls is not None and not isinstance(urls, list):
            raise HTTPException(status_code=400, detail="'urls' must be a list of album links.")
        try:
            max_albums = max(1, min(int(body.get("max_albums") or 100), 100))
        except (TypeError, ValueError):
            max_albums = 100
        try:
            summary = await runtime.harvester.import_discography(
                artist,
                include_eps=include_eps,
                include_singles=include_singles,
                max_albums=max_albums,
                dry_run=dry_run,
                source="discography_webui",
                use_qobuz=bool(body.get("use_qobuz", False)),
                use_apple=bool(body.get("use_apple", True)),
                only_urls=None if urls is None else {str(u) for u in urls},
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "ok": True,
            "artist_id": summary["artist_id"],
            "artist_name": summary["artist_name"],
            "artist_url": summary["artist_url"],
            "dry_run": summary["dry_run"],
            "total_raw": summary["total_raw"],
            "filtered_out": summary["filtered_out"],
            "clean_albums": summary["clean_albums"],
            "missing": summary["missing"],
            "queued": summary["queued"],
            "already_downloaded": summary["already_downloaded"],
            "already_queued": summary["already_queued"],
            "albums": summary["albums"],
        }

    @app.post("/api/copies/retry")
    async def api_copies_retry(_: str = Depends(require_admin)) -> dict[str, Any]:
        """Copy delivered tracks again after their earlier attempts were used up."""
        for job in await runtime.db.list_jobs_with_status("failed"):
            if (await runtime.db.copy_counts(int(job["id"])))["failed"]:
                await runtime.db.retry_job(int(job["id"]))
        await runtime.db.retry_failed_copies()
        runtime.harvester.wake_copier()
        return {"ok": True, "waiting": (await runtime.db.copy_counts())["pending"]}

    @app.post("/api/queue/clear")
    async def api_queue_clear(_: str = Depends(require_admin)) -> dict[str, Any]:
        deleted = await runtime.db.clear_finished_jobs()
        return {"ok": True, "deleted": deleted}

    @app.post("/api/queue/{job_id}/cancel")
    async def api_queue_cancel(
        job_id: int, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        ok = await runtime.db.cancel_job(job_id)
        if not ok:
            raise HTTPException(status_code=404, detail="Pending job not found.")
        return {"ok": True}

    @app.post("/api/queue/{job_id}/retry")
    async def api_queue_retry(
        job_id: int, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        ok = await runtime.db.retry_job(job_id)
        if not ok:
            raise HTTPException(status_code=404, detail="Failed/cancelled job not found.")
        runtime.wake_event.set()
        runtime.harvester.wake_copier()
        return {"ok": True}

    @app.post("/api/queue/{job_id}/edit-retry")
    async def api_queue_edit_retry(
        job_id: int, request: Request, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        body = await _json_body(request)
        manual_url = str(body.get("manual_url") or "").strip()
        job = await runtime.db.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Failed/cancelled job not found.")
        new_kind = new_query = new_title = new_album = dedupe_key = ""
        new_artists: str | None = None

        if not manual_url:
            new_title = str(body.get("title") or "").strip()
            if not new_title:
                raise HTTPException(status_code=400, detail="Enter a title.")
            new_artists = str(body.get("artists") or "").strip()
            # A link that failed is searched for by its new name.
            is_album = "album" in str(job["kind"]) or classify_url(str(job["query"]))[1]
            if str(job["kind"]).endswith("_url"):
                new_kind = "album" if is_album else "song"
            if is_album:
                new_album = new_title
            dedupe_key = (make_album_dedupe_key if is_album else make_dedupe_key)(new_title, new_artists)
        else:
            url_kind, _ = classify_url(manual_url)
            if url_kind not in ("tidal_url", "qobuz_url", "apple_url"):
                raise HTTPException(
                    status_code=400,
                    detail="Paste a valid Tidal, Qobuz, or Apple Music track/album URL.",
                )
            new_kind = url_kind
            new_query = manual_url

        updated = await runtime.db.edit_and_retry_job(
            job_id,
            query=new_query,
            title=new_title,
            artists=new_artists,
            album=new_album,
            kind=new_kind,
            dedupe_key=dedupe_key,
        )
        if updated is None:
            raise HTTPException(status_code=404, detail="Failed/cancelled job not found.")
        runtime.wake_event.set()
        return {"ok": True, "job": updated}

    @app.delete("/api/queue/{job_id}")
    async def api_queue_delete(
        job_id: int, _: str = Depends(require_admin)
    ) -> dict[str, Any]:
        ok = await runtime.db.delete_job(job_id)
        if not ok:
            raise HTTPException(status_code=404, detail="Job not found or currently processing.")
        return {"ok": True}

    @app.get("/api/library")
    async def api_library(
        request: Request,
        q: str = "",
        limit: int = 50,
        offset: int = 0,
        quality: str = "",
        _: str = Depends(require_admin),
    ) -> Response:
        rows, total = await runtime.db.list_tracks(
            search=q, limit=max(1, min(limit, 200)), offset=max(0, offset), quality=quality
        )
        return _packed_json(request, {"items": rows, "total": total})

    @app.get("/api/library/artists")
    async def api_library_unnamed(request: Request, _: str = Depends(require_admin)) -> Response:
        """Files that name a store in place of the artist."""
        return _packed_json(request, {"items": await runtime.artists.unnamed()})

    @app.post("/api/library/artists")
    async def api_library_artists(request: Request, _: str = Depends(require_admin)) -> dict[str, Any]:
        """Correct tracks: {"items": [{"id": 1, "artist": "Real name", "album": "Only used when there is none"}]}"""
        items = (await _json_body(request)).get("items")
        try:
            items = [{"id": int(i["id"]), "artist": str(i["artist"]), "album": i.get("album")} for i in items]
        except (TypeError, KeyError, ValueError, AttributeError):
            raise HTTPException(status_code=400, detail="A list of items with id and artist is expected.") from None
        return {"corrected": await runtime.db.correct_artists(items)}

    @app.post("/api/rescan")
    async def api_rescan(_: str = Depends(require_admin)) -> dict[str, Any]:
        started = runtime.trigger_scan(force=True)
        if not started:
            return {
                "ok": False,
                "message": "Scan already running, archive channel unset, or Telegram disconnected.",
                "scan": runtime.harvester.scan_state,
            }
        return {"ok": True, "message": "Archive rescan started.", "scan": runtime.harvester.scan_state}

    @app.get("/api/logs")
    async def api_logs(limit: int = 200, _: str = Depends(require_admin)) -> dict[str, Any]:
        return {"entries": runtime.logs.recent(limit=max(1, min(limit, 500)))}

    @app.get("/api/logs/stream")
    async def api_logs_stream(
        request: Request, _: str = Depends(require_admin)
    ) -> StreamingResponse:
        async def _events():
            q = runtime.logs.subscribe()
            try:
                for entry in runtime.logs.recent(limit=80):
                    yield f"data: {json.dumps(entry)}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        entry = await asyncio.wait_for(q.get(), timeout=15.0)
                        yield f"data: {json.dumps(entry)}\n\n"
                    except asyncio.TimeoutError:
                        yield ": keep-alive\n\n"
            finally:
                runtime.logs.unsubscribe(q)

        return StreamingResponse(
            _events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return app
