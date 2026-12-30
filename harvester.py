from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from collections import OrderedDict, deque
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any, Callable

from telethon import events
from telethon.errors import ChatForwardsRestrictedError, FloodWaitError
from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeFilename

import netutil
from config import ConfigManager, bot_username_key
from db import PRIORITY_PASSIVE, Database, job_priority
from parser import (
    evaluate_bot_audio,
    extract_version_tag,
    has_foreign_script,
    listed_qualities,
    ParsedRequest,
    make_album_dedupe_key,
    make_dedupe_key,
    names_a_store,
    nfkc,
    normalize_artist,
    normalize_title,
    parse_request_text,
    read_flac_quality,
    same_length,
    searched_differently,
    title_names,
    tracks_match_for_dedupe,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class ArchiveEventBus:
    """Bounded in-memory event bus with sequence replay and non-blocking SSE fan-out."""

    def __init__(self, maxlen: int = 150) -> None:
        self._seq: int = 0
        self._recent: deque[dict[str, Any]] = deque(maxlen=maxlen)
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()

    @property
    def latest_seq(self) -> int:
        return self._seq

    def publish(
        self,
        event_type: str,
        *,
        chat_id: int,
        msg_id: int,
        media_id: str = "",
        title: str = "",
        artists: str = "",
        duration: int = 0,
        format_name: str = "",
        bit_depth: int = 0,
        sample_rate: float = 0.0,
    ) -> dict[str, Any]:
        self._seq += 1
        cid = int(chat_id or 0)
        mid = int(msg_id or 0)
        payload: dict[str, Any] = {
            "seq": self._seq,
            "event": str(event_type or "archived"),
            "media_id": (media_id or "").strip(),
            "chat_id": cid,
            "msg_id": mid,
            "tdlib_msg_id": (mid << 20) if mid > 0 else 0,
            "title": (title or "").strip(),
            "artists": (artists or "").strip(),
            "duration": max(0, int(duration or 0)),
            "format": (format_name or "").strip().lower(),
            "bit_depth": max(0, int(bit_depth or 0)),
            "sample_rate": float(sample_rate or 0.0),
            "ts": _utc_now(),
        }
        self._recent.append(payload)
        for q in tuple(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass
        return payload

    def since(self, seq: int) -> list[dict[str, Any]]:
        if seq <= 0:
            return []
        return [e for e in self._recent if int(e["seq"]) > seq]

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=128)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        self._subscribers.discard(q)


class LogBuffer:
    """Bounded in-memory structured log buffer with non-blocking SSE fan-out."""

    def __init__(self, maxlen: int = 500) -> None:
        self._entries: deque[dict[str, str]] = deque(maxlen=maxlen)
        self._subscribers: set[asyncio.Queue[dict[str, str]]] = set()

    def add(self, level: str, component: str, message: str) -> dict[str, str]:
        entry = {
            "ts": _utc_now(),
            "level": level.upper(),
            "component": component,
            "message": str(message).encode("utf-8", "replace").decode("utf-8"),
        }
        self._entries.append(entry)
        for q in tuple(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(entry)
            except asyncio.QueueFull:
                pass
        return entry

    def info(self, component: str, message: str) -> None:
        self.add("INFO", component, message)

    def warn(self, component: str, message: str) -> None:
        self.add("WARN", component, message)

    def error(self, component: str, message: str) -> None:
        self.add("ERROR", component, message)

    def recent(self, limit: int = 200) -> list[dict[str, str]]:
        return list(self._entries)[-limit:]

    def subscribe(self) -> asyncio.Queue[dict[str, str]]:
        q: asyncio.Queue[dict[str, str]] = asyncio.Queue(maxsize=100)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, str]]) -> None:
        self._subscribers.discard(q)


async def call_with_flood_wait(
    func: Callable[..., Any],
    *args: Any,
    max_wait: int = 900,
    retries: int = 5,
    logs: LogBuffer | None = None,
    **kwargs: Any,
) -> Any:
    """Invoke a Telethon coroutine, sleeping the full required FloodWait duration before retrying."""
    for attempt in range(retries + 1):
        try:
            return await func(*args, **kwargs)
        except FloodWaitError as exc:
            required = int(getattr(exc, "seconds", 0) or 0)
            if required > max_wait or attempt >= retries:
                raise
            wait_s = (required + 2) if required > 0 else 0
            if logs:
                logs.warn("telegram", f"FloodWaitError ({required}s); sleeping {wait_s}s")
            await asyncio.sleep(wait_s)


def extract_message_audio_attrs(message: Any) -> dict[str, Any]:
    """Read filename, mime type, audio title/performer/duration, and file size without downloading."""
    doc = getattr(message, "document", None) or getattr(message, "audio", None)
    if doc is None:
        media = getattr(message, "media", None)
        doc = getattr(media, "document", None) if media else None
    if doc is None:
        return {}

    file_name = ""
    audio_title = ""
    audio_performer = ""
    audio_duration = 0

    for attr in getattr(doc, "attributes", None) or ():
        if isinstance(attr, DocumentAttributeFilename) or hasattr(attr, "file_name"):
            if getattr(attr, "file_name", None):
                file_name = str(attr.file_name)
        if isinstance(attr, DocumentAttributeAudio) or (
            hasattr(attr, "duration") and hasattr(attr, "performer")
        ):
            if getattr(attr, "title", None):
                audio_title = str(attr.title)
            if getattr(attr, "performer", None):
                audio_performer = str(attr.performer)
            if getattr(attr, "duration", None):
                try:
                    audio_duration = int(round(float(attr.duration)))
                except (TypeError, ValueError):
                    pass

    # Fallback to Telethon Message.file helper if available and missing fields.
    file_obj = getattr(message, "file", None)
    if not file_name and file_obj is not None and getattr(file_obj, "name", None):
        file_name = str(file_obj.name)
    mime_type = str(getattr(doc, "mime_type", "") or (getattr(file_obj, "mime_type", "") if file_obj else "") or "")
    file_size = int(getattr(doc, "size", 0) or (getattr(file_obj, "size", 0) if file_obj else 0) or 0)
    caption = str(getattr(message, "raw_text", None) or getattr(message, "message", None) or "")

    return {
        "file_name": file_name,
        "mime_type": mime_type,
        "caption": caption,
        "audio_title": audio_title,
        "audio_performer": audio_performer,
        "audio_duration": audio_duration,
        "file_size": file_size,
    }


def _extract_msg_id(result: Any) -> int:
    if isinstance(result, list):
        if not result:
            raise RuntimeError("Telegram returned empty message list on copy")
        return int(result[0].id)
    return int(result.id)


def _reply_to_id(message: Any) -> int | None:
    reply_to = getattr(message, "reply_to_msg_id", None)
    if reply_to is None:
        reply_header = getattr(message, "reply_to", None)
        reply_to = getattr(reply_header, "reply_to_msg_id", None)
    return int(reply_to) if reply_to is not None else None


def _is_album_header_text(text: str) -> bool:
    """True for bot album cover/summary captions that state audio quality/bitrate."""
    low = nfkc(text).lower()
    return "quality:" in low or "bitrate" in low


def _build_batch_track_caption(header_caption: str, track_title: str, quality: str = "") -> str:
    """Build a concise per-track caption from an album header (omitting what is about all its songs).

    ``quality`` is the song's own, for a header that lists several.
    """
    lines: list[str] = []
    inserted_track = False
    for raw in (header_caption or "").splitlines():
        low = nfkc(raw).strip().lower()
        if low.startswith("note:"):
            break  # which songs of a playlist the bot couldn't get
        if low.startswith(("total tracks:", "file size:", "playlist:")):
            continue
        if quality and low.startswith("quality:"):
            raw = f"Quality: {quality}"
        lines.append(raw)
        if not inserted_track and low.startswith("album:") and track_title:
            lines.append(f"Track: {track_title}")
            inserted_track = True
    if not inserted_track and track_title:
        lines.insert(0, f"Track: {track_title}")
    return "\n".join(lines).strip()


_FILE_NUMBER_RE = re.compile(r"(\d{1,3})(?:\. |_)")  # '032. Song.flac' or '032_Song_Live.flac'


def _letters(title: str) -> str:
    return re.sub(r"[\W_]+", "", nfkc(title).lower())


def asked_song(track: Any, songs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The song of an album that this file is. The bot numbers its files in the album's order.

    A store may give the title in its own country's language, so the names needn't agree. But a file
    that says it is another version is left alone.
    """
    number = _FILE_NUMBER_RE.match(track.file_name or "")
    at = int(number.group(1)) if number else 0
    if not 0 < at <= len(songs):
        return None
    song = songs[at - 1]
    title = str(song["title"])
    if not same_length(int(song["duration"] or 0), int(track.duration or 0)):
        return None
    if extract_version_tag(title) != track.version_tag:
        return None
    plain = _letters(track.title)
    if (
        title_names(title).isdisjoint(title_names(track.title))
        and not is_translated(track.title, title)
        and not (plain and _letters(title).startswith(plain))
    ):
        return None
    return song


def is_translated(stored: str, asked: str) -> bool:
    """'孤独のメッセージ' for 'Message In A Bottle'."""
    return (
        has_foreign_script(stored)
        and not has_foreign_script(asked)
        and title_names(stored).isdisjoint(title_names(asked))
    )


class Harvester:
    """24/7 passive group audio harvester, Requests Channel watcher, and archive scanner."""

    _REPLY_CTX_TTL = 1800.0  # 30 minutes
    _REPLY_CTX_MAX = 256
    _JOB_CTX_TTL = 1800.0
    _JOB_CTX_MAX = 256
    _ACTIVE_JOB_TTL = 180.0

    COPY_BATCH_MAX = 10
    COPY_RETRY_DELAYS = (5.0, 15.0, 60.0, 300.0, 900.0, 1800.0)
    HEAD_SECONDS = 10.0
    CATCH_UP_LIMIT = 500
    CATCH_UP_INTERVAL = 900.0

    LINK_AGAIN_SECONDS = 86400
    # BitChord keeps the 5,000 links it used last, so all of these are sent before newer ones have replaced them.
    # It asks only for what is newer than the last link it got, and that may be one of a song just played.
    SEND_LINKS_AGAIN_SECONDS = 86400
    MAX_NAME_LINKS = 2500
    LINKS_AT_ONCE = 500

    SPOTIFY_BOT_LIMIT = 100  # the bot reads Spotify's public page, which lists the first 100 songs
    MIN_WHOLE_PLAYLIST = 5

    def __init__(
        self,
        config_mgr: ConfigManager,
        db: Database,
        logs: LogBuffer,
        wake_event: asyncio.Event,
        events_bus: ArchiveEventBus | None = None,
        playlist_importer: Any = None,
        spotify_auth: Any = None,
        resolver: Any = None,
    ) -> None:
        self.config_mgr = config_mgr
        self.db = db
        self.logs = logs
        self.wake_event = wake_event
        self.events = events_bus if events_bus is not None else ArchiveEventBus()
        self._playlist_importer = playlist_importer
        self._spotify_auth = spotify_auth
        self._resolver = resolver

        self.client: Any = None
        self.bot_ids: dict[int, str] = {}  # {sender_id: "backup"|"alac"|"lossless"}
        self.bot_id_by_kind: dict[str, int] = {}
        self._archive_lock = asyncio.Lock()
        self._scan_lock = asyncio.Lock()
        self._handlers: list[Any] = []
        self._reply_context: dict[tuple[int, int, int], tuple[str, float]] = {}
        self._job_reply_ctx: dict[tuple[int, int], tuple[list[dict[str, Any]], float]] = {}
        self._recent_job_ctx: deque[tuple[dict[str, Any], float]] = deque(maxlen=64)
        # The songs of playlists the archiver made, by the command that asked a bot for one.
        self._next_links = 0.0
        self._expected: OrderedDict[tuple[int, int], list[dict[str, Any]]] = OrderedDict()
        self._archive_send_times: deque[float] = deque(maxlen=64)
        self._archive_burst_limit: int = 5
        self._archive_pace_interval: float = 3.2
        self._archive_slowdown: float = 1.0
        self._batch_limit: int = self.COPY_BATCH_MAX
        # Messages delivered in this run, so a copy doesn't have to fetch them again.
        self._live_messages: OrderedDict[tuple[int, int], Any] = OrderedDict()
        self._verdicts: OrderedDict[tuple[int, int], tuple[str, str]] = OrderedDict()
        self._copy_results: OrderedDict[tuple[int, int], str] = OrderedDict()
        self._copied_track_ids: OrderedDict[tuple[int, int], int] = OrderedDict()
        self._ingest_locks: dict[tuple[int, int], asyncio.Lock] = {}
        self._copy_wake = asyncio.Event()
        self._copy_task: asyncio.Task[None] | None = None
        self.catching_up = False
        self.is_busy: Callable[[], bool] = lambda: False
        # Called with a job id once every track of that job has been copied (or given up on).
        self.on_job_copied: Callable[[int], Any] | None = None
        self.scan_state: dict[str, Any] = {
            "running": False,
            "scanned": 0,
            "indexed": 0,
            "last_scan": "",
            "error": "",
        }

    def register_job_message(
        self, chat_id: int, msg_id: int, job_ctx: dict[str, Any] | None
    ) -> None:
        """Bind a command or bot-reply message ID to a requesting webhook job context (supports multi-link batches)."""
        if not job_ctx or not str(job_ctx.get("media_id") or "").strip():
            return
        cid = int(chat_id or 0)
        mid = int(msg_id or 0)
        if cid == 0 or mid <= 0:
            return
        now = time.monotonic()
        key = (cid, mid)
        media_id = str(job_ctx.get("media_id") or "").strip()
        prev = self._job_reply_ctx.get(key)
        if prev is not None and (now - prev[1]) <= self._JOB_CTX_TTL:
            ctxs = list(prev[0])
            if not any(str(c.get("media_id") or "").strip() == media_id for c in ctxs):
                ctxs.append(job_ctx)
            self._job_reply_ctx[key] = (ctxs, now)
        else:
            self._job_reply_ctx[key] = ([job_ctx], now)
        if len(self._job_reply_ctx) > self._JOB_CTX_MAX:
            expired = [
                k for k, (_, ts) in self._job_reply_ctx.items() if now - ts > self._JOB_CTX_TTL
            ]
            for k in expired:
                self._job_reply_ctx.pop(k, None)
            while len(self._job_reply_ctx) > self._JOB_CTX_MAX:
                self._job_reply_ctx.pop(next(iter(self._job_reply_ctx)), None)

    def expect_songs(self, chat_id: int, msg_id: int, songs: list[dict[str, Any]]) -> None:
        """The bot will answer message ``msg_id`` with these songs, numbered in this order."""
        self._remember(self._expected, (int(chat_id), int(msg_id)), songs, cap=16)

    def register_batch_job_messages(
        self, chat_id: int, msg_id: int, job_ctxs: list[dict[str, Any]]
    ) -> None:
        """Bind all webhook job contexts from a multi-link /rip batch to the shared command/reply msg ID."""
        for ctx in job_ctxs:
            self.register_job_message(chat_id, msg_id, ctx)

    def register_active_job(self, job_ctx: dict[str, Any] | None) -> None:
        """Record an active song job as a title/artist fallback if a bot omits reply_to."""
        if not job_ctx or not str(job_ctx.get("media_id") or "").strip():
            return
        self._recent_job_ctx.append((job_ctx, time.monotonic()))

    @staticmethod
    def _match_track_to_ctx_list(
        ctxs: list[dict[str, Any]], track: Any
    ) -> dict[str, Any] | None:
        if not ctxs:
            return None
        if len(ctxs) == 1:
            return ctxs[0]
        # Pass 1: strict dedupe-quality match (title + artist + version + duration).
        for ctx in ctxs:
            nt = str(ctx.get("norm_title") or "")
            if not nt:
                continue
            if tracks_match_for_dedupe(
                nt,
                str(ctx.get("norm_artist") or ""),
                str(ctx.get("version_tag") or ""),
                int(ctx.get("duration") or 0),
                track.norm_title,
                track.norm_artist,
                track.version_tag,
                int(track.duration or 0),
                duration_tolerance=12,
            ):
                return ctx
        # Pass 2: relaxed title containment match scoped strictly to this <=5-item batch.
        tr_t = str(getattr(track, "norm_title", "") or "")
        if tr_t:
            best_ctx: dict[str, Any] | None = None
            best_score = 0
            for ctx in ctxs:
                nt = str(ctx.get("norm_title") or "")
                if not nt:
                    continue
                if nt == tr_t:
                    score = 100
                elif nt in tr_t or tr_t in nt:
                    score = 70
                else:
                    t_words = {w for w in tr_t.split() if len(w) >= 2}
                    c_words = {w for w in nt.split() if len(w) >= 2}
                    overlap = len(t_words & c_words)
                    score = int(50 * overlap / max(1, len(c_words))) if overlap else 0
                if score > best_score:
                    best_score = score
                    best_ctx = ctx
            if best_ctx is not None and best_score >= 45:
                return best_ctx
        return None

    def resolve_job_context(
        self, chat_id: int, reply_to: int | None, track: Any
    ) -> dict[str, Any] | None:
        """Resolve which BitChord media_id requested an incoming group/DM audio upload."""
        now = time.monotonic()
        if reply_to is not None:
            hit = self._job_reply_ctx.get((int(chat_id), int(reply_to)))
            if hit is not None and (now - hit[1]) <= self._JOB_CTX_TTL:
                matched = self._match_track_to_ctx_list(hit[0], track)
                if matched is not None:
                    return matched
        # Fallback: match against recent active webhook jobs (newest first).
        for ctx, ts in reversed(self._recent_job_ctx):
            if (now - ts) > self._ACTIVE_JOB_TTL:
                continue
            nt = str(ctx.get("norm_title") or "")
            if not nt:
                continue
            if tracks_match_for_dedupe(
                nt,
                str(ctx.get("norm_artist") or ""),
                str(ctx.get("version_tag") or ""),
                int(ctx.get("duration") or 0),
                track.norm_title,
                track.norm_artist,
                track.version_tag,
                int(track.duration or 0),
                duration_tolerance=10,
            ):
                return ctx
        return None

    async def attach(self, client: Any) -> None:
        """Bind to a live Telethon client, resolve bot IDs, and register event handlers."""
        self.detach()
        self.client = client
        await self.resolve_bots()
        self._register_handlers()

    def start_background(self) -> None:
        """Start copying saved deliveries and collecting uploads that arrived while offline."""
        if self._copy_task is None or self._copy_task.done():
            self.catching_up = True
            self._copy_task = asyncio.create_task(self._background_loop(), name="archive-copier")

    def wake_copier(self) -> None:
        self._copy_wake.set()

    async def stop_background(self) -> None:
        task, self._copy_task = self._copy_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _background_loop(self) -> None:
        next_sweep = 0.0
        while True:
            try:
                if self.client is not None and self.bot_ids and time.monotonic() >= next_sweep:
                    await self.catch_up()
                    next_sweep = time.monotonic() + self.CATCH_UP_INTERVAL
                self._copy_wake.clear()
                if self.client is not None:
                    await self.drain_copies()
                    await self.link_unsearchable()
                self.catching_up = False
                try:
                    await asyncio.wait_for(self._copy_wake.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.catching_up = False
                self.logs.error("harvester", f"Archive copier error: {exc}")
                await asyncio.sleep(5.0)

    def _monitored_chats(self) -> list[int]:
        cfg = self.config_mgr.config
        chats: list[int] = []
        for cid in (
            cfg.download_group_1_id,
            cfg.download_group_2_id,
            self.bot_id_by_kind.get("lossless"),
            self.bot_id_by_kind.get("alac"),
        ):
            if cid is not None and int(cid) not in chats:
                chats.append(int(cid))
        return chats

    async def catch_up(self) -> int:
        """Collect bot uploads posted since the last sweep (after a restart or a dropped connection)."""
        iter_messages = getattr(self.client, "iter_messages", None)
        if not callable(iter_messages) or self.config_mgr.config.archive_channel_id is None:
            return 0
        found = 0
        for chat_id in self._monitored_chats():
            key = f"last_sweep:{chat_id}"
            last = int(await self.db.get_meta(key) or 0) or await self.db.latest_seen_message(chat_id)
            try:
                limit = self.CATCH_UP_LIMIT if last else 1
                messages = [m async for m in iter_messages(chat_id, min_id=last, limit=limit)]
            except Exception as exc:
                self.logs.warn("harvester", f"Could not check chat {chat_id} for missed uploads: {exc}")
                continue
            if not messages:
                continue
            if last:
                for message in sorted(messages, key=lambda m: int(m.id)):
                    known = await self.db.is_message_seen(chat_id, int(message.id))
                    verdict, _ = await self.ingest(message)
                    if verdict == "staged" and not known:
                        found += 1
            await self.db.set_meta(key, str(max(int(m.id) for m in messages)))
        if found:
            self.logs.info("harvester", f"Recovered {found} upload(s) that arrived while offline.")
        return found

    def detach(self) -> None:
        if self.client is not None:
            for handler in self._handlers:
                try:
                    self.client.remove_event_handler(handler)
                except Exception:
                    pass
        self._handlers.clear()
        self.client = None

    async def reload_handlers(self) -> None:
        if self.client is None:
            return
        for handler in self._handlers:
            try:
                self.client.remove_event_handler(handler)
            except Exception:
                pass
        self._handlers.clear()
        await self.resolve_bots()
        self._register_handlers()

    async def resolve_bots(self) -> dict[int, str]:
        self.bot_ids.clear()
        self.bot_id_by_kind.clear()
        if self.client is None:
            return self.bot_ids

        cfg = self.config_mgr.config
        targets = (
            ("backup", cfg.bot_backup),
            ("alac", cfg.bot_alac),
            ("lossless", cfg.bot_lossless),
        )
        for kind, handle in targets:
            username = bot_username_key(handle)
            if not username:
                continue
            try:
                entity = await call_with_flood_wait(
                    self.client.get_entity,
                    handle,
                    max_wait=cfg.max_flood_wait,
                    logs=self.logs,
                )
                uid = int(entity.id)
                self.bot_ids[uid] = kind
                self.bot_id_by_kind[kind] = uid
                self.logs.info("harvester", f"Resolved {handle} -> ID {uid}")
            except Exception as exc:
                self.logs.warn("harvester", f"Could not resolve bot {handle}: {exc}")
        return self.bot_ids

    def _register_handlers(self) -> None:
        if self.client is None:
            return
        cfg = self.config_mgr.config

        monitored_chats: list[int] = []
        for cid in (cfg.download_group_1_id, cfg.download_group_2_id):
            if cid is not None and cid not in monitored_chats:
                monitored_chats.append(int(cid))
        dm_chats: list[int] = []
        for kind in ("lossless", "alac"):
            bot_uid = self.bot_id_by_kind.get(kind)
            if bot_uid is not None and bot_uid not in monitored_chats:
                monitored_chats.append(int(bot_uid))
                dm_chats.append(int(bot_uid))
        if monitored_chats:
            self.client.add_event_handler(
                self.on_group_message, events.NewMessage(chats=monitored_chats)
            )
            self._handlers.append(self.on_group_message)
            dm_note = f" + donor DMs {dm_chats}" if dm_chats else ""
            self.logs.info(
                "harvester",
                f"Monitoring download chats: {[c for c in monitored_chats if c not in dm_chats]}{dm_note}",
            )

        if cfg.archive_channel_id is not None:
            self.client.add_event_handler(
                self.on_archive_deleted, events.MessageDeleted(chats=[int(cfg.archive_channel_id)])
            )
            self._handlers.append(self.on_archive_deleted)

        if cfg.requests_channel_id is not None:
            self.client.add_event_handler(
                self.on_request_message,
                events.NewMessage(chats=[cfg.requests_channel_id]),
            )
            self._handlers.append(self.on_request_message)
            self.logs.info(
                "harvester", f"Watching requests channel: {cfg.requests_channel_id}"
            )

    def _cache_reply_header(self, chat_id: int, sender_id: int, reply_to: int, caption: str) -> None:
        now = time.monotonic()
        key = (chat_id, sender_id, reply_to)
        self._reply_context[key] = (caption, now)
        if len(self._reply_context) > self._REPLY_CTX_MAX:
            expired = [k for k, (_, ts) in self._reply_context.items() if now - ts > self._REPLY_CTX_TTL]
            for k in expired:
                self._reply_context.pop(k, None)
            while len(self._reply_context) > self._REPLY_CTX_MAX:
                oldest = next(iter(self._reply_context))
                self._reply_context.pop(oldest, None)

    async def _get_reply_header_caption(self, chat_id: int, sender_id: int, reply_to: int) -> str:
        key = (chat_id, sender_id, reply_to)
        now = time.monotonic()
        cached = self._reply_context.get(key)
        if cached is not None and (now - cached[1]) <= self._REPLY_CTX_TTL:
            return cached[0]

        # Cache miss (e.g., server restarted mid-album): scan recent chat messages once.
        found = ""
        get_messages = getattr(self.client, "get_messages", None)
        if callable(get_messages):
            try:
                recent = await call_with_flood_wait(
                    get_messages,
                    chat_id,
                    limit=20,
                    max_wait=self.config_mgr.config.max_flood_wait,
                    logs=self.logs,
                )
                for recent_msg in recent or ():
                    if int(getattr(recent_msg, "sender_id", 0) or 0) != sender_id:
                        continue
                    if _reply_to_id(recent_msg) != reply_to:
                        continue
                    if extract_message_audio_attrs(recent_msg):
                        continue
                    text = str(
                        getattr(recent_msg, "raw_text", None)
                        or getattr(recent_msg, "message", None)
                        or ""
                    )
                    if _is_album_header_text(text):
                        found = text
                        break
            except Exception as exc:
                self.logs.warn("harvester", f"Could not look up album header for reply #{reply_to}: {exc}")

        self._cache_reply_header(chat_id, sender_id, reply_to, found)
        return found

    async def _pace_archive_send(self) -> None:
        """Keep Archive Channel writes under Telegram's ~20 calls/min limit during large album dumps."""
        now = time.monotonic()
        cutoff = now - 60.0
        while self._archive_send_times and self._archive_send_times[0] < cutoff:
            self._archive_send_times.popleft()
        if len(self._archive_send_times) >= self._archive_burst_limit:
            elapsed = now - self._archive_send_times[-1]
            delay = self._archive_pace_interval * self._archive_slowdown - elapsed
            if delay > 0:
                await asyncio.sleep(delay)
        self._archive_send_times.append(time.monotonic())

    def _note_flood(self) -> None:
        self._archive_slowdown = min(8.0, self._archive_slowdown * 2.0)
        self._batch_limit = max(1, self._batch_limit // 2)

    def _note_copy_ok(self) -> None:
        self._archive_slowdown = max(1.0, self._archive_slowdown * 0.9)
        self._batch_limit = min(self.COPY_BATCH_MAX, self._batch_limit + 1)

    async def copy_to_archive(
        self, archive_peer: Any, message: Any, caption_override: str | None = None
    ) -> int:
        """Zero-disk server-side copy into Archive Channel keeping the full caption."""
        cfg = self.config_mgr.config
        effective_max_wait = max(int(cfg.max_flood_wait or 0), 900)
        if caption_override:
            # Server-side media reference copy (zero disk) attaching inherited album quality caption.
            sent = await call_with_flood_wait(
                self.client.send_file,
                archive_peer,
                file=message.media,
                caption=caption_override,
                max_wait=effective_max_wait,
                logs=self.logs,
            )
            return _extract_msg_id(sent)

        try:
            forwarded = await call_with_flood_wait(
                self.client.forward_messages,
                archive_peer,
                message.id,
                from_peer=message.chat_id,
                drop_author=True,
                max_wait=effective_max_wait,
                logs=self.logs,
            )
            return _extract_msg_id(forwarded)
        except FloodWaitError:
            raise
        except ChatForwardsRestrictedError:
            self.logs.warn(
                "harvester",
                "forward_messages restricted; falling back to media-reference send_file",
            )
        except Exception as exc:
            self.logs.warn(
                "harvester",
                f"forward_messages failed ({exc}); falling back to media-reference send_file",
            )

        sent = await call_with_flood_wait(
            self.client.send_file,
            archive_peer,
            file=message.media,
            caption=getattr(message, "raw_text", None) or "",
            formatting_entities=getattr(message, "entities", None),
            max_wait=effective_max_wait,
            logs=self.logs,
        )
        return _extract_msg_id(sent)

    async def on_group_message(self, event: Any) -> None:
        """Judge and save an upload. Copying happens elsewhere.

        Telethon calls the handlers of one message in turn, so waiting for the copy here would keep
        the download lane from hearing that its file has arrived.
        """
        message = getattr(event, "message", event)
        if self._copy_task is not None and not self._copy_task.done():
            await self.ingest(message)
        else:
            await self.process_group_message(message)

    async def on_archive_deleted(self, event: Any) -> None:
        """The owner deleted something from the Archive: forget it, so BitChord isn't sent there."""
        removed = await self.db.forget_tracks([int(i) for i in getattr(event, "deleted_ids", None) or ()])
        if removed:
            self.logs.info("harvester", f"{removed} track(s) were deleted from the archive and forgotten.")

    @staticmethod
    def _remember(store: OrderedDict[Any, Any], key: Any, value: Any, cap: int = 1024) -> None:
        store[key] = value
        store.move_to_end(key)
        while len(store) > cap:
            store.popitem(last=False)

    async def ingest(
        self, message: Any, job: dict[str, Any] | None = None, job_ctx: dict[str, Any] | None = None
    ) -> tuple[str, str]:
        """Judge one bot upload and save it for copying.

        Returns ("staged", ""), ("rejected", reason) or ("ignored", reason). Safe to call twice for
        the same message: the second call only attaches the job that asked for it.
        """
        key = (int(getattr(message, "chat_id", 0) or 0), int(getattr(message, "id", 0) or 0))
        lock = self._ingest_locks.setdefault(key, asyncio.Lock())
        try:
            async with lock:
                known = self._verdicts.get(key)
                if known is None:
                    known = await self._judge(message, key, job, job_ctx)
                    if known[0] != "ignored" or known[1] == "already_seen":
                        self._remember(self._verdicts, key, known)
                elif known[0] == "staged" and job is not None:
                    linked = await self.db.link_copy_to_job(
                        *key, int(job["id"]), int(job.get("priority") or 0), job_ctx
                    )
                    if not linked and job_ctx:
                        await self._map_finished_copy(key, job_ctx)
                if known[0] == "staged":
                    self._copy_wake.set()
                return known
        finally:
            if not lock.locked():
                self._ingest_locks.pop(key, None)

    async def _judge(
        self,
        message: Any,
        key: tuple[int, int],
        job: dict[str, Any] | None,
        job_ctx: dict[str, Any] | None,
    ) -> tuple[str, str]:
        """Check who sent the upload and whether it is really lossless, then save it."""
        cfg = self.config_mgr.config
        if cfg.archive_channel_id is None:
            return "ignored", "no_archive"
        sender_id = getattr(message, "sender_id", None)
        if sender_id is None:
            return "ignored", "ignored_no_sender"
        sender_int = int(sender_id)
        bot_kind = self.bot_ids.get(sender_int)
        if not bot_kind:
            return "ignored", "ignored_non_bot"

        chat_id, msg_id = key
        reply_to = _reply_to_id(message)
        attrs = extract_message_audio_attrs(message)

        if not attrs:
            # Cache album cover/summary captions (e.g. The Apple Music bot /amdl album batches).
            raw_text = str(getattr(message, "raw_text", None) or getattr(message, "message", None) or "")
            if _is_album_header_text(raw_text):
                if reply_to is not None:
                    self._cache_reply_header(chat_id, sender_int, reply_to, raw_text)
                elif chat_id == sender_int:
                    # Private DM album header without reply_to_msg_id.
                    self._cache_reply_header(chat_id, sender_int, 0, raw_text)
            return "ignored", "ignored_not_media"

        if await self.db.is_message_seen(chat_id, msg_id):
            return "ignored", "already_seen"

        inherited_header = ""
        if not (attrs.get("caption") or "").strip():
            if reply_to is not None:
                inherited_header = await self._get_reply_header_caption(chat_id, sender_int, reply_to)
            elif chat_id == sender_int:
                cached_dm = self._reply_context.get((chat_id, sender_int, 0))
                if cached_dm is not None and (time.monotonic() - cached_dm[1]) <= 180.0:
                    inherited_header = cached_dm[0]
            if inherited_header:
                attrs["caption"] = inherited_header

        accepted, reason, track = evaluate_bot_audio(bot_kind=bot_kind, **attrs)
        if not accepted or track is None:
            await self.db.mark_message_seen(chat_id, msg_id)
            await self.db.increment_stat("total_rejected")
            self.logs.info("filter", f"[{bot_kind}] {reason}: {attrs.get('file_name') or msg_id}")
            return "rejected", reason

        quality = ""
        if track.format == "flac" and listed_qualities(attrs.get("caption")):
            if own := await self.quality_in_file(message):
                track.bit_depth, track.sample_rate = own
            quality = f"{track.bit_depth}bit-{track.sample_rate:g}kHz FLAC"

        asked = asked_song(track, self._expected.get((chat_id, reply_to or 0)) or [])
        names = []
        if asked and is_translated(track.title, asked["title"]):
            names.append([track.title, track.artist])
            track.title, track.artist = str(asked["title"]), str(asked["artists"])
            track.norm_title, track.norm_artist = normalize_title(track.title), normalize_artist(track.artist)

        caption_override = ""
        if inherited_header:
            caption_override = _build_batch_track_caption(inherited_header, track.title, quality)
            track.caption = caption_override

        context = job_ctx or self.resolve_job_context(chat_id, reply_to, track)
        priority = PRIORITY_PASSIVE
        if job is not None:
            priority = int(job.get("priority") or 0)
        elif context is not None:
            priority = job_priority(str(context.get("source") or "webhook"))
        if context is None and asked:
            context = {"title": asked["title"], "artists": asked["artists"], "duration": asked["duration"], "names": names}
        self._remember(self._live_messages, key, message, cap=256)
        await self.db.stage_copy(
            chat_id,
            msg_id,
            track,
            caption_override=caption_override,
            context=context,
            job_id=int(job["id"]) if job is not None else 0,
            priority=priority,
        )
        return "staged", ""

    async def quality_in_file(self, message: Any) -> tuple[int, float] | None:
        """What a FLAC file says about itself. Its first bytes are enough."""

        async def head() -> bytes:
            async for chunk in self.client.iter_download(message.document, request_size=4096, limit=1):
                return bytes(chunk)
            return b""

        try:
            return read_flac_quality(await asyncio.wait_for(head(), self.HEAD_SECONDS))
        except Exception as exc:
            self.logs.warn("harvester", f"Couldn't read the quality inside file #{message.id}: {exc!r}")
            return None

    async def process_group_message(self, message: Any) -> str:
        """Filter, deduplicate and copy a single bot upload into the Archive."""
        verdict, reason = await self.ingest(message)
        if verdict == "ignored":
            return reason
        if verdict == "rejected":
            return "rejected"
        return await self.wait_copied(int(message.chat_id), int(message.id))

    async def wait_copied(self, chat_id: int, msg_id: int) -> str:
        """Copy saved deliveries, most urgent first, until this one is settled."""
        key = (int(chat_id), int(msg_id))
        await self.drain_copies(until=key)
        return self._copy_results.get(key, "copy_pending")

    async def drain_copies(self, until: tuple[int, int] | None = None) -> None:
        """Copy every delivery that is due. Only one caller works at a time."""
        while True:
            async with self._archive_lock:
                if until is not None and until in self._copy_results:
                    return
                due = await self.db.due_copies(limit=self.COPY_BATCH_MAX * 2)
                if not due:
                    return
                if await self._settle_duplicates(due):
                    continue
                await self._pace_archive_send()
                # Chosen after the pause, so a live song that just arrived goes first.
                await self._copy_next_batch()

    async def _settle_duplicates(self, due: list[dict[str, Any]]) -> bool:
        """Finish uploads the Archive already has. Nothing is sent, so there is nothing to pace."""
        settled = False
        for item in due:
            existing = await self._find_existing(item)
            if existing is not None and item["track"].quality_rank <= (
                int(existing["bit_depth"]),
                float(existing["sample_rate"]),
            ):
                await self._settle_copy(item, lambda it=item, ex=existing: self._copy_one(it, ex))
                settled = True
        return settled

    async def _copy_next_batch(self) -> None:
        due = await self.db.due_copies(limit=self.COPY_BATCH_MAX * 2)
        batch: list[dict[str, Any]] = []
        for item in due:
            existing = await self._find_existing(item)
            if existing is not None:
                if not batch:
                    await self._settle_copy(item, lambda it=item, ex=existing: self._copy_one(it, ex))
                    return
                continue
            if batch and item["chat_id"] != batch[0]["chat_id"]:
                continue
            if batch and bool(item["caption_override"]) != bool(batch[0]["caption_override"]):
                continue
            if any(self._same_recording(item["track"], other["track"]) for other in batch):
                continue
            batch.append(item)
            if len(batch) >= self._batch_limit:
                break
        if len(batch) == 1:
            await self._settle_copy(batch[0], lambda: self._copy_one(batch[0], None))
        elif batch:
            await self._copy_batch(batch)

    @staticmethod
    def _same_recording(a: Any, b: Any) -> bool:
        return tracks_match_for_dedupe(
            a.norm_title, a.norm_artist, a.version_tag, int(a.duration or 0),
            b.norm_title, b.norm_artist, b.version_tag, int(b.duration or 0),
        )

    async def _find_existing(self, item: dict[str, Any]) -> dict[str, Any] | None:
        track = item["track"]
        return await self.db.find_matching_track(
            track.norm_title, track.norm_artist, track.version_tag, track.duration
        )

    async def _send_batch(self, batch: list[dict[str, Any]]) -> Any:
        """Copy several tracks in one call. Songs of an album have no caption, so they are sent anew with one."""
        archive_peer, chat_id = int(self.config_mgr.config.archive_channel_id), int(batch[0]["chat_id"])
        ids = [int(item["msg_id"]) for item in batch]
        if not batch[0]["caption_override"]:
            return await self.client.forward_messages(archive_peer, ids, from_peer=chat_id, drop_author=True)
        lost = [i for i in ids if (chat_id, i) not in self._live_messages]
        if lost:
            for message in await self.client.get_messages(chat_id, ids=lost):
                if message is not None:
                    self._remember(self._live_messages, (chat_id, int(message.id)), message, cap=256)
        try:
            return await self.client.send_file(
                archive_peer,
                file=[self._live_messages[chat_id, i].media for i in ids],
                caption=[item["caption_override"] for item in batch],
            )
        except FloodWaitError:
            raise
        except Exception:
            for i in ids:  # a file can't be sent by an old message forever, so fetch them again
                self._live_messages.pop((chat_id, i), None)
            raise

    async def _copy_batch(self, batch: list[dict[str, Any]]) -> None:
        """Copy several tracks in one call. Anything Telegram skips is retried on its own."""
        try:
            sent = await self._send_batch(batch)
        except FloodWaitError as exc:
            self._note_flood()
            wait_s = int(getattr(exc, "seconds", 0) or 0) + 2
            self.logs.warn("telegram", f"Telegram asked for a {wait_s}s pause; copying more slowly.")
            await asyncio.sleep(wait_s)
            return
        except Exception as exc:
            self.logs.warn("harvester", f"Batch copy failed ({exc}); copying one at a time.")
            sent = None
        results = list(sent) if isinstance(sent, (list, tuple)) and len(sent) == len(batch) else [None] * len(batch)
        for item, message in zip(batch, results):
            if message is not None:
                new_id = int(message.id)
                async with self.db.conn.together():  # Telegram has it, so what is left is only bookkeeping
                    await self._settle_copy(item, lambda it=item, nid=new_id: self._record_new(it, nid))
        missed = [item for item, message in zip(batch, results) if message is None]
        for idx, item in enumerate(missed):
            if idx:
                await self._pace_archive_send()
            await self._settle_copy(item, lambda it=item: self._copy_one(it, None))
        if not missed:
            self._note_copy_ok()

    async def _settle_copy(self, item: dict[str, Any], action: Callable[[], Any]) -> None:
        """Run one copy; on failure keep it saved and try again later."""
        key = (int(item["chat_id"]), int(item["msg_id"]))
        name = f"{item['track'].title} — {item['track'].artist or 'Unknown'}"
        try:
            result = await action()
        except asyncio.CancelledError:
            raise
        except FloodWaitError as exc:
            self._note_flood()
            wait_s = int(getattr(exc, "seconds", 0) or 0) + 2
            await self.db.postpone_copy(int(item["id"]), wait_s, f"Telegram pause {wait_s}s", count=False)
            self.logs.warn("harvester", f"Copy of {name} postponed {wait_s}s by Telegram.")
            return
        except Exception as exc:
            if self.client is None or isinstance(exc, ConnectionError):
                await self.db.postpone_copy(int(item["id"]), 15.0, f"Telegram is out of reach: {exc}", count=False)
                return
            attempts = int(item["attempts"])
            if attempts < len(self.COPY_RETRY_DELAYS):
                delay = self.COPY_RETRY_DELAYS[attempts]
                await self.db.postpone_copy(int(item["id"]), delay, str(exc))
                self.logs.warn("harvester", f"Copy of {name} failed ({exc}); retrying in {delay:.0f}s.")
                return
            await self.db.fail_copy(int(item["id"]), str(exc))
            self.logs.error("harvester", f"Giving up copying {name}: {exc}")
            result = "copy_failed"
        else:
            await self.db.finish_copy(int(item["id"]))
        self._live_messages.pop(key, None)
        self._remember(self._copy_results, key, result)
        # Read the job again: it may have been attached while the copy was running.
        job_id = int(item["job_id"])
        if job_id == 0 and result == "copy_failed":
            fresh = await self.db.get_copy(*key)
            job_id = int(fresh["job_id"]) if fresh else 0
        await self._job_copy_settled(job_id)

    async def _job_copy_settled(self, job_id: int) -> None:
        if job_id <= 0 or self.on_job_copied is None:
            return
        if (await self.db.copy_counts(job_id))["pending"] == 0:
            await self.on_job_copied(job_id)

    async def _load_message(self, item: dict[str, Any]) -> Any:
        key = (int(item["chat_id"]), int(item["msg_id"]))
        message = self._live_messages.get(key)
        if message is None:
            message = await self.client.get_messages(key[0], ids=key[1])
            if message is None:
                raise RuntimeError("the bot's message no longer exists")
        return message

    async def _copy_one(self, item: dict[str, Any], existing: dict[str, Any] | None) -> str:
        """Copy one track, replacing a lower-quality copy or keeping an equal or better one."""
        cfg = self.config_mgr.config
        track = item["track"]
        archive_peer = int(cfg.archive_channel_id)
        if existing is not None:
            old_rank = (int(existing["bit_depth"]), float(existing["sample_rate"]))
            if track.quality_rank <= old_rank:
                await self._map_to_track(await self._context_of(item), existing)
                await self.db.increment_stat("total_duplicates_skipped")
                self.logs.info(
                    "harvester",
                    f"Skipped duplicate (<= existing quality): {track.title} — {track.artist or 'Unknown'}",
                )
                self._note_copied(item, existing)
                await self._settle_waiting_songs(existing)
                return "duplicate"

        message = await self._load_message(item)
        new_msg_id = await self.copy_to_archive(
            archive_peer, message, caption_override=item["caption_override"] or None
        )
        if existing is None:
            return await self._record_new(item, new_msg_id)

        # The better copy is already in the Archive, so the song is never missing in between.
        old_msg_id = int(existing["archive_msg_id"])
        await self.db.replace_track_archive(int(existing["id"]), new_msg_id, track)
        mappings = await self.db.update_media_mapping_msg(old_msg_id, new_msg_id, archive_peer)
        context = await self._context_of(item)
        media_id = str((context or {}).get("media_id") or "")
        if media_id and media_id not in {str(m["media_id"]) for m in mappings}:
            extra = await self.db.upsert_media_mapping(
                media_id=media_id,
                chat_id=archive_peer,
                msg_id=new_msg_id,
                title=str(context.get("title") or track.title),
                artists=str(context.get("artists") or track.artist),
                duration=int(context.get("duration") or track.duration),
                track_id=int(existing["id"]),
            )
            if extra is not None:
                mappings.append(extra)
        for m in mappings or [{}]:
            self.events.publish(
                "upgraded",
                chat_id=archive_peer,
                msg_id=new_msg_id,
                media_id=str(m.get("media_id") or ""),
                title=str(m.get("title") or track.title),
                artists=str(m.get("artists") or track.artist),
                duration=int(m.get("duration") or track.duration),
                format_name=track.format,
                bit_depth=track.bit_depth,
                sample_rate=track.sample_rate,
            )
        try:
            await call_with_flood_wait(
                self.client.delete_messages,
                archive_peer,
                old_msg_id,
                max_wait=cfg.max_flood_wait,
                logs=self.logs,
            )
        except Exception as exc:
            self.logs.warn("harvester", f"Could not delete superseded archive msg {old_msg_id}: {exc}")
        await self.db.increment_stat("total_upgraded")
        self.logs.info(
            "harvester",
            f"Upgraded: {track.title} — {track.artist or 'Unknown'} "
            f"({old_rank[0]}-bit/{old_rank[1]:g}kHz → "
            f"{track.bit_depth}-bit/{track.sample_rate:g}kHz {track.format.upper()})",
        )
        row = await self.db.find_track_by_id(int(existing["id"]))
        if row is not None:
            self._note_copied(item, row)
            await self._learn_names(context, row)
            await self._settle_waiting_songs(row)
        return "upgraded"

    async def _record_new(self, item: dict[str, Any], new_msg_id: int) -> str:
        """Index a freshly copied track and tell BitChord about it."""
        track = item["track"]
        await self.db.upsert_track(new_msg_id, track)
        await self.db.increment_stat("total_archived")
        row = await self.db.find_track_by_msg(new_msg_id)
        self._note_copied(item, row)
        context = await self._context_of(item)
        link = None
        if searched_differently(row["title"], row["artist"]):
            song = (int(row["id"]), new_msg_id, row["title"], row["artist"], row["duration"])
            await self.db.link_songs(int(self.config_mgr.config.archive_channel_id or 0), [song])
            link = {"media_id": f"title:{row['id']}"}
        if context and context.get("media_id"):
            await self._map_to_track(context, row, event="archived")
        else:
            await self._learn_names(context, row)
            self._publish_track("archived", row, link)
        self.logs.info(
            "harvester",
            f"Archived: {track.title} — {track.artist or 'Unknown'} "
            f"({track.bit_depth}-bit/{track.sample_rate:g}kHz {track.format.upper()})",
        )
        await self._settle_waiting_songs(row)
        return "archived"

    def _note_copied(self, item: dict[str, Any], row: dict[str, Any]) -> None:
        key = (int(item["chat_id"]), int(item["msg_id"]))
        self._remember(self._copied_track_ids, key, int(row["id"]))

    async def _context_of(self, item: dict[str, Any]) -> dict[str, Any] | None:
        """The request behind a copy. Read late, because the job may be attached during the copy."""
        fresh = await self.db.get_copy(int(item["chat_id"]), int(item["msg_id"]))
        if fresh is not None:
            item["job_id"] = fresh["job_id"]
            return fresh["context"]
        return item["context"]

    def _publish_track(
        self, event: str, row: dict[str, Any], context: dict[str, Any] | None = None
    ) -> None:
        ctx = context or {}
        self.events.publish(
            event,
            chat_id=int(self.config_mgr.config.archive_channel_id or 0),
            msg_id=int(row["archive_msg_id"]),
            media_id=str(ctx.get("media_id") or ""),
            title=str(ctx.get("title") or row.get("title") or ""),
            artists=str(ctx.get("artists") or row.get("artist") or ""),
            duration=int(ctx.get("duration") or row.get("duration") or 0),
            format_name=str(row.get("format") or ""),
            bit_depth=int(row.get("bit_depth") or 0),
            sample_rate=float(row.get("sample_rate") or 0.0),
        )

    async def _learn_names(self, context: dict[str, Any] | None, row: dict[str, Any]) -> None:
        if context and context.get("title"):
            names = [(str(context["title"]), str(context.get("artists") or ""))]
            names += [(str(t), str(a)) for t, a in context.get("names") or ()]
            await self.db.add_track_aliases(int(row["id"]), names)

    async def _map_to_track(
        self, context: dict[str, Any] | None, row: dict[str, Any], event: str = "mapped"
    ) -> None:
        """Link the requesting BitChord song to an Archived track and announce it."""
        if not context:
            return
        await self._learn_names(context, row)
        media_id = str(context.get("media_id") or "").strip()
        if not media_id:
            return
        await self.db.upsert_media_mapping(
            media_id=media_id,
            chat_id=int(self.config_mgr.config.archive_channel_id or 0),
            msg_id=int(row["archive_msg_id"]),
            title=str(context.get("title") or row.get("title") or ""),
            artists=str(context.get("artists") or row.get("artist") or ""),
            duration=int(context.get("duration") or row.get("duration") or 0),
            track_id=int(row["id"]),
        )
        self._publish_track(event, row, context)

    map_request = _map_to_track

    async def _map_finished_copy(self, key: tuple[int, int], context: dict[str, Any]) -> None:
        """The copy finished before its job was attached: link the job's song to it now."""
        row = await self.db.find_track_by_id(self._copied_track_ids.get(key, 0))
        if row is not None:
            await self._map_to_track(context, row)

    async def _settle_waiting_songs(self, row: dict[str, Any]) -> None:
        """Finish songs that were waiting for an album as soon as their track is Archived."""
        waiting = await self.db.waiting_titles()
        names = await self.db.track_names(int(row["id"])) if waiting else set()
        for job_id, title in waiting:
            if names.isdisjoint(title_names(title)):
                continue  # only the songs that share a name with the track are worth a look
            job = await self.db.get_job(job_id)
            if job is None or job["status"] != "waiting":
                continue
            hit = await self.db.find_archived(title, str(job["artists"]), int(job["duration"] or 0))
            if hit is None or int(hit["id"]) != int(row["id"]):
                continue
            await self._map_to_track(job, row)
            names = await self.db.track_names(int(row["id"]))  # it goes by this song's name too now
            await self.db.complete_job(int(job["id"]), "done")
            self.logs.info("harvester", f"Job #{job['id']} finished by its album: {job['query']}")

    @property
    def playlist_importer(self) -> Any:
        if self._playlist_importer is None:
            from playlist_importer import PlaylistImporter
            if self._spotify_auth is None:
                from spotify_auth import SpotifyAuthManager

                self._spotify_auth = SpotifyAuthManager(self.config_mgr, logs=self.logs)
            self._playlist_importer = PlaylistImporter(
                logs=self.logs, spotify_auth=self._spotify_auth
            )
        return self._playlist_importer

    async def _queue_whole_playlist(
        self, result: Any, outcomes: list[tuple[str, int | None]], source: str
    ) -> int:
        """Have the lossless bot fetch a Spotify playlist with one command, when most of it is new.

        Returns how many songs that covers. The bot always downloads the whole list, so a playlist
        that is mostly Archived is fetched song by song instead.
        """
        match = re.search(r"/playlist/([A-Za-z0-9]+)", result.url)
        if result.platform != "spotify" or match is None:
            return 0
        listed = outcomes[: self.SPOTIFY_BOT_LIMIT]
        new = [int(ref) for status, ref in listed if status == "queued" and ref]
        if len(new) < self.MIN_WHOLE_PLAYLIST or len(new) * 2 < len(listed):
            return 0
        await self.db.queue_playlist(
            f"https://open.spotify.com/playlist/{match.group(1)}", result.name, source, new
        )
        return len(new)

    async def import_playlist_url(
        self, url: str, source: str = "playlist_webui"
    ) -> dict[str, Any]:
        """Extract Song + Artist from a Spotify/Apple/YouTube Music playlist and queue missing tracks."""
        result = await self.playlist_importer.extract(url)
        if not result.tracks:
            raise ValueError("No songs found. The playlist may be private, empty or deleted.")
        queued = 0
        already_archived = 0
        already_queued = 0
        outcomes: list[tuple[str, int | None]] = []

        for tr in result.tracks:
            title = tr.title
            artists = tr.artists
            query = tr.query
            dedupe_key = make_dedupe_key(title, artists)
            status, ref_id = await self.db.enqueue_job(
                kind="song",
                query=query,
                title=title,
                artists=artists,
                album=tr.album,
                duration=tr.duration,
                dedupe_key=dedupe_key,
                source=source,
                norm_title=normalize_title(title),
                norm_artist=normalize_artist(artists),
                version_tag=extract_version_tag(title),
            )
            outcomes.append((status, ref_id))
            if status == "queued":
                queued += 1
            elif status == "already_archived":
                already_archived += 1
            elif status == "already_queued":
                already_queued += 1

        in_one_go = await self._queue_whole_playlist(result, outcomes, source)
        if queued > 0:
            self.wake_event.set()
        note = f"; {in_one_go} of them in one go" if in_one_go else ""
        note += f" ({result.cap_note})" if result.cap_note else ""
        self.logs.info(
            "playlist",
            f"Playlist '{result.name}' [{result.platform}] via {source}: "
            f"{queued} queued, {already_archived} already archived, "
            f"{already_queued} already queued (total {len(result.tracks)}){note}",
        )
        return {
            "platform": result.platform,
            "url": result.url,
            "name": result.name,
            "total_found": len(result.tracks),
            "total_reported": result.total_reported,
            "queued": queued,
            "in_one_go": in_one_go,
            "already_archived": already_archived,
            "already_queued": already_queued,
            "truncated": result.truncated,
            "cap_note": result.cap_note,
            "outcomes": outcomes,
        }

    @property
    def resolver(self) -> Any:
        if self._resolver is None:
            from url_resolver import TrackUrlResolver

            self._resolver = TrackUrlResolver(self.config_mgr, logs=self.logs)
        return self._resolver

    async def import_discography(
        self,
        artist_or_url: str,
        *,
        include_eps: bool = True,
        include_singles: bool = False,
        max_albums: int = 100,
        dry_run: bool = False,
        source: str = "discography_webui",
        use_qobuz: bool = False,
        use_apple: bool = True,
        only_urls: set[str] | None = None,
    ) -> dict[str, Any]:
        """List an artist's albums and queue the missing ones, or only those in ``only_urls``."""
        result = await self.resolver.resolve_tidal_discography(
            artist_or_url,
            include_eps=include_eps,
            include_singles=include_singles,
            max_albums=max_albums,
            merge_apple=use_apple,
            merge_qobuz=use_qobuz,
        )
        queued = 0
        already_downloaded = 0
        already_queued = 0
        missing = 0
        outcomes: list[tuple[str, int | None]] = []
        album_items: list[dict[str, Any]] = []

        for alb in result.albums:
            if only_urls is not None and alb.url not in only_urls:
                continue
            album_key = make_album_dedupe_key(alb.title, result.artist_name)
            query = f"{alb.title} {result.artist_name}".strip()
            alb_platform = str(getattr(alb, "platform", "tidal") or "tidal").lower()
            if dry_run:
                prev = await self.db.has_downloaded_album(album_key, alb.title, result.artist_name)
                if prev is not None and not int(prev.get("partial") or 0):
                    st = "already_downloaded"
                    already_downloaded += 1
                else:
                    st = "missing" if prev is None else "partial"
                    missing += 1
                album_items.append(
                    {
                        "title": alb.title,
                        "artist": result.artist_name,
                        "url": alb.url,
                        "platform": alb_platform,
                        "release_type": alb.release_type,
                        "track_count": alb.track_count,
                        "release_date": alb.release_date,
                        "is_hires": alb.is_hires,
                        "explicit": alb.explicit,
                        "status": st,
                    }
                )
                continue

            # The queue may take hours and outlive a restart, so the exact link is saved with the job.
            known = {
                "platform": alb_platform,
                "url": alb.url,
                "track_count": alb.track_count,
                "storefront": ("JP" if "/jp/" in alb.url.lower() else "US") if alb_platform == "apple" else "",
                "alt_urls": list(getattr(alb, "alt_urls", ()) or ()),
            }
            self.resolver.remember_release(alb.title, result.artist_name, known)
            status, ref_id = await self.db.enqueue_job(
                kind="album",
                query=query,
                title=alb.title,
                artists=result.artist_name,
                album=alb.title,
                dedupe_key=album_key,
                source=source,
                store="apple" if alb_platform == "apple" else "",
            )
            outcomes.append((status, ref_id))
            if status == "queued":
                await self.db.set_job_detail(int(ref_id), {"known": known})
                queued += 1
            elif status == "already_archived":
                already_downloaded += 1
            elif status == "already_queued":
                already_queued += 1
            album_items.append(
                {
                    "title": alb.title,
                    "artist": result.artist_name,
                    "url": alb.url,
                    "platform": alb_platform,
                    "release_type": alb.release_type,
                    "track_count": alb.track_count,
                    "release_date": alb.release_date,
                    "is_hires": alb.is_hires,
                    "explicit": alb.explicit,
                    "status": "already_downloaded" if status == "already_archived" else status,
                }
            )

        if not dry_run and queued > 0:
            self.wake_event.set()
        if not dry_run:
            self.logs.info(
                "discography",
                f"Smart Discography '{result.artist_name}' via {source}: "
                f"{queued} album(s) queued, {already_downloaded} already downloaded, "
                f"{already_queued} already queued ({result.filtered_out} bloat/duplicates filtered from {result.total_raw} raw).",
            )
        return {
            "artist_id": result.artist_id,
            "artist_name": result.artist_name,
            "artist_url": result.artist_url,
            "dry_run": dry_run,
            "total_raw": result.total_raw,
            "filtered_out": result.filtered_out,
            "clean_albums": len(result.albums),
            "missing": missing if dry_run else queued,
            "queued": queued,
            "already_downloaded": already_downloaded,
            "already_queued": already_queued,
            "albums": album_items,
            "outcomes": outcomes,
        }

    async def on_request_message(self, event: Any) -> None:
        raw_text = getattr(event, "raw_text", None) or getattr(event, "text", None) or ""
        await self.process_request_text(raw_text, source="telegram_channel")

    async def process_request_text(self, text: str, source: str = "telegram_channel") -> list[tuple[str, int | None]]:
        parsed = parse_request_text(text)
        outcomes: list[tuple[str, int | None]] = []
        woke = False
        for req in parsed:
            if req.kind == "unsupported":
                self.logs.warn("queue", f"This kind of link isn't supported: {req.query}")
                outcomes.append(("unsupported", None))
                continue
            media_id = ""
            if req.kind == "shared_link":
                try:
                    found = await self.playlist_importer.read_link(req.query)
                except Exception as exc:
                    self.logs.warn("queue", f"Couldn't read {req.query}: {exc}")
                    outcomes.append(("error", None))
                    continue
                title, artists, media_id = found["title"], found["artists"], found["media_id"]
                is_song = found["kind"] == "song"
                req = ParsedRequest(
                    kind=found["kind"],
                    query=f"{title} {artists}".strip(),
                    title=title,
                    artists=artists,
                    album="" if is_song else title,
                    duration=found["duration"] if is_song else 0,
                    dedupe_key=(make_dedupe_key if is_song else make_album_dedupe_key)(title, artists),
                )
            if req.kind == "playlist_url":
                try:
                    pl_source = "playlist_telegram" if source == "telegram_channel" else f"playlist_{source}"
                    summary = await self.import_playlist_url(req.query, source=pl_source)
                    outcomes.extend(summary["outcomes"])
                except Exception as exc:
                    self.logs.warn("playlist", f"Playlist import failed for {req.query}: {exc}")
                    outcomes.append(("error", None))
                continue
            if req.kind == "discography":
                try:
                    d_source = "discography_telegram" if source == "telegram_channel" else f"discography_{source}"
                    summary = await self.import_discography(req.query, source=d_source)
                    outcomes.extend(summary["outcomes"])
                except Exception as exc:
                    self.logs.warn("discography", f"Discography import failed for {req.query}: {exc}")
                    outcomes.append(("error", None))
                continue
            status, ref_id = await self.db.enqueue_job(
                kind=req.kind,
                query=req.query,
                title=req.title,
                artists=req.artists,
                album=req.album,
                duration=req.duration,
                dedupe_key=req.dedupe_key,
                source=source,
                norm_title=normalize_title(req.title) if req.kind == "song" else "",
                norm_artist=normalize_artist(req.artists) if req.kind == "song" else "",
                version_tag=extract_version_tag(req.title) if req.kind == "song" else "",
                media_id=media_id,
            )
            outcomes.append((status, ref_id))
            if status == "queued":
                woke = True
                self.logs.info("queue", f"Enqueued [{source}] ({req.kind}): {req.query}")
            else:
                self.logs.info("queue", f"Skipped ({status}): {req.query}")
        if woke:
            self.wake_event.set()
        return outcomes

    LEARNED = ("title", "artist", "norm_title", "norm_artist", "version_tag", "bit_depth", "sample_rate", "caption")

    async def name_links_for(self, device: str) -> list[dict[str, Any]]:
        """All links of link_unsearchable(), once a day for each device."""
        if not await self.db.get_meta("names_linked_at"):
            return []
        key, now = hashlib.sha1(device.encode()).hexdigest()[:12], int(time.time())
        sent = json.loads(await self.db.get_meta("name_links_sent") or "{}")
        if now - sent.get(key, 0) < self.SEND_LINKS_AGAIN_SECONDS:
            return []
        await self.db.set_meta("name_links_sent", json.dumps({**dict(list(sent.items())[-20:]), key: now}))
        return await self.db.name_links()

    async def link_unsearchable(self) -> None:
        """Make links for the songs whose names it searches for in another way than Telegram has them.

        It doesn't ask for such a song: its own list of the archive says that the song is there.
        """
        channel = self.config_mgr.config.archive_channel_id
        if channel is None or time.monotonic() < self._next_links:
            return
        self._next_links = time.monotonic() + 3600.0
        if time.time() - float(await self.db.get_meta("names_linked_at") or 0) < self.LINK_AGAIN_SECONDS:
            return
        rows = await self.db.conn.read_aside(
            "SELECT id, archive_msg_id, title, artist, duration FROM tracks ORDER BY id DESC", ()
        )

        def pick() -> list[tuple[Any, ...]]:
            odd = [tuple(r) for r in rows if searched_differently(r["title"], r["artist"])]
            odd.sort(key=lambda r: not searched_differently(r[2]))  # a song can still be found without its artist
            return odd[: self.MAX_NAME_LINKS]

        songs = await netutil.run_blocking(pick)
        for at in range(0, len(songs), self.LINKS_AT_ONCE):
            if at:
                await asyncio.sleep(1.0)  # BitChord reads them by the second they were written in, 2,000 at a time
            await self.db.link_songs(int(channel), songs[at : at + self.LINKS_AT_ONCE])
        await self.db.set_meta("names_linked_at", str(int(time.time())))
        if songs:
            self.logs.info("harvester", f"Linked {len(songs)} songs that BitChord can't find by their names.")

    async def _index(self, message: Any) -> bool:
        """Note a song that is in the archive already. False for anything else."""
        attrs = extract_message_audio_attrs(message)
        if not attrs:
            return False
        accepted, _, track = evaluate_bot_audio(bot_kind="archive_scan", **attrs)
        if not accepted or track is None:
            return False
        if names_a_store(track.artist, track.caption):
            known = await self.db.find_track_by_msg(int(message.id))
            if known is not None:  # it may have been corrected since
                track = replace(track, artist=known["artist"], norm_artist=known["norm_artist"], album=track.album or known["album"])
        if listed_qualities(track.caption) or has_foreign_script(track.title):
            known = await self.db.find_track_by_msg(int(message.id))
            if known is not None:  # what was found out about the song since is worth more than its caption
                track = replace(track, **{k: known[k] for k in self.LEARNED})
        await self.db.upsert_track(int(message.id), track, commit=False)
        return True

    async def index_new(self) -> int:
        """Index what reached the archive after the newest song in the database, as after a restored backup."""
        channel = self.config_mgr.config.archive_channel_id
        newest = max(await self.db.archive_message_ids(), default=0)
        if self.client is None or channel is None or not newest:
            return 0
        added = 0
        async for message in self.client.iter_messages(channel, min_id=newest, reverse=True):
            added += await self._index(message)
            if added % 100 == 0:
                await self.db.commit()
        await self.db.commit()
        return added

    async def scan_archive(self, force: bool = False) -> dict[str, Any]:
        """Index existing Archive Channel history into SQLite (once on startup, or manual rescan)."""
        cfg = self.config_mgr.config
        if self.client is None or cfg.archive_channel_id is None:
            return {"skipped": True, "reason": "Archive channel or Telegram client not ready"}

        if self._scan_lock.locked():
            return {"skipped": True, "reason": "Scan already in progress"}

        async with self._scan_lock:
            target_id = str(cfg.archive_channel_id)
            if not force and await self.db.get_meta("archive_scanned_chat_id") == target_id:
                last_scan = await self.db.get_meta("archive_last_scanned_at")
                self.scan_state["last_scan"] = last_scan
                return {"skipped": True, "reason": "Already scanned on initial startup"}

            self.scan_state.update(
                {"running": True, "scanned": 0, "indexed": 0, "error": ""}
            )
            self.logs.info("scanner", f"Starting archive history scan for {cfg.archive_channel_id}...")
            scanned = 0
            indexed = 0
            known_before = await self.db.archive_message_ids()
            present: set[int] = set()
            try:
                async for message in self.client.iter_messages(cfg.archive_channel_id):
                    scanned += 1
                    present.add(int(message.id))
                    indexed += await self._index(message)
                    if scanned % 100 == 0:
                        await self.db.commit()
                        self.scan_state["scanned"] = scanned
                        self.scan_state["indexed"] = indexed
                        await asyncio.sleep(0)
                        while self.is_busy():
                            await asyncio.sleep(1.0)

                await self.db.commit()
                gone = sorted(known_before - present)
                if gone and len(gone) <= max(20, len(known_before) // 10):
                    await self.db.forget_tracks(gone)
                    self.logs.info("scanner", f"Forgot {len(gone)} track(s) that are no longer in the archive.")
                elif gone:
                    # That many at once looks like a wrong channel or a cut-off scan, not tidying up.
                    self.logs.warn("scanner", f"{len(gone)} indexed tracks weren't found; keeping them.")
                now = _utc_now()
                await self.db.set_meta("archive_scanned_chat_id", target_id)
                await self.db.set_meta("archive_last_scanned_at", now)
                self.scan_state.update(
                    {
                        "running": False,
                        "scanned": scanned,
                        "indexed": indexed,
                        "last_scan": now,
                        "error": "",
                    }
                )
                self.logs.info(
                    "scanner",
                    f"Archive scan complete: scanned {scanned} messages, indexed {indexed} audio tracks.",
                )
                return {"scanned": scanned, "indexed": indexed, "last_scan": now}
            except FloodWaitError as exc:
                await self.db.commit()
                wait_s = min(int(exc.seconds) + 1, cfg.max_flood_wait)
                self.scan_state.update({"running": False, "error": f"FloodWait {wait_s}s"})
                self.logs.warn("scanner", f"Archive scan hit FloodWaitError ({exc.seconds}s)")
                return {"error": f"FloodWait {exc.seconds}s", "scanned": scanned, "indexed": indexed}
            except Exception as exc:
                await self.db.commit()
                self.scan_state.update({"running": False, "error": str(exc)})
                self.logs.error("scanner", f"Archive scan failed: {exc}")
                return {"error": str(exc), "scanned": scanned, "indexed": indexed}
