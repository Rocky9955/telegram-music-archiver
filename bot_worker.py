from __future__ import annotations

import asyncio
import json
import re
import time
from collections import deque
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, AsyncIterator, Awaitable, Callable

from telethon import events
from telethon.errors import BotResponseTimeoutError, FloodWaitError, MessageNotModifiedError, ServerError

from config import ConfigManager
from db import PRIORITY_BULK, PRIORITY_DISCOVERY, PRIORITY_LIVE, Database
from harvester import Harvester, LogBuffer, call_with_flood_wait, extract_message_audio_attrs
from parser import (
    clean_artist_credit,
    extract_button_matrix,
    extract_message_text,
    extract_message_urls,
    extract_url_item_id,
    extract_version_tag,
    find_albums_tab_button,
    find_apple_button,
    find_cancel_button,
    find_close_button,
    find_tg_unzip_button,
    find_tracks_tab_button,
    get_button_callback_data,
    has_foreign_script,
    is_audio_file,
    is_bot_error_text,
    is_concurrency_limit_text,
    is_backup_platform_picker,
    cancelled_task_id,
    is_link_lookup_text,
    is_status_board,
    is_transient_bot_error,
    limit_artists_for_query,
    make_dedupe_key,
    normalize_artist,
    names_another_song,
    normalize_title,
    parse_link_lookup,
    parse_status_board,
    parse_rate_limit_seconds,
    pick_best_alac_album_result,
    pick_best_alac_result,
    pick_best_backup_result,
    pick_best_lossless_button,
    same_length,
    split_bilingual_title_variants,
    split_uploader_title,
    strip_title_clutter,
    without_guest,
)
from url_resolver import (
    ResolvedAlbum,
    ResolvedTrack,
    TrackUrlResolver,
    clean_apple_album_url,
    clean_apple_track_url,
    current_job,
    is_cjk_query,
)

_YOUTUBE_ID_RE = re.compile(r"[A-Za-z0-9_-]{11}")

# How many lossless songs the running command delivered, for the job that sent it.
_delivered: ContextVar[list[int] | None] = ContextVar("delivered", default=None)
# The request behind the running command, attached to every file it delivers.
_request_context: ContextVar[dict[str, Any] | None] = ContextVar("request_context", default=None)


class BotSlots:
    """A bot's concurrent download slots, handed to the most urgent waiting job first.

    When the bot says it is full, something else is using its slots. Sending the command again and
    again only gets us rate limited by Telegram, so fewer slots are handed out until it has room.
    """

    REGAIN_SECONDS: float = 45.0

    def __init__(self, capacity: int, reserved_for_live: int = 0) -> None:
        self.capacity = capacity
        self.usable = capacity
        self.reserved = reserved_for_live
        self.in_use = 0
        self._seq = 0
        self._waiters: list[tuple[dict[str, Any], int, asyncio.Future[None]]] = []

    def _grant(self) -> None:
        for job, seq, fut in sorted(self._waiters, key=lambda w: (_priority(w[0]), w[1])):
            limit = self.usable
            if _priority(job) != PRIORITY_LIVE:
                limit = max(1, min(limit, self.capacity - self.reserved))
            if self.in_use >= limit:
                return
            self._waiters.remove((job, seq, fut))
            if not fut.done():
                self.in_use += 1
                fut.set_result(None)

    def refresh(self) -> None:
        """Look again after a waiting job became more urgent."""
        self._grant()

    def refused(self) -> None:
        """The bot refused a command because it is full. Call it while still holding the slot."""
        self.usable = max(1, min(self.usable, self.in_use - 1))
        asyncio.get_running_loop().call_later(self.REGAIN_SECONDS, self.regain)

    def regain(self) -> None:
        """One more slot may be free again."""
        if self.usable < self.capacity:
            self.usable += 1
            self._grant()

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        job = current_job.get() or {}
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._seq += 1
        entry = (job, self._seq, fut)
        self._waiters.append(entry)
        self._grant()
        try:
            await fut
        except asyncio.CancelledError:
            if entry in self._waiters:
                self._waiters.remove(entry)
            elif fut.done() and not fut.cancelled():
                self._release()
            raise
        try:
            yield
        finally:
            self._release()

    def _release(self) -> None:
        self.in_use -= 1
        self._grant()


def song_name_forms(title: str) -> list[str]:
    """A catalog title with and without its '(From "Film")' style addition."""
    plain = re.sub(r"\s*[\(\[（【]\s*from\b[^)\]）】]*[\)\]）】]", " ", title, flags=re.IGNORECASE).strip()
    return list(dict.fromkeys([plain or title, title]))


def _priority(job: dict[str, Any]) -> int:
    return int(job.get("priority", PRIORITY_BULK))


def _clock(seconds: int) -> str:
    return f"{int(seconds) // 60}:{int(seconds) % 60:02d}"


def _in_japan(url: str) -> bool:
    """The backup bot has only the US store, so links to the Japanese one are for the Apple Music bot alone."""
    return "music.apple.com/jp/" in url


def _unrequested(job: dict[str, Any]) -> bool:
    """A song picked from the listening history that nobody has asked for so far."""
    return _priority(job) >= PRIORITY_DISCOVERY


INDIA = 19800  # seconds ahead of UTC
_DAILY_LIMIT_RE = re.compile(
    r"\b(?:daily|per day|a day|today|tomorrow|24 ?h(?:ours?|rs?)?)\b.*\b(?:limit|quota)\b"
    r"|\b(?:limit|quota)\b.*\b(?:daily|per day|a day|today|tomorrow|24 ?h(?:ours?|rs?)?)\b",
    re.IGNORECASE | re.DOTALL,
)


@dataclass
class SongRequest:
    """One song being looked for, with everything learned about it so far."""

    job: dict[str, Any]
    title: str
    artists: str
    duration: int
    media_id: str
    identities: list[tuple[str, str]]  # (title, artist) readings, most likely first
    context: dict[str, Any]
    errors: list[str] = field(default_factory=list)
    best_hit: ResolvedTrack | None = None
    apple_url: str = ""
    video_id: str = ""
    asked_platforms: set[str] = field(default_factory=set)
    failed_platforms: set[str] = field(default_factory=set)  # had the song, but couldn't deliver it
    backup_failed: bool = False  # it couldn't deliver the Apple link either
    backup_first: bool = False  # its Apple link goes there before anywhere else
    other_length: list[tuple[str, ResolvedTrack]] = field(default_factory=list)  # stores with another version only
    retry_after: float = 0.0

    @property
    def id(self) -> int:
        return int(self.job["id"])

    def learn(self, hit: ResolvedTrack) -> None:
        self.best_hit = self.best_hit or hit
        for name in ((hit.title, hit.artist), *hit.names):
            if name[0] and name not in self.context["names"]:
                self.context["names"].append(name)


class PendingInteraction:
    """Listens strictly for replies/edits from one target bot linked to one command message ID.

    Start it before sending the command (``root_msg_id=0``) and call ``bind`` with the sent message's
    ID: anything the bot says in between is kept and looked at again, so fast replies aren't missed.
    """

    _open: dict[int, list[PendingInteraction]] = {}

    def __init__(
        self,
        client: Any,
        group_id: int,
        bot_id: int,
        root_msg_id: int,
        on_track_msg: Any = None,
        expected_title: str = "",
        expected_item_id: str = "",
        is_link_lookup: bool = False,
    ) -> None:
        self.client = client
        self.group_id = int(group_id)
        self.bot_id = int(bot_id)
        self.is_dm = self.group_id == self.bot_id
        self.root_msg_id = int(root_msg_id)
        self.expected_norm_title = normalize_title(expected_title) if expected_title else ""
        self.expected_item_id = str(expected_item_id or "").strip()
        self.is_link_lookup = is_link_lookup
        self.tracked_ids: set[int] = set()
        self._on_track_msg = on_track_msg
        self._early: list[tuple[Any, bool]] = []
        self.acknowledged = False
        self.audio_msgs: list[Any] = []
        if self.root_msg_id:
            self._track(self.root_msg_id)
        self.events_q: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        self.audio_q: asyncio.Queue[Any] = asyncio.Queue()
        self.latest_msg: Any = None
        self._installed = False

    def _track(self, msg_id: int) -> None:
        self.tracked_ids.add(msg_id)
        if callable(self._on_track_msg):
            self._on_track_msg(msg_id)

    async def bind(self, root_msg_id: int) -> None:
        """Set the command message, then look again at whatever arrived before it was known."""
        self.root_msg_id = int(root_msg_id)
        self._track(self.root_msg_id)
        early, self._early = self._early, []
        for msg, is_edit in early:
            await self._handle(msg, is_edit)

    def __enter__(self) -> PendingInteraction:
        self._open.setdefault(self.bot_id, []).append(self)
        self.client.add_event_handler(
            self._on_new, events.NewMessage(chats=[self.group_id])
        )
        self.client.add_event_handler(
            self._on_edit, events.MessageEdited(chats=[self.group_id])
        )
        self._installed = True
        return self

    def __exit__(self, *_: Any) -> None:
        if self._installed:
            peers = self._open.get(self.bot_id, [])
            if self in peers:
                peers.remove(self)
            if not peers:
                self._open.pop(self.bot_id, None)
            for h in (self._on_new, self._on_edit):
                try:
                    self.client.remove_event_handler(h)
                except Exception:
                    pass
            self._installed = False

    def _matches(self, message: Any, is_edit: bool) -> bool:
        msg_chat_id = getattr(message, "chat_id", None)
        if msg_chat_id is not None and int(msg_chat_id) != self.group_id:
            return False
        sender_id = getattr(message, "sender_id", None)
        if sender_id is None or int(sender_id) != self.bot_id:
            return False
        msg_id = int(getattr(message, "id", 0) or 0)
        if is_edit and msg_id in self.tracked_ids:
            return True
        reply_to = getattr(message, "reply_to_msg_id", None)
        if reply_to is None:
            reply_header = getattr(message, "reply_to", None)
            reply_to = getattr(reply_header, "reply_to_msg_id", None)
        if reply_to is not None:
            return int(reply_to) in self.tracked_ids
        # Private DM fallback when a bot uploads or posts status without reply_to_msg_id.
        if self.is_dm and msg_id > self.root_msg_id:
            raw_text = extract_message_text(message)
            if is_link_lookup_text(raw_text) != self.is_link_lookup:
                return False
            peers = [p for p in self._open.get(self.bot_id, []) if p.is_link_lookup == self.is_link_lookup]
            if len(peers) <= 1:
                return True
            if is_bot_error_text(raw_text):
                # The bot answers a refused command straight away and without a reply link, so it
                # belongs to the latest command that hasn't had any answer yet.
                unanswered = [p for p in peers if not p.acknowledged and 0 < p.root_msg_id < msg_id]
                return bool(unanswered) and max(unanswered, key=lambda p: p.root_msg_id) is self
            if self.expected_item_id and self.expected_item_id in raw_text:
                return True
            attrs = extract_message_audio_attrs(message)
            if attrs and is_audio_file(attrs.get("file_name", ""), attrs.get("mime_type", "")):
                cap = str(attrs.get("caption") or "")
                if self.expected_item_id and self.expected_item_id in cap:
                    return True
                if self.expected_norm_title:
                    hay = normalize_title(
                        " ".join(
                            str(attrs.get(k) or "")
                            for k in ("audio_title", "file_name", "caption")
                        )
                    )
                    if self.expected_norm_title in hay or (hay and hay in self.expected_norm_title):
                        return True
                    exp_words = {w for w in self.expected_norm_title.split() if len(w) >= 2}
                    hay_words = {w for w in hay.split() if len(w) >= 2}
                    if exp_words and len(exp_words & hay_words) / len(exp_words) >= 0.75:
                        return True
        return False

    async def _on_new(self, event: Any) -> None:
        await self._handle(getattr(event, "message", event), is_edit=False)

    async def _on_edit(self, event: Any) -> None:
        await self._handle(getattr(event, "message", event), is_edit=True)

    async def _handle(self, msg: Any, is_edit: bool) -> None:
        if not self.root_msg_id:
            self._early.append((msg, is_edit))
            return
        if not self._matches(msg, is_edit=is_edit):
            return
        self.acknowledged = True
        msg_id = int(getattr(msg, "id", 0) or 0)
        if msg_id and not is_edit:
            self._track(msg_id)
        attrs = extract_message_audio_attrs(msg)
        if attrs:
            if is_audio_file(attrs.get("file_name", ""), attrs.get("mime_type", "")):
                if all(int(m.id) != msg_id for m in self.audio_msgs):
                    self.audio_msgs.append(msg)
                    await self.audio_q.put(msg)
            return
        self.latest_msg = msg
        await self.events_q.put(("edit" if is_edit else "new", msg))

    def give_up(self, reason: str) -> None:
        """End the wait as if the bot had answered with this error."""
        note = SimpleNamespace(raw_text=reason, message=reason, buttons=None, entities=None)
        self.events_q.put_nowait(("note", note))

    async def wait_for_text_or_buttons(
        self,
        timeout: float,
        predicate: Any,
        allow_audio_early: bool = False,
    ) -> tuple[str, Any]:
        """Wait until a bot message matches predicate, errors, or (optionally) uploads audio."""
        deadline = time.monotonic() + max(0.5, timeout)
        while True:
            if allow_audio_early and not self.audio_q.empty():
                return "audio", self.audio_q.get_nowait()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return "timeout", None
            try:
                _, msg = await asyncio.wait_for(self.events_q.get(), timeout=remaining)
            except asyncio.TimeoutError:
                if allow_audio_early and not self.audio_q.empty():
                    return "audio", self.audio_q.get_nowait()
                return "timeout", None
            text = extract_message_text(msg)
            if predicate(msg):
                return "match", msg
            if is_bot_error_text(text) and not extract_button_matrix(msg):
                return "error", msg

    async def wait_for_audio(
        self,
        timeout: float,
        is_album: bool = False,
        album_idle_timeout: float = 18.0,
        initial_count: int = 0,
        expected_count: int = 0,
    ) -> tuple[bool, int, str]:
        """Wait for uploaded audio message(s); bail early on explicit bot error or rate-limit text.

        With ``expected_count`` an album ends as soon as its last song arrives, and a pause between
        large files isn't mistaken for the end while songs are still missing.
        """
        deadline = time.monotonic() + max(1.0, timeout)
        hard_album_cap = time.monotonic() + max(timeout * 6.0, 1200.0, timeout + album_idle_timeout)
        count = max(0, int(initial_count))

        while True:
            current_deadline = hard_album_cap if (is_album and count > 0) else deadline
            wait_s = current_deadline - time.monotonic()
            if is_album and count > 0:
                if expected_count and count >= expected_count:
                    return True, count, ""
                patience = 3.0 if expected_count and count < expected_count else 1.0
                wait_s = min(wait_s, album_idle_timeout * patience)
            if wait_s <= 0:
                return count > 0, count, "" if count > 0 else "timeout waiting for bot audio"

            audio_task = asyncio.create_task(self.audio_q.get())
            text_task = asyncio.create_task(self.events_q.get())
            done, pending = await asyncio.wait(
                {audio_task, text_task},
                timeout=wait_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

            if not done:
                return count > 0, count, "" if count > 0 else "timeout waiting for bot audio"

            if audio_task in done:
                count += 1
                if not is_album:
                    return True, count, ""
                if text_task in done:
                    self.events_q.put_nowait(text_task.result())  # looked at once the songs are counted
                continue

            if text_task in done:
                _, msg = text_task.result()
                text = extract_message_text(msg)
                btns = extract_button_matrix(msg)
                unzip_btn = find_tg_unzip_button(btns)
                if unzip_btn:
                    try:
                        cb_data = get_button_callback_data(msg, unzip_btn[0], unzip_btn[1])
                        if cb_data is not None:
                            await msg.click(data=cb_data)
                        else:
                            await msg.click(unzip_btn[0], unzip_btn[1])
                    except Exception:
                        pass
                elif count == 0 and parse_rate_limit_seconds(text) is not None:
                    return False, 0, f"rate_limit:{parse_rate_limit_seconds(text)}"
                elif is_album and count > 0 and "finished" in text.lower() and not btns:
                    return True, count, ""
                elif is_bot_error_text(text):
                    return count > 0, count, text[:180]


class BotWorker:
    """Runs the queue on 10 download lanes, with a third bot as the backup.

    5 lanes use the lossless bot (one is kept free for live songs) and 5 use the Apple Music bot. A lane is
    released as soon as the bot has delivered; copying into the Archive continues on its own and
    decides whether the job is done.
    """

    BACKUP_POST_SEND_DELAY_SECONDS: float = 2.0
    # The backup bot runs one download per person. Asked too early, it refuses and forgets the song.
    BACKUP_TRIES: int = 4
    BACKUP_REFUSED_SECONDS: float = 3.0
    # The Apple Music bot normally delivers a song in 10 to 30 seconds. When it restarts it forgets what it had accepted.
    ALAC_SONG_TIMEOUT: float = 45.0
    BACKUP_LINK_TIMEOUT: float = 90.0  # one song normally takes 8 to 16 seconds
    COOLDOWN_BUFFER_SECONDS: float = 8.0
    CONCURRENCY_RETRY_SECONDS: float = 10.0
    UPLOAD_RETRY_SECONDS: float = 3.0
    LINK_LOOKUP_TIMEOUT: float = 45.0
    LINK_LOOKUP_RECHECK: float = 6.0
    MAX_POSTPONES: int = 4
    # The lossless bot can hang while uploading a song, and then other tasks wait behind it forever.
    # Each of them keeps one of our 5 slots there.
    QUEUE_CHECK_INTERVAL: float = 10.0
    QUEUE_CHECK_AFTER: float = 15.0  # look at the bot's queue once a command is unanswered this long
    STUCK_OVERTAKEN_SECONDS: float = 20.0  # still queued although later tasks have started
    STUCK_SECONDS: float = 120.0  # still queued although nothing else is running
    HUNG_UPLOAD_SECONDS: int = 100  # one song normally uploads in a few seconds
    OVERTAKEN_SONG_SECONDS: float = 60.0  # unanswered, although a later song has arrived
    SILENT_BOT_SECONDS: float = 90.0  # unanswered, and the bot shows no status board either
    # Telegram blocks an account for minutes after roughly 100 messages in a short time, live songs included.
    BULK_SEND_GAP: float = 4.0
    CANCEL_REPLY_SECONDS: float = 5.0
    MAX_STUCK_RETRIES: int = 2
    GAVE_UP: str = "timeout: the bot left this song unanswered"
    ALBUM_LIMIT: str = "the bot's limit for albums is reached for today"
    # Both bots confirm a command within a second or two. One that says nothing at all is offline.
    REACTION_SECONDS: float = 45.0
    NO_REACTION: str = "timeout: the bot isn't answering"
    # A bot that keeps failing goes to the back of the line for a while.
    TROUBLE_WINDOW: int = 6
    TROUBLE_LIMIT: int = 3
    REST_SECONDS: float = 600.0
    TROUBLE_RETRY_SECONDS: float = 300.0
    MAX_PLAYLISTS: int = 2  # whole playlists at a time; each keeps a lane busy for minutes
    PLAYLIST_SECONDS_PER_SONG: float = 10.0  # the bot uploads nothing until it has every song
    PLAYLIST_IDLE_TIMEOUT: float = 120.0
    LARGE_ALBUM: int = 25
    ALBUM_SECONDS_PER_SONG: float = 5.0
    LONG_WAIT_SECONDS: int = 900  # a bot that names a longer wait has reached a limit for the day
    MIN_TRUST_SCORE: float = 83.0
    MIN_ALBUM_SEARCH_SCORE: float = 80.0

    LOSSLESS_BG_LANES: tuple[str, ...] = ("lossless_1", "lossless_2", "lossless_3", "lossless_4")
    LOSSLESS_EXPRESS_LANE: str = "lossless_5"
    ALAC_LANES: tuple[str, ...] = ("apple_1", "apple_2", "apple_3", "apple_4", "apple_5")
    ALAC_ALBUM_LANES: tuple[str, ...] = ALAC_LANES[:3]  # an album takes minutes, so two stay free for songs
    BACKUP_LANE: str = "backup"
    # Songs nobody asked for are spread over all bots, so that none of them gets too many.
    PICK_LANES: dict[str, tuple[str, ...]] = {
        "lossless": LOSSLESS_BG_LANES, "alac": ALAC_LANES, "backup": (BACKUP_LANE,),
    }
    # Searches that take long and find little. Songs nobody asked for go without them.
    SLOW_STEPS: tuple[str, ...] = ("names", "search", "backup", "video")
    # Songs alternate between the two bots in this order.
    SONG_LANE_ORDER: tuple[str, ...] = (
        "lossless_1", "apple_1", "lossless_2", "apple_2", "lossless_3",
        "apple_3", "lossless_4", "apple_4", "apple_5",
    )

    def __init__(
        self,
        config_mgr: ConfigManager,
        db: Database,
        harvester: Harvester,
        logs: LogBuffer,
        wake_event: asyncio.Event,
        resolver: TrackUrlResolver | None = None,
    ) -> None:
        self.config_mgr = config_mgr
        self.db = db
        self.harvester = harvester
        self.logs = logs
        self.wake_event = wake_event
        self.resolver = resolver if resolver is not None else TrackUrlResolver(config_mgr, logs)
        harvester.on_job_copied = self._on_job_copied

        self._task: asyncio.Task[None] | None = None
        self._queue_watch: asyncio.Task[None] | None = None
        self._expected: dict[str, list[dict[str, Any]]] = {}  # link of an album being fetched -> its songs
        self._album_limit_until: dict[str, float] = {}  # bot -> when it downloads albums again
        self._waiting_rips: dict[PendingInteraction, tuple[float, bool]] = {}  # command -> when sent, for one song
        self._bot_full_until: float = 0.0
        self._queued_tasks: dict[str, tuple[float, bool]] = {}  # task -> first seen queued, overtaken
        self._cancelled_tasks: dict[str, float] = {}  # task -> when we cancelled it
        self._confirmed_cancels: set[str] = set()
        self._last_answered: float = 0.0  # when the latest answered command was sent
        self._abandoned: int = 0  # songs we gave up on whose tasks may still be on the board
        self._send_lock = asyncio.Lock()
        self._next_bulk_send: float = 0.0
        self._send_blocked_until: float = 0.0
        self._stop = asyncio.Event()
        self._lane_done = asyncio.Event()
        self._active_tasks: dict[int, asyncio.Task[None]] = {}
        self.active_jobs: dict[int, dict[str, Any]] = {}
        self._active_lane_jobs: dict[str, dict[str, Any]] = {}
        self._lane_tasks: dict[str, asyncio.Task[None]] = {}
        self._finish_tasks: set[asyncio.Task[None]] = set()
        self._finishing: set[int] = set()
        self._url_owner: dict[str, int] = {}  # link being downloaded -> job that asked first
        self._rr_cursor: int = 0
        # Says whether the server should pause before taking on more background work.
        self.is_busy: Callable[[], bool] = lambda: False
        self.running = False
        self.paused = False

        self._lossless_slots = BotSlots(5, reserved_for_live=1)
        self._alac_slots = BotSlots(5)
        self._alac_search_slot = BotSlots(1)
        self._backup_slot = BotSlots(1)
        self._link_lookup_slot = BotSlots(1)
        self._cooldown_until: dict[str, float] = {}
        self._recent_results: dict[str, deque[str]] = {}  # bot -> why its last downloads failed, "" if they worked
        self._resting_until: dict[str, float] = {}
        self._hanging: dict[str, bool] = {}  # resting bot -> left songs unanswered, rather than refusing them quickly
        self._backup_last_sent_at: float = 0.0
        self._backup_links: int = 0  # songs that are with it now, or in line for it

    # ── Control and status ────────────────────────────────────────────────────

    def pause(self) -> None:
        self.paused = True
        self.logs.info("worker", "Queue paused by user; in-flight jobs will finish cleanly.")

    def resume(self) -> None:
        self.paused = False
        self.wake_event.set()
        self.logs.info("worker", "Queue resumed.")

    @property
    def current_job(self) -> dict[str, Any] | None:
        """The oldest job currently running."""
        return self.active_jobs[min(self.active_jobs)] if self.active_jobs else None

    def active_lanes_summary(self) -> dict[str, dict[str, Any]]:
        """Return currently running lanes and their jobs for dashboard status."""
        return {
            lane: {
                "id": int(job.get("id") or 0),
                "kind": str(job.get("kind") or ""),
                "query": str(job.get("query") or ""),
                "source": str(job.get("source") or ""),
                "stage": str(job.get("stage") or ""),
            }
            for lane, job in self._active_lane_jobs.items()
        }

    @staticmethod
    def _set_stage(stage: str) -> None:
        """Note for the dashboard where the running job is being downloaded from. '' means searching."""
        job = current_job.get()
        if job is not None:
            job["stage"] = stage

    def promote(self, job_id: int, priority: int) -> None:
        """Move a job that is already running ahead of others waiting for the same bot."""
        job = self.active_jobs.get(int(job_id))
        if job is not None and _priority(job) > priority:
            job["priority"] = int(priority)
            for slots in (self._lossless_slots, self._alac_slots, self._alac_search_slot, self._backup_slot):
                slots.refresh()

    # ── Bot availability ──────────────────────────────────────────────────────

    def _bot_id(self, kind: str) -> int | None:
        return self.harvester.bot_id_by_kind.get(kind)

    def _trip_cooldown(self, kind: str, seconds: float) -> float:
        wait = max(1.0, float(seconds)) + self.COOLDOWN_BUFFER_SECONDS
        self._cooldown_until[kind] = max(self._cooldown_until.get(kind, 0.0), time.monotonic() + wait)
        return wait

    def cooldown_remaining(self, kind: str) -> float:
        return max(0.0, self._cooldown_until.get(kind, 0.0) - time.monotonic())

    def _note_result(self, kind: str, reason: str = "") -> None:
        """Remember how a download went. A song the bot simply doesn't have says nothing about the bot."""
        if reason and not self._is_bot_trouble(reason):
            return
        recent = self._recent_results.setdefault(kind, deque(maxlen=self.TROUBLE_WINDOW))
        recent.append(reason)
        if len(recent) - recent.count("") >= self.TROUBLE_LIMIT:
            self._hanging[kind] = any("time" in r.lower() for r in recent)
            recent.clear()
            self._resting_until[kind] = time.monotonic() + self.REST_SECONDS
            self.logs.warn(
                "worker", f"{kind} bot keeps failing; other sources go first for {self.REST_SECONDS / 60:.0f} minutes."
            )

    def _resting(self, kind: str) -> bool:
        return time.monotonic() < self._resting_until.get(kind, 0.0)

    def _worth_a_try(self, kind: str) -> bool:
        """A resting bot that fails within seconds still beats waiting for a lane of the other bot."""
        return not (self._resting(kind) and self._hanging.get(kind))

    @staticmethod
    def _is_bot_trouble(reason: str) -> bool:
        low = reason.lower()
        return low.startswith("timeout") or any(
            sign in low for sign in ("timed out", "error detected, exiting", "during file upload")
        )

    def _telegram_ready(self) -> bool:
        client = self.harvester.client
        connected = getattr(client, "is_connected", lambda: True)
        return client is not None and bool(connected()) and self._send_blocked_until - time.monotonic() < 60.0

    def backup_cooldown_remaining(self) -> float:
        return self.cooldown_remaining("backup")

    def _backup_set_up(self) -> bool:
        return self.config_mgr.config.download_group_2_id is not None and self._bot_id("backup") is not None

    def _backup_available(self) -> bool:
        return self.config_mgr.config.use_backup and self._backup_set_up()

    def use_backup(self, on: bool) -> None:
        """The switch on the dashboard. Off, no song goes there, whoever asks for it; the other bots go on."""
        self.config_mgr.update(use_backup=on)
        if on:  # it gets a new chance at once
            self._resting_until.pop("backup", None)
            self._recent_results.pop("backup", None)
        self.logs.info("worker", f"{self.config_mgr.config.bot_backup} is {'used again' if on else 'left out from now on'}.")
        self.wake_event.set()

    def backup_status(self) -> dict[str, Any]:
        return {
            "name": self.config_mgr.config.bot_backup,
            "set_up": self._backup_set_up(),
            "on": self.config_mgr.config.use_backup,
            "resting": round(max(0.0, self._resting_until.get("backup", 0.0) - time.monotonic())),
        }

    def _alac_available(self) -> bool:
        return self._bot_id("alac") is not None

    def _lossless_available(self) -> bool:
        return self._bot_id("lossless") is not None

    def _lossless_song_capable(self) -> bool:
        return self._lossless_available() and (
            self.resolver.tidal_configured() or self.resolver.qobuz_configured()
        )

    def pick_bots(self) -> list[str]:
        """The bots that are set up to download songs nobody asked for."""
        ready = {
            "lossless": self._lossless_song_capable(), "alac": self._alac_available(), "backup": self._backup_available(),
        }
        return [bot for bot in self.PICK_LANES if ready[bot]]

    def spare_bots(self) -> list[str]:
        """Those of them that could take one more without getting in anyone's way."""
        now = time.monotonic()
        if not self.running or self.paused or not self._telegram_ready() or self._send_blocked_until > now or self.is_busy():
            return []
        spare = []
        for bot in self.pick_bots():
            lanes = self.PICK_LANES[bot]
            if self._resting(bot) or self.cooldown_remaining(bot) > 0.0 or bot == "lossless" and self._bot_full_until > now:
                continue
            if sum(map(self._lane_free, lanes)) >= min(2, len(lanes)):
                spare.append(bot)
        return spare

    # ── Lanes ─────────────────────────────────────────────────────────────────

    def _lane_free(self, lane: str) -> bool:
        task = self._lane_tasks.get(lane)
        return task is None or task.done()

    def _first_free(self, lanes: tuple[str, ...]) -> str | None:
        return next((lane for lane in lanes if self._lane_free(lane)), None)

    def _pick_song_lane(self) -> str | None:
        """Next free lane for a song, alternating between the two bots."""
        lossless_ok = self._lossless_song_capable() and self.cooldown_remaining("lossless") <= 0.0
        alac_ok = self._alac_available() and self.cooldown_remaining("alac") <= 0.0
        spare_alac = alac_ok and self._worth_a_try("alac")
        if self._resting("alac") and lossless_ok and not self._resting("lossless"):
            alac_ok = False
        order = self.SONG_LANE_ORDER
        for offset in range(len(order)):
            idx = (self._rr_cursor + offset) % len(order)
            lane = order[idx]
            if (lossless_ok if lane.startswith("lossless") else alac_ok) and self._lane_free(lane):
                self._rr_cursor = (idx + 1) % len(order)
                return lane
        if spare_alac and (lane := self._first_free(self.ALAC_LANES)) is not None:
            return lane
        if (
            not self._lossless_song_capable()
            and not self._alac_available()
            and self._backup_available()
            and self.cooldown_remaining("backup") <= 0.0
            and self._lane_free(self.BACKUP_LANE)
        ):
            return self.BACKUP_LANE
        return None

    def _lane_for_pick(self, job: dict[str, Any]) -> str | None:
        """The lane of the bot that a song nobody asked for was meant for."""
        bot = str(job.get("store") or "")
        if not _unrequested(job) or bot not in self.pick_bots() or self.cooldown_remaining(bot) > 0.0:
            return None
        return self._first_free(self.PICK_LANES[bot])

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._loop(), name="bot-worker")
        self._queue_watch = asyncio.create_task(self._watch_bot_queue(), name="bot-queue-watch")

    async def stop(self) -> None:
        self._stop.set()
        tasks = [t for t in (self._task, self._queue_watch, *self._active_tasks.values(), *self._finish_tasks) if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._task = self._queue_watch = None
        self._active_tasks.clear()
        self._active_lane_jobs.clear()
        self._lane_tasks.clear()
        self._finish_tasks.clear()
        self.active_jobs.clear()
        self._url_owner.clear()
        self.running = False

    async def _safe_click(self, message: Any, row: int, col: int) -> bool:
        return await self._press(message, row, col) is not None

    async def _press(self, message: Any, row: int, col: int) -> str | None:
        """Press a button. Returns the bot's answer to it, or None when that failed."""
        cfg = self.config_mgr.config
        cb_data = get_button_callback_data(message, row, col)
        try:
            if cb_data is not None:
                answer = await call_with_flood_wait(
                    message.click,
                    data=cb_data,
                    max_wait=cfg.max_flood_wait,
                    logs=self.logs,
                )
            else:
                answer = await call_with_flood_wait(
                    message.click,
                    row,
                    col,
                    max_wait=cfg.max_flood_wait,
                    logs=self.logs,
                )
            return str(getattr(answer, "message", None) or "")
        except (MessageNotModifiedError, BotResponseTimeoutError):
            return ""
        except Exception as exc:
            self.logs.warn("worker", f"Button click ({row},{col}) failed: {exc}")
            return None

    async def _cancel_if_present(self, message: Any) -> None:
        if message is None:
            return
        btns = extract_button_matrix(message)
        btn = find_cancel_button(btns) or find_close_button(btns)
        if btn:
            await self._safe_click(message, btn[0], btn[1])

    async def _loop(self) -> None:
        self.running = True
        self.logs.info(
            "worker",
            "Worker started: 5 lossless bot lanes (1 kept for live songs), 5 Apple Music bot lanes, "
            "backup bot in the group.",
        )
        recovered = False
        try:
            while not self._stop.is_set():
                if not self._telegram_ready() or not self.config_mgr.is_routing_configured():
                    await self._wait_wake(timeout=3.0)
                    continue
                if not self.harvester.bot_ids:
                    await self.harvester.resolve_bots()
                if not recovered:
                    # Uploads that arrived while offline may already answer the interrupted jobs.
                    for _ in range(80):
                        if not self.harvester.catching_up:
                            break
                        await asyncio.sleep(0.25)
                    await self.finish_copied_jobs()
                    await self.db.release_waiting()
                    recovered = True
                if self.paused:
                    await self._wait_wake(timeout=1.0)
                    continue
                if not await self._dispatch_one():
                    await self._wait_lane_or_wake(timeout=self._idle_wait())
        finally:
            self.running = False

    async def _dispatch_one(self) -> bool:
        """Start the most urgent job that has a free lane. False when nothing can start."""
        lossless_ok = self._lossless_available() and self.cooldown_remaining("lossless") <= 0.0
        alac_ok = self._alac_available() and self.cooldown_remaining("alac") <= 0.0
        lossless_lane = self._first_free(self.LOSSLESS_BG_LANES) if lossless_ok else None
        alac_lane = self._first_free(self.ALAC_LANES) if alac_ok else None

        # A live song takes any lossless lane, including the one nothing else may use. When those
        # are all taken it goes to the Apple Music bot, even while the CPU is too busy for other work.
        live_lane = None
        if lossless_ok and self._lossless_song_capable():
            live_lane = lossless_lane or self._first_free((self.LOSSLESS_EXPRESS_LANE,))
        if live_lane is None and self._worth_a_try("alac"):
            live_lane = alac_lane
        if live_lane is not None:
            job = await self.db.claim_next_job(allowed_kinds=("song",), max_priority=PRIORITY_LIVE)
            if job is not None:
                self._spawn_job(job, live_lane)
                return True

        if self.is_busy():
            return False
        cursor = self._rr_cursor
        song_lane = self._pick_song_lane()
        kinds: list[str] = []
        if song_lane is not None:
            kinds.append("song")
        # Both bots download albums at the same time. Those that only Apple Music has go to the Apple Music bot, which
        # also takes the others once every lossless lane is busy.
        alac_album_lane = self._first_free(self.ALAC_ALBUM_LANES) if alac_ok else None
        stores: list[str] = []
        if lossless_lane is not None:
            kinds += ["tidal_url", "qobuz_url"]
            stores += ["", "lossless"] if self._alac_available() else ["", "lossless", "apple"]
        if alac_lane is not None:
            kinds += ["apple_url", "alac_album"]
        if alac_album_lane is not None:
            stores.append("apple")
            if lossless_lane is None and (self._worth_a_try("alac") or not lossless_ok):
                stores += [""] if self._lossless_available() else ["", "lossless"]
        if stores:
            kinds.append("album")
        playlists = sum(j["kind"] == "spotify_playlist" for j in self.active_jobs.values())
        # Without the lossless bot a playlist job only hands its songs back.
        if playlists < self.MAX_PLAYLISTS and (lossless_lane or (alac_lane and not self._lossless_available())):
            kinds.append("spotify_playlist")
        job = await self.db.claim_next_job(allowed_kinds=tuple(kinds), album_stores=tuple(stores)) if kinds else None
        if job is None or job["kind"] != "song":
            self._rr_cursor = cursor
        if job is None:
            return False
        kind = str(job["kind"])
        if kind == "song":
            lane = self._lane_for_pick(job) or song_lane
        elif kind in ("apple_url", "alac_album"):
            lane = alac_lane
        elif kind == "album" and alac_album_lane is not None and (job["store"] == "apple" or lossless_lane is None):
            lane = alac_album_lane
        else:
            lane = lossless_lane or alac_lane
        self._spawn_job(job, str(lane))
        return True

    def _idle_wait(self, default: float = 5.0) -> float:
        if self.is_busy():
            return 1.0
        waits = [self.cooldown_remaining(k) for k in ("lossless", "alac", "backup")]
        return max(0.25, min([default, *(w for w in waits if w > 0.0)]))

    def _spawn_job(self, job: dict[str, Any], lane: str) -> None:
        job_id = int(job["id"])
        self.active_jobs[job_id] = job
        self._active_lane_jobs[lane] = job
        task = asyncio.create_task(self._run_job_task(job, lane), name=f"bot-job-{job_id}-{lane}")
        self._active_tasks[job_id] = task
        self._lane_tasks[lane] = task

    async def _run_job_task(self, job: dict[str, Any], lane: str) -> None:
        job_id = int(job["id"])
        try:
            await self.process_job(job, primary_bot=lane)
        except asyncio.CancelledError:
            await self.db.complete_job(job_id, "pending", error="interrupted")
            raise
        except (FloodWaitError, ConnectionError, asyncio.TimeoutError) as exc:
            # Telegram is out of reach. That says nothing about the song, so it costs no attempt.
            wait = float(getattr(exc, "seconds", 0) or 0) + 15.0
            self._release_urls(job_id)
            await self.db.postpone_job(job_id, wait, f"Telegram is out of reach: {exc!r}", count=False)
            self.logs.warn("worker", f"Job #{job_id} waits {wait:.0f}s, Telegram is out of reach: {exc!r}")
        except Exception as exc:
            self.logs.error("worker", f"Job #{job_id} crashed: {exc!r}")
            upset = isinstance(exc, ServerError) or "request was unsuccessful" in str(exc).lower()
            await self._fail(job, [str(exc)[:200] or repr(exc)], 60.0 if upset else 0.0)
        finally:
            self.active_jobs.pop(job_id, None)
            self._active_tasks.pop(job_id, None)
            if self._lane_tasks.get(lane) is asyncio.current_task():
                self._lane_tasks.pop(lane, None)
                self._active_lane_jobs.pop(lane, None)
            self._lane_done.set()

    async def _wait_wake(self, timeout: float = 5.0) -> None:
        self.wake_event.clear()
        try:
            await asyncio.wait_for(self.wake_event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass

    async def _wait_lane_or_wake(self, timeout: float = 5.0) -> None:
        self.wake_event.clear()
        self._lane_done.clear()
        wake_t = asyncio.create_task(self.wake_event.wait())
        lane_t = asyncio.create_task(self._lane_done.wait())
        done, pending = await asyncio.wait(
            {wake_t, lane_t},
            timeout=max(0.05, timeout),
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    @staticmethod
    def _format_search_query(title: str, artists: str, fallback_query: str = "") -> str:
        """Build a clean search query capping credited artists to max 2."""
        t = (title or "").strip()
        a = limit_artists_for_query(artists, max_artists=2)
        if t and a:
            return f"{t} {a}".strip()
        if t:
            return t
        return (fallback_query or "").strip()

    # ── Finishing jobs once their tracks are Archived ─────────────────────────

    async def _deliver(self, job: dict[str, Any], bot: str, detail: dict[str, Any] | None = None) -> None:
        """The bot has delivered. The job is done only when the copies are in the Archive."""
        job_id = int(job["id"])
        if detail is not None:
            await self.db.set_job_detail(job_id, detail)
        await self.db.complete_job(job_id, "archiving", bot_used=bot)
        self.harvester.wake_copier()
        await self._on_job_copied(job_id)

    async def _on_job_copied(self, job_id: int) -> None:
        job = await self.db.get_job(job_id)
        if job is None or job["status"] != "archiving" or job_id in self._finishing:
            return
        counts = await self.db.copy_counts(job_id)
        if counts["pending"]:
            return
        self._finishing.add(job_id)
        try:
            if counts["failed"]:
                await self.db.complete_job(
                    job_id,
                    "failed",
                    bot_used=job["bot_used"],
                    error=f"{counts['failed']} delivered track(s) couldn't be copied to the archive",
                )
            elif job["detail"]:
                # May look up a track list, so it must not hold up the copying of other tracks.
                task = asyncio.create_task(self._finish_album(job))
                self._finish_tasks.add(task)
                task.add_done_callback(self._finish_tasks.discard)
                return
            else:
                await self.db.complete_job(job_id, "done", bot_used=job["bot_used"])
                self.logs.info("worker", f"Job #{job_id} completed via {job['bot_used']}")
        finally:
            self._release_urls(job_id)
            if not job["detail"] or counts["failed"]:
                self._finishing.discard(job_id)
        self.wake_event.set()

    async def finish_copied_jobs(self) -> None:
        """Finish jobs whose copies ended while nobody was watching (e.g. a restart)."""
        for job in await self.db.list_jobs_with_status("archiving"):
            await self._on_job_copied(int(job["id"]))

    async def _finish_album(self, job: dict[str, Any]) -> None:
        job_id = int(job["id"])
        try:
            detail = json.loads(job["detail"])
            await self._close_album(job, detail)
        except Exception as exc:
            self.logs.error("worker", f"Job #{job_id}: couldn't check the album: {exc!r}")
            await self.db.complete_job(job_id, "failed", bot_used=job["bot_used"], error=str(exc)[:200])
        finally:
            self._finishing.discard(job_id)
            self.wake_event.set()

    async def _close_album(self, job: dict[str, Any], detail: dict[str, Any]) -> None:
        """Record a complete album, or queue only the songs that didn't arrive."""
        job_id = int(job["id"])
        got, expected = int(detail.get("got") or 0), int(detail.get("expected") or 0)
        platform, url = str(detail.get("platform") or ""), str(detail.get("url") or "")
        album = str(detail.get("album") or job["album"] or job["title"] or job["query"])
        artists = str(job["artists"] or "")

        missing = []
        tracks = []
        if url and (not expected or got < expected):
            tracks = await self.resolver.album_tracks(platform, url)
            expected = expected or len(tracks)
            for track in tracks if got < expected else ():
                if await self.db.find_archived(track.title, track.artist or artists, track.duration) is None:
                    missing.append(track)
        unknown_gap = got < expected and not tracks

        await self.db.record_downloaded_album(
            album,
            artists,
            album_key=str(job["dedupe_key"] or "") if job["kind"] in ("album", "alac_album") else "",
            platform=platform,
            url=url,
            bot_used=job["bot_used"],
            partial=bool(missing) or unknown_gap,
        )
        if _unrequested(job):
            # What is missing gets its turn at night, one by one.
            await self.db.add_discovery_songs([(t.title, t.artist or artists, t.duration) for t in missing])
            await self.db.complete_job(job_id, "done", bot_used=job["bot_used"])
            self.logs.info("worker", f"Job #{job_id} album '{album}': {got} of {expected or '?'} songs via {job['bot_used']}")
            return
        if unknown_gap:
            error = f"only {got} of {expected} songs arrived, and the track list couldn't be read"
            await self.db.complete_job(job_id, "failed", bot_used=job["bot_used"], error=error)
            self.logs.warn("worker", f"Job #{job_id} album '{album}': {error}")
            return
        if not missing:
            await self.db.complete_job(job_id, "done", bot_used=job["bot_used"])
            self.logs.info("worker", f"Job #{job_id} album completed via {job['bot_used']} ({platform})")
            return
        # The job ends first, so the missing songs aren't treated as still covered by it.
        await self.db.complete_job(
            job_id, "partial", bot_used=job["bot_used"], error=f"{len(missing)} missing song(s) queued"
        )
        for track in missing:
            credit = track.artist or artists
            await self.db.enqueue_job(
                kind="song",
                query=f"{track.title} {credit}".strip(),
                title=track.title,
                artists=credit,
                duration=track.duration,
                dedupe_key=make_dedupe_key(track.title, credit),
                source="album_gap",
                priority=int(job["priority"]),
            )
        self.logs.warn(
            "worker", f"Job #{job_id} album '{album}' is partial; queued {len(missing)} missing song(s)."
        )

    # ── Jobs ──────────────────────────────────────────────────────────────────

    async def process_job(self, job: dict[str, Any], primary_bot: str | None = None) -> None:
        token = current_job.set(job)
        try:
            kind = str(job["kind"])
            self.logs.info("worker", f"Processing job #{job['id']} [{kind}]: {job['query']}")
            if kind == "song":
                await self._process_song(job, primary_bot or self._pick_song_lane() or "lossless_1")
            elif kind == "album":
                await self._process_album(job, apple_first=str(primary_bot).startswith("apple"))
            elif kind == "alac_album":
                await self._process_album(job, search_first=True)
            elif kind in ("tidal_url", "qobuz_url", "apple_url"):
                await self._process_link(job)
            elif kind == "spotify_playlist":
                await self._process_playlist(job)
            else:
                await self.db.complete_job(int(job["id"]), "failed", error=f"Unknown job kind: {kind}")
        finally:
            current_job.reset(token)

    async def _process_link(self, job: dict[str, Any]) -> None:
        url = str(job["query"])
        kind = str(job["kind"])
        platform = {"tidal_url": "tidal", "qobuz_url": "qobuz"}.get(kind, "apple")
        title = str(job.get("title") or "")
        bot = self._bot_name(platform)
        if platform == "apple":
            is_album = "/album/" in url.lower() and "i=" not in url.lower()
        else:
            is_album = "/album/" in url.lower() and "/track/" not in url.lower()
        ok, reason, got = await self._download(platform, url, "" if title == url else title)
        asked_backup = False
        if not ok and platform == "apple" and not (is_album or _in_japan(url)) and self._backup_ready():
            item_id = extract_url_item_id(url)
            # With songs in line there, look in the other stores first, when they can be searched for it.
            if not self._backup_links or not item_id or not await self.resolver.track_details(platform, item_id):
                asked_backup = True
                ok, why = await self._ask_backup(url, None)
                if ok:
                    bot, got = self.config_mgr.config.bot_backup, 1
                else:
                    self.logs.warn("worker", f"Job #{job['id']}: the backup bot failed for {url} ({why})")
        if not ok and not self._was_busy(reason):
            if is_album:
                tracks = await self.resolver.album_tracks(platform, url)
                if tracks:
                    self.logs.warn("worker", f"Job #{job['id']}: {bot} can't download this album ({reason}); asking for its songs.")
                    detail = {"platform": platform, "url": url, "got": 0, "expected": len(tracks), "album": title or url}
                    await self._deliver(job, bot, detail)
                    return
            elif (item_id := extract_url_item_id(url)) and (
                known := await self.resolver.track_details(platform, item_id)
            ):
                self.logs.info("worker", f"Job #{job['id']}: {bot} can't download this link ({reason}); looking for the song elsewhere.")
                job.update(title=known.title, artists=known.artist, duration=known.duration)
                await self.db.set_job_names(int(job["id"]), known.title, known.artist, known.duration)
                await self._process_song(
                    job,
                    "lossless_1",
                    failed={platform: f"{bot}: {reason}"},
                    apple_link=url if platform == "apple" else "",
                    asked_backup=asked_backup,
                )
                return
        if ok:
            detail = {"platform": platform, "url": url, "got": got, "album": title or url} if is_album else None
            await self._deliver(job, bot, detail)
            return
        await self._fail(job, [f"{bot}: {reason}"], self._retry_delay(platform, reason), bot)

    async def _process_playlist(self, job: dict[str, Any]) -> None:
        """Have the lossless bot fetch a whole Spotify playlist.

        Its songs wait for this job. Afterwards each one checks the Archive and is fetched alone if it
        didn't arrive, for example because the bot only had it as AAC or Dolby Atmos.
        """
        job_id = int(job["id"])
        bot = self._bot_name("spotify")
        songs = [s for s in await self.db.list_waiting_songs() if int(s["covered_by"]) == job_id]
        missing = [
            s for s in songs if await self.db.find_archived(s["title"], s["artists"], int(s["duration"])) is None
        ]
        ok, reason = False, "most of it has already arrived"
        if missing and len(missing) * 2 >= len(songs):
            for _ in range(2):
                ok, reason, got = await self._download("spotify", str(job["query"]), expected_count=len(songs))
                if ok:
                    self.logs.info("worker", f"Job #{job_id}: playlist '{job['title']}' delivered {got} song(s).")
                    await self._deliver(job, bot)
                    return
                if "read spotify playlist" not in reason.lower():
                    break
                await asyncio.sleep(self.UPLOAD_RETRY_SECONDS)
        delay = self._retry_delay("spotify", reason)
        if delay and int(job.get("attempts") or 0) < self.MAX_POSTPONES:
            await self._fail(job, [f"{bot}: {reason}"], delay)
            return
        await self.db.complete_job(job_id, "skipped", bot_used=bot, error=f"{reason}; fetching its songs one by one")
        self.logs.warn("worker", f"Job #{job_id}: playlist '{job['title']}': {reason}. Fetching its songs one by one.")

    async def _fail(
        self, job: dict[str, Any], errors: list[str], retry_after: float = 0.0, bot: str = ""
    ) -> None:
        """End a job, unless a bot or catalog was only busy: then it goes back in the queue."""
        job_id = int(job["id"])
        error = " || ".join(errors) or "no download bot available"
        self._release_urls(job_id)
        picked = _unrequested(job)
        if picked and not _unrequested(await self.db.get_job(job_id) or job):
            # Someone asked for it in the meantime, so now every source gets its turn.
            await self.db.postpone_job(job_id, 0.0, error, count=False)
            self.wake_event.set()
            return
        if retry_after > 0 and int(job.get("attempts") or 0) < self.MAX_POSTPONES:
            await self.db.postpone_job(job_id, retry_after, error)
            self.logs.warn("worker", f"Job #{job_id} will be tried again in {retry_after:.0f}s: {error}")
            return
        if picked:
            # Nobody misses it, so it doesn't belong on the list of songs that need attention.
            await self.db.complete_job(job_id, "cancelled", bot_used=bot, error=error)
            await self.db.delete_job(job_id)
            self.logs.info("discovery", f"Not available, leaving it out: {job['query']} ({error})")
            return
        await self.db.complete_job(job_id, "failed", bot_used=bot, error=error)
        self.logs.error("worker", f"Job #{job_id} failed: {error}")

    # ── Songs ─────────────────────────────────────────────────────────────────

    async def _process_song(
        self,
        job: dict[str, Any],
        lane: str,
        failed: dict[str, str] | None = None,
        apple_link: str = "",
        asked_backup: bool = False,
    ) -> None:
        """``failed`` names stores whose link for this song has just failed, and why."""
        title = str(job.get("title") or job["query"])
        artists = clean_artist_credit(str(job.get("artists") or ""))
        context = {
            "media_id": str(job.get("media_id") or "").strip(),
            "title": title,
            "artists": str(job.get("artists") or ""),
            "duration": int(job.get("duration") or 0),
            "norm_title": normalize_title(title),
            "norm_artist": normalize_artist(artists),
            "version_tag": extract_version_tag(title),
            "source": str(job.get("source") or ""),
            "names": [],
        }
        identities = [(title, artists)]
        by_title = split_uploader_title(title, artists)
        if by_title is not None and artists:
            identities.append(by_title)
        elif by_title is not None:
            # Without an artist field, one side of 'A - B' is the artist, in either order.
            identities = [by_title, (by_title[1], by_title[0])]
        identities = list(dict.fromkeys((form, a) for t, a in identities for form in (without_guest(t), t)))
        song = SongRequest(
            job, *identities[0], context["duration"], context["media_id"], identities, context
        )
        if failed:
            song.failed_platforms.update(failed)
            song.errors.extend(failed.values())
            song.retry_after = max(self._retry_delay(p, reason) for p, reason in failed.items())
        song.apple_url, song.backup_failed = apple_link, asked_backup
        song.video_id = song.media_id if _YOUTUBE_ID_RE.fullmatch(song.media_id) else ""

        for name, artist in identities:
            if await self._use_archived(song, await self.db.find_archived(name, artist, song.duration)):
                return
        if not int(job.get("solo") or 0):
            album = await self.db.find_active_album_job(title, str(job.get("album") or ""), artists)
            if album is not None:
                await self._wait_for(job, int(album["id"]), f"album '{album['album'] or album['title']}'")
                return
        self.harvester.register_active_job(context)

        steps: dict[str, Callable[[SongRequest], Awaitable[bool]]] = {
            "tidal": lambda s: self._try_catalog(s, "tidal"),
            "qobuz": lambda s: self._try_catalog(s, "qobuz"),
            "apple": lambda s: self._try_catalog(s, "apple"),
            "japan": lambda s: self._try_catalog(s, "japan"),
            "names": self._try_other_name,
            "search": self._try_alac_search,
            "backup": self._try_backup,
            "video": self._try_video_id,
        }
        cjk = is_cjk_query(title, artists)
        # A bot that keeps failing isn't asked first, but it still gets its turn later.
        if lane.startswith("apple") and self._resting("alac"):
            if self._first_free(self.LOSSLESS_BG_LANES) or not self._worth_a_try("alac"):
                lane = "lossless_1"
        elif lane.startswith("lossless") and self._resting("lossless") and not self._resting("alac"):
            lane = "apple_1"
        if lane == self.BACKUP_LANE and _unrequested(job):
            song.backup_first = True
            order = ("apple", "tidal", "qobuz", "japan")
        elif lane == self.BACKUP_LANE and not cjk:
            order = ("backup", "tidal", "qobuz", "apple", "japan", "names", "search", "video")
        elif lane.startswith("apple") and not cjk:
            order = ("apple", "tidal", "qobuz", "japan", "names", "search", "backup", "video")
        else:
            order = ("tidal", "qobuz", "apple", "japan", "names", "search", "backup", "video")
        for name in order:
            if name in self.SLOW_STEPS and _unrequested(job):
                continue
            if song.other_length and name in ("search", "backup"):
                continue  # Apple Music was asked already, and the menus don't always tell the length
            if name not in (failed or {}) and await steps[name](song):
                return
        # A store that was only busy may have the right version, so it is asked again first.
        busy = song.retry_after > 0 and int(job.get("attempts") or 0) < self.MAX_POSTPONES
        if busy or not await self._take_other_length(song):
            await self._fail(job, song.errors, song.retry_after)

    async def _wait_for(self, job: dict[str, Any], other_id: int, what: str) -> None:
        # Links this job had claimed are free again, or two jobs could wait for each other forever.
        self._release_urls(int(job["id"]))
        await self.db.cover_job(int(job["id"]), other_id)
        self.promote(other_id, _priority(job))
        # The other job may have ended in the meantime.
        await self.db.release_waiting()
        self.logs.info("worker", f"Job #{job['id']} waits for {what} (job #{other_id}): {job['query']}")

    async def _use_archived(self, song: SongRequest, track: dict[str, Any] | None) -> bool:
        """Finish without downloading when the track is already in the Archive."""
        if track is None:
            return False
        self._release_urls(song.id)
        await self.harvester.map_request(song.context, track)
        have = "already archived"
        if not same_length(song.duration, track["duration"]):
            have = f"only another version is archived ({_clock(track['duration'])} instead of {_clock(song.duration)})"
        await self.db.complete_job(song.id, "skipped", error=have)
        self.logs.info("worker", f"Job #{song.id} {have}; skipping: {song.job['query']}")
        return True

    async def _handled_elsewhere(self, song: SongRequest, hit: ResolvedTrack) -> bool:
        """After a store match: is the track Archived under its store name, or on its way?"""
        for title, artist in ((hit.title, hit.artist), *hit.names):
            found = await self.db.find_archived(title, artist, hit.duration or song.duration)
            if await self._use_archived(song, found):
                return True
        owner = self._url_owner.setdefault(hit.url, song.id)
        if owner != song.id and not int(song.job.get("solo") or 0):
            await self._wait_for(song.job, owner, "the same song")
            return True
        return False

    def _release_urls(self, job_id: int) -> None:
        for url in [u for u, owner in self._url_owner.items() if owner == job_id]:
            del self._url_owner[url]

    def _store_usable(self, platform: str) -> bool:
        if platform in ("apple", "japan"):
            return self._alac_available()
        return self._lossless_available() and getattr(self.resolver, f"{platform}_configured")()

    async def _try_catalog(self, song: SongRequest, platform: str) -> bool:
        """Find the song in one catalog and have the matching bot download that exact link."""
        label = {"tidal": "Tidal", "qobuz": "Qobuz", "apple": "Apple Music", "japan": "Apple Music Japan"}[platform]
        if platform == "japan" and (
            "apple" in song.failed_platforms or getattr(self.resolver, "resolve_itunes_japan", None) is None
        ):
            return False
        if not self._store_usable(platform) and not (platform == "apple" and song.backup_first):
            return False
        song.asked_platforms.add(platform)
        lookup = {"apple": "resolve_itunes", "japan": "resolve_itunes_japan"}.get(platform, f"resolve_{platform}")
        resolve = getattr(self.resolver, lookup)
        self._set_stage("")
        hit: ResolvedTrack | None = None
        other: ResolvedTrack | None = None
        for title, artist in song.identities:
            hit = await resolve(title, artist, song.duration)
            if hit is not None and not same_length(song.duration, hit.duration):
                hit, other = None, other or hit
            if hit is not None:
                break
        store = "apple" if platform == "japan" else platform
        if hit is None and other is not None:
            self._set_aside(song, store, other)
            return False
        if hit is None:
            pause = getattr(self.resolver, "pause_remaining", lambda: 0.0)()
            if pause > 0:
                song.errors.append(f"{label}: search is paused")
                song.retry_after = max(song.retry_after, pause + 1.0)
            else:
                song.errors.append(f"{label}: no match (>=83%)")
            return False
        song.learn(hit)
        if platform == "apple":
            song.apple_url = hit.url
        self.logs.info(
            "worker",
            f"Job #{song.id}: found on {label} ({hit.title} — {hit.artist}, score {hit.score:.1f}): {hit.url}",
        )
        return await self._download_song(song, store, hit)

    def _set_aside(self, song: SongRequest, platform: str, hit: ResolvedTrack) -> None:
        """This store has another version of the song. Another store, or the YouTube link, may have the right one."""
        if any(hit.url == known.url for _, known in song.other_length):
            return
        song.other_length.append((platform, hit))
        lengths = f"{_clock(hit.duration)} instead of {_clock(song.duration)}"
        song.errors.append(f"{platform}: only another version ({lengths})")
        self.logs.info("worker", f"Job #{song.id}: another version on {platform} ({hit.title}, {lengths}): {hit.url}")

    async def _take_other_length(self, song: SongRequest) -> bool:
        """Nobody has the song in the right length, as with many music videos: take the version there is."""
        for platform, hit in song.other_length:
            if platform in song.failed_platforms:
                continue
            song.learn(hit)
            if platform == "apple" and not _in_japan(hit.url):
                song.apple_url = hit.url
            if await self._download_song(song, platform, hit):
                return True
        return False

    async def _try_other_name(self, song: SongRequest) -> bool:
        """No store knows the song by this name: learn its catalog name, then ask the stores again."""
        find = getattr(self.resolver, "find_song_name", None)
        if find is None:
            return False
        for title, artist in list(song.identities):
            found = await find(title, artist, song.duration, song.video_id)
            if found is not None:
                break
        else:
            return False
        self.logs.info(
            "worker", f"Job #{song.id}: also known as {found.title} — {found.artist} ({found.duration}s)"
        )
        song.video_id = song.video_id or found.video_id
        song.duration = song.duration or found.duration
        song.context["names"].append((found.title, found.artist))
        for name in dict.fromkeys((found.title, *song_name_forms(found.title))):
            if await self._use_archived(
                song, await self.db.find_archived(name, found.artist, found.duration)
            ):
                return True
        tried = {(normalize_title(t), normalize_artist(a)) for t, a in song.identities}
        song.identities = [
            (name, found.artist)
            for name in song_name_forms(found.title)
            if (normalize_title(name), normalize_artist(found.artist)) not in tried
        ]
        if not song.identities:
            song.identities = [(found.title, found.artist)]
        for platform in ("tidal", "qobuz", "apple", "japan"):
            if platform not in song.failed_platforms and await self._try_catalog(song, platform):
                return True
        # The bots are still asked for the requested name first: it may be one the user typed by hand.
        song.artists = song.artists or found.artist
        return False

    async def _download_song(self, song: SongRequest, platform: str, hit: ResolvedTrack) -> bool:
        if song.media_id and not song.failed_platforms and not same_length(song.duration, hit.duration):
            self.db.only_other_length.add(song.media_id)
        if await self._handled_elsewhere(song, hit):
            return True
        us_apple = platform == "apple" and not _in_japan(hit.url)
        if us_apple and song.backup_first and self._backup_ready():
            if await self._send_to_backup(song, hit.url):
                return True
        bot = self._bot_name(platform)
        ok, reason, _ = await self._download(platform, hit.url, hit.title or song.title, song.context)
        if ok:
            await self._deliver(song.job, bot)
            return True
        song.errors.append(f"{bot} {platform}: {reason}")
        song.failed_platforms.add(platform)
        song.retry_after = max(song.retry_after, self._retry_delay(platform, reason))
        self.logs.warn("worker", f"Job #{song.id}: {bot} failed for {hit.url} ({reason})")
        return us_apple and await self._retry_on_backup(song, hit.url)

    def _backup_ready(self) -> bool:
        return (
            self._backup_available()
            and not self._resting("backup")
            and self.cooldown_remaining("backup") <= 0.0
        )

    async def _retry_on_backup(self, song: SongRequest, url: str) -> bool:
        """The Apple Music bot couldn't deliver this Apple link, so the backup bot gets the same link at once."""
        if song.backup_failed or _unrequested(song.job) or not self._backup_ready():
            return False
        # It takes one song at a time, and the lossless bot four. So nothing stands in line there while
        # another store is left to ask; if that one doesn't have the song, the link still goes there.
        untried = any(p not in song.asked_platforms and self._store_usable(p) for p in ("tidal", "qobuz"))
        if untried and self._backup_links:
            return False
        return await self._send_to_backup(song, url)

    async def _send_to_backup(self, song: SongRequest, url: str) -> bool:
        self._set_stage("bots")
        bot = self.config_mgr.config.bot_backup
        ok, reason = await self._ask_backup(url, song.context)
        if ok:
            self.logs.info("worker", f"Job #{song.id}: {bot} delivered {url}")
            await self._deliver(song.job, bot)
            return True
        song.backup_failed = True
        song.errors.append(f"{bot}: {reason}")
        if self._was_busy(reason):
            song.retry_after = max(song.retry_after, 30.0)
        self.logs.warn("worker", f"Job #{song.id}: {bot} failed for {url} ({reason})")
        return False

    async def _ask_backup(self, url: str, context: dict[str, Any] | None) -> tuple[bool, str]:
        self._context = context
        self._backup_links += 1
        try:
            ok, reason = await self._run_backup_link(clean_apple_track_url(url) or url)
        finally:
            self._backup_links -= 1
        if not self._was_busy(reason):
            self._note_result("backup", "" if ok else reason or "failed")
        return ok, self._note_limit("backup", reason)

    def _search_names(self, song: SongRequest) -> tuple[str, str]:
        """Best title and artist to type into a bot's own search."""
        hit = song.best_hit
        if hit is not None and (not song.artists or any(ord(c) > 127 for c in song.artists)):
            return hit.title or song.title, hit.artist_slug or hit.artist or song.artists
        return strip_title_clutter(song.title), song.artists

    def _bot_searches(self, song: SongRequest) -> list[tuple[str, str]]:
        """Names to type into a bot's search: the requested one, then those learned since.

        A bot finds nothing for '過ぎゆく日と君へ - To the passing day', so each half is asked by itself.
        """
        names: dict[tuple[str, str], tuple[str, str]] = {}
        for title, artist in (self._search_names(song), *song.identities):
            halves = split_bilingual_title_variants(title)[1:]
            for name in sorted(halves, key=has_foreign_script) or [title]:
                names.setdefault((normalize_title(strip_title_clutter(name)), normalize_artist(artist)), (name, artist))
        return list(names.values())

    async def _try_alac_search(self, song: SongRequest) -> bool:
        if not self._alac_available():
            return False
        self._set_stage("bots")
        bot = self.config_mgr.config.bot_alac
        for title, artist in self._bot_searches(song):
            if (left := self.cooldown_remaining("alac")) > 0.0:
                song.errors.append(f"{bot}: cooling down ({left:.0f}s)")
                song.retry_after = max(song.retry_after, left)
                return False
            query = self._format_search_query(title, artist, str(song.job["query"]))
            async with self._alac_search_slot.slot(), self._alac_slots.slot():
                self._context = song.context
                ok, reason = await self._run_alac_search(query, title, artist, song.duration)
            reason = self._note_limit("alac", reason)
            if ok:
                await self._deliver(song.job, bot)
                return True
            song.errors.append(f"{bot} /search: {reason}")
        return False

    async def _try_backup(self, song: SongRequest) -> bool:
        """Backup: a direct Apple link when there is one, otherwise the bot's search menu."""
        if not self._backup_available():
            return False
        self._set_stage("bots")
        bot = self.config_mgr.config.bot_backup
        if song.apple_url:
            if song.backup_failed:
                return False
            if (left := self.cooldown_remaining("backup")) > 0.0:
                song.errors.append(f"{bot}: cooling down ({left:.0f}s)")
                song.retry_after = max(song.retry_after, left)
                return False
            ok, reason = await self._ask_backup(song.apple_url, song.context)
            if ok:
                await self._deliver(song.job, bot)
            else:
                song.backup_failed = True
                song.errors.append(f"{bot}: {reason}")
            return ok
        for title, artist in self._bot_searches(song):
            query = self._format_search_query(title, artist, str(song.job["query"]))
            async with self._backup_slot.slot():
                if (left := self.cooldown_remaining("backup")) > 0.0:
                    song.errors.append(f"{bot}: cooling down ({left:.0f}s)")
                    song.retry_after = max(song.retry_after, left)
                    return False
                await self._pace_after_backup_send()
                self._context = song.context
                ok, reason = await self._run_backup(query, title, artist, song.duration)
            reason = self._note_limit("backup", reason)
            if ok:
                await self._deliver(song.job, bot)
                return True
            song.errors.append(f"{bot}: {reason}")
        return False

    async def _try_video_id(self, song: SongRequest) -> bool:
        """Last resort: ask the lossless bot which store tracks belong to BitChord's YouTube video."""
        if not self._lossless_available() or not _YOUTUBE_ID_RE.fullmatch(song.video_id):
            return False
        bot = self.config_mgr.config.bot_lossless
        async with self._link_lookup_slot.slot():
            info, urls, reason = await self._run_link_lookup(song.video_id)
        if not info:
            song.errors.append(f"{bot} /altlinks: {reason}")
            return False
        if not self._same_song(song, info):
            song.errors.append(f"{bot} /altlinks: found a different song ({info['title']} — {info['artist']})")
            return False
        for platform, marker in (("tidal", "tidal.com/"), ("qobuz", "qobuz.com/"), ("apple", "music.apple.com/")):
            url = next((u for u in urls if marker in u and "geo." not in u), "")
            item_id = extract_url_item_id(url)
            if not item_id or (platform == "apple" and not self._alac_available()):
                continue
            # One answer can mix recordings, such as the album version on Apple and a demo on Qobuz.
            linked = await self.resolver.track_details(platform, item_id)
            if platform == "apple":
                if linked is None and getattr(self.resolver, "pause_remaining", lambda: 0.0)() <= 0:
                    song.errors.append(f"{bot} /altlinks: the apple link isn't sold in the US or Japan")
                    continue
                url = f"https://music.apple.com/{(linked.store if linked else 'US').lower()}/song/track/{item_id}"
            else:
                url = {"tidal": "https://tidal.com/browse/track/", "qobuz": "https://open.qobuz.com/track/"}[
                    platform
                ] + item_id
            if linked and names_another_song(linked.title, [*(t for t, _ in song.identities), info["title"]]):
                song.errors.append(f"{bot} /altlinks: the {platform} link is another song ({linked.title} — {linked.artist})")
                continue
            title, length = (linked.title, linked.duration) if linked else (info["title"], info["duration"])
            wanted = song.duration or info["duration"]
            if extract_version_tag(title) != song.context["version_tag"] or (
                wanted and length and abs(wanted - length) > 10
            ):
                song.errors.append(f"{bot} /altlinks: the {platform} link is another version ({title})")
                continue
            hit = ResolvedTrack(platform, url, title, song.artists or info["artist"], length)
            song.learn(hit)
            self.logs.info("worker", f"Job #{song.id}: found through its YouTube link: {url}")
            if await self._download_song(song, platform, hit):
                return True
        song.errors.append(f"{bot} /altlinks: no usable link")
        # Even without a link, the answer says what the song is really called.
        name = split_uploader_title(info["title"], info["artist"]) or (info["title"], info["artist"])
        known = {(normalize_title(t), normalize_artist(a)) for t, a in song.identities}
        length = song.duration or info["duration"]
        lengths = [length] if (normalize_title(name[0]), normalize_artist(name[1])) not in known else []
        if song.video_id == song.media_id and length:
            lengths.append(0)  # a music video often runs longer than the album version
        if lengths:
            self.logs.info("worker", f"Job #{song.id}: its YouTube link is {name[0]} — {name[1]}")
        for asked in lengths:
            for platform in ("tidal", "qobuz", "apple"):
                if platform in song.failed_platforms or not self._store_usable(platform):
                    continue
                resolve = getattr(self.resolver, "resolve_itunes" if platform == "apple" else f"resolve_{platform}")
                hit = await resolve(*name, asked)
                # Half or double the length is another recording, such as a loop or a snippet.
                if hit is None or (length and hit.duration and not 0.6 <= hit.duration / length <= 1.6):
                    continue
                if not same_length(length, hit.duration):
                    self._set_aside(song, platform, hit)
                    continue
                song.learn(hit)
                self.logs.info("worker", f"Job #{song.id}: found as {hit.title} — {hit.artist}: {hit.url}")
                if await self._download_song(song, platform, hit):
                    return True
        return False

    @staticmethod
    def _same_song(song: SongRequest, info: dict[str, Any]) -> bool:
        """The looked-up video must carry the requested title and artist, in the same version.

        A video BitChord named itself is the song by definition, so there the bot's answer only has to
        fit by length or title: it may name the song in another script and the uploader as the artist.
        """
        found = normalize_title(info["title"])
        credit = f"{info['artist']} {info['title']}"
        if not found or extract_version_tag(info["title"]) != song.context["version_tag"]:
            return False
        own_video = song.video_id == song.media_id
        if own_video and song.duration and info["duration"]:
            return abs(song.duration - info["duration"]) <= 3
        for title, artist in song.identities:
            wanted = normalize_title(title)
            words = set(wanted.split())
            shared = len(words & set(found.split())) / max(1, len(words))
            artist_words = set(normalize_artist(artist).split())
            artist_ok = own_video or (not artist_words and wanted == found) or bool(artist_words & set(normalize_artist(credit).split()))
            if artist_ok and (wanted in found or found in wanted or shared >= 0.5):
                return True
        return False

    # ── Albums ────────────────────────────────────────────────────────────────

    async def _process_album(
        self, job: dict[str, Any], *, search_first: bool = False, apple_first: bool = False
    ) -> None:
        """Tidal -> Qobuz -> Apple Music US -> the Apple Music bot's search, and the JP store only after those.

        On one of its lanes Apple Music comes first, and an album it can't deliver goes back to the queue
        for the lossless bot instead of keeping the lane.
        """
        job_id = int(job["id"])
        album = str(job.get("album") or job.get("title") or job["query"]).strip()
        artists = str(job.get("artists") or "")
        cfg = self.config_mgr.config
        detail = json.loads(job.get("detail") or "{}")
        if detail.get("links") and _unrequested(job):
            await self._fetch_picked_album(job, album, detail)
            return
        known = detail.get("known")
        size = {}
        if known:
            self.resolver.remember_release(album, artists, known)
            size = {"track_count": int(known["track_count"])} if known.get("track_count") else {}

        prev = await self.db.has_downloaded_album(str(job["dedupe_key"] or ""), album, artists)
        if prev is not None and not int(prev.get("partial") or 0):
            await self.db.complete_job(job_id, "skipped", error="already downloaded")
            self.logs.info("worker", f"Job #{job_id} album already downloaded earlier; skipping: {job['query']}")
            return
        if prev is not None and prev["url"]:
            tracks = await self.resolver.album_tracks(prev["platform"], prev["url"])
            if tracks:
                self.logs.info("worker", f"Job #{job_id}: album is partial; checking only its missing songs.")
                detail = {
                    "platform": prev["platform"], "url": prev["url"], "album": album,
                    "got": 0, "expected": len(tracks),
                }
                await self._deliver(job, prev["bot_used"], detail)
                return

        covered = await self.db.cover_songs_with_album(job_id, album, artists)
        if covered:
            self.logs.info("worker", f"Job #{job_id}: {covered} queued song(s) will come from album '{album}'.")

        errors: list[str] = []
        tried: set[str] = set()
        retry_after = 0.0

        async def _download(alb: ResolvedAlbum | None, label: str) -> bool:
            nonlocal retry_after
            if alb is None or not alb.url or alb.url in tried:
                return False
            tried.add(alb.url)
            self.logs.info("worker", f"Job #{job_id}: found album on {label} ({alb.title} — {alb.artist}): {alb.url}")
            ok, reason, got = await self._download(
                alb.platform, alb.url, album, expected_count=alb.track_count
            )
            if not ok:
                errors.append(f"{self._bot_name(alb.platform)} {label}: {reason}")
                retry_after = max(retry_after, self._retry_delay(alb.platform, reason))
                return False
            await self._deliver(
                job,
                self._bot_name(alb.platform),
                {"platform": alb.platform, "url": alb.url, "album": album, "got": got, "expected": alb.track_count},
            )
            return True

        async def _search() -> bool:
            if not self._alac_available():
                return False
            query = self._format_search_query(album, artists, str(job["query"]))
            counter = _delivered.set([])
            try:
                async with self._alac_search_slot.slot(), self._alac_slots.slot():
                    self._context = None
                    ok, reason = await self._run_alac_album_search(query, album, artists)
                got = len(_delivered.get() or [])
            finally:
                _delivered.reset(counter)
            if not ok:
                errors.append(f"{cfg.bot_alac} /search: {self._note_limit('alac', reason)}")
                return False
            await self._deliver(job, cfg.bot_alac, {"platform": "apple", "url": "", "album": album, "got": got})
            return True

        if search_first and await _search():
            return
        primed_fn = getattr(self.resolver, "get_primed_apple_primary_album", None)
        primed = primed_fn(album, artists) if callable(primed_fn) else None
        if primed is not None and primed.storefront == "US" and await _download(primed, "Apple Music US"):
            return
        if apple_first:
            if await _download(await self.resolver.resolve_itunes_album(album, artists, **size), "Apple Music US"):
                return
            if not job.get("store") and self._lossless_song_capable():
                await self.db.leave_to_other_bot(job_id, "lossless")
                self.logs.info("worker", f"Job #{job_id}: not from Apple Music, so the lossless bot gets it: {album}")
                return
        if self._lossless_available():
            if self.resolver.tidal_configured():
                if await _download(await self.resolver.resolve_tidal_album(album, artists), "Tidal"):
                    return
                alt_fn = getattr(self.resolver, "get_album_alt_urls", None)
                for url in alt_fn(album, artists) if callable(alt_fn) else ():
                    if await _download(ResolvedAlbum("tidal", url, album, artists), "Tidal (other edition)"):
                        return
            if self.resolver.qobuz_configured():
                qobuz = await self.resolver.resolve_qobuz_album(album, artists, exclude_urls=tried or None)
                if await _download(qobuz, "Qobuz"):
                    return
        if self._alac_available():
            if await _download(await self.resolver.resolve_itunes_album(album, artists, **size), "Apple Music US"):
                return
        if not search_first and await _search():
            return
        if self._alac_available():
            japan = primed if primed is not None and primed.storefront == "JP" else None
            japan = japan or await self.resolver.resolve_itunes_album(album, artists, store="JP")
            if await _download(japan, "Apple Music JP"):
                return
        pause = getattr(self.resolver, "pause_remaining", lambda: 0.0)()
        await self._fail(job, errors or ["album not found"], max(retry_after, pause))

    async def _fetch_picked_album(self, job: dict[str, Any], album: str, detail: dict[str, Any]) -> None:
        """An album nobody asked for: only the bot it was meant for gets it, and only by the links already found."""
        errors: list[str] = []
        retry_after, bot = 0.0, ""
        for link in detail["links"]:
            platform, url, count = str(link["platform"]), str(link["url"]), int(link.get("track_count") or 0)
            bot = self._bot_name(platform)
            if not errors:  # the songs are those of the first link
                self._expected[url] = detail.get("songs") or []
            try:
                ok, reason, got = await self._download(platform, url, album, expected_count=count)
            finally:
                self._expected.pop(url, None)
            if ok:
                await self._deliver(
                    job, bot, {"platform": platform, "url": url, "album": album, "got": got, "expected": count}
                )
                return
            errors.append(f"{bot}: {reason}")
            retry_after = max(retry_after, self._retry_delay(platform, reason))
            if retry_after or reason == self.ALBUM_LIMIT:
                break  # it isn't about this link
        await self._fail(job, errors, retry_after, bot)

    # ── Talking to the bots ───────────────────────────────────────────────────

    def _bot_name(self, platform: str) -> str:
        cfg = self.config_mgr.config
        return cfg.bot_alac if platform == "apple" else cfg.bot_lossless

    def _note_limit(self, kind: str, reason: str) -> str:
        """Start a cooldown when a bot reported a rate limit."""
        if reason.startswith("rate_limit:"):
            wait = self._trip_cooldown(kind, self._parse_rate_limit_reason(reason))
            self.logs.warn("worker", f"{kind} bot hit its rate limit; cooling down for {wait:.0f}s")
        return reason

    def _album_limit_named(self, kind: str, reason: str) -> bool:
        """The bot downloads no more albums today. Single songs aren't affected, so it isn't given a rest."""
        named = parse_rate_limit_seconds(reason)
        wait = self._parse_rate_limit_reason(reason) if reason.startswith("rate_limit:") else named or 0
        if wait <= self.LONG_WAIT_SECONDS and not _DAILY_LIMIT_RE.search(reason):
            return False
        until_midnight = 86400 - (time.time() + INDIA) % 86400  # when both bots start counting again
        self._album_limit_until[kind] = time.time() + min(until_midnight, wait if wait > self.LONG_WAIT_SECONDS else 86400)
        self.logs.warn("worker", f"The {kind} bot has reached its limit for albums today.")
        return True

    def album_limit_reached(self, kind: str) -> bool:
        return time.time() < self._album_limit_until.get(kind, 0.0)

    @staticmethod
    def _was_busy(reason: str) -> bool:
        return reason.startswith(("rate_limit:", "cooling down", "bot is busy"))

    def _retry_delay(self, platform: str, reason: str) -> float:
        """How long to wait before trying again, or 0 when trying again won't help."""
        if self._was_busy(reason):
            return max(30.0, self.cooldown_remaining("alac" if platform == "apple" else "lossless"))
        if self._is_bot_trouble(reason) and int((current_job.get() or {}).get("attempts") or 0) <= 1:
            return self.TROUBLE_RETRY_SECONDS  # The bot had a bad moment, so the song gets one more chance.
        return 0.0

    async def _download(
        self,
        platform: str,
        url: str,
        expected_title: str = "",
        context: dict[str, Any] | None = None,
        expected_count: int = 0,
    ) -> tuple[bool, str, int]:
        """Send one link to its bot. Returns (ok, reason, number of lossless songs delivered)."""
        self._set_stage(platform)
        kind = "alac" if platform == "apple" else "lossless"
        slots = self._alac_slots if kind == "alac" else self._lossless_slots
        bot_id = self._bot_id(kind)
        if bot_id is None:
            return False, "bot not configured", 0
        if platform == "apple":
            is_album = "/album/" in url.lower() and "i=" not in url.lower()
            url = (clean_apple_album_url(url) if is_album else clean_apple_track_url(url)) or url
            command = f"/amdl {url} #tgu"
        elif platform == "spotify":
            is_album = True
            command = f"/rip {url} #tidal #tgu"
        else:
            is_album = "/album/" in url.lower() and "/track/" not in url.lower()
            command = f"/rip {url} #tgu"

        reason = ""
        upload_retried = False
        stuck_retries = 0
        busy_try = 0
        while busy_try < 4:
            if (left := self.cooldown_remaining(kind)) > 0.0:
                return False, f"cooling down ({left:.0f}s)", 0
            counter = _delivered.set([])
            try:
                async with slots.slot():
                    self._context = context
                    ok, reason = await self._run_link(
                        bot_id, command, url, expected_title, is_album, expected_count
                    )
                    if not ok and is_transient_bot_error(reason) and not upload_retried:
                        upload_retried = True
                        await asyncio.sleep(self.UPLOAD_RETRY_SECONDS)
                        self._context = context
                        ok, reason = await self._run_link(
                            bot_id, command, url, expected_title, is_album, expected_count
                        )
                    if ok:
                        slots.regain()
                    elif is_concurrency_limit_text(reason):
                        slots.refused()
                got = len(_delivered.get() or [])
            finally:
                _delivered.reset(counter)
            if ok:
                self._note_result(kind)
                return True, "", got
            if (task_id := cancelled_task_id(reason)) in self._cancelled_tasks or reason == self.GAVE_UP:
                self._confirmed_cancels.add(task_id)
                if stuck_retries < self.MAX_STUCK_RETRIES:
                    stuck_retries += 1
                    self.logs.info("worker", f"Asking the lossless bot again after its task got stuck: {url}")
                    continue
            if is_album and self._album_limit_named(kind, reason):
                return False, self.ALBUM_LIMIT, got
            if not is_concurrency_limit_text(reason):
                self._note_result(kind, reason or "failed")
                return False, self._note_limit(kind, reason), got
            # Someone is using this bot by hand, or tasks hang in its queue, so fewer slots are ours now.
            if kind == "lossless":
                self._bot_full_until = time.monotonic() + self.STUCK_SECONDS * 1.5
            busy_try += 1
            if busy_try < 4:
                await asyncio.sleep(self.CONCURRENCY_RETRY_SECONDS)
        return False, "bot is busy", 0

    async def _run_link(
        self, bot_id: int, command: str, url: str, expected_title: str, is_album: bool, expected_count: int
    ) -> tuple[bool, str]:
        cfg = self.config_mgr.config
        timeout, idle = float(cfg.download_timeout), float(cfg.album_idle_timeout)
        # The bot needs longer for the Japanese store, and nobody else is left who could deliver the song.
        if bot_id == self._bot_id("alac") and not is_album and not _in_japan(url):
            timeout = min(timeout, self.ALAC_SONG_TIMEOUT)
        if "/playlist/" in url:
            # Songs the bot can't find never arrive, so its "Finished" ends the wait and not a count.
            timeout += self.PLAYLIST_SECONDS_PER_SONG * expected_count
            idle, expected_count = self.PLAYLIST_IDLE_TIMEOUT, 0
        elif is_album and expected_count > self.LARGE_ALBUM:
            timeout += self.ALBUM_SECONDS_PER_SONG * expected_count  # until the first of its songs arrives
        async with self._command(
            bot_id, bot_id, command, expected_title=expected_title, expected_item_id=extract_url_item_id(url)
        ) as inter:
            if url in self._expected:
                self.harvester.expect_songs(bot_id, inter.root_msg_id, self._expected[url])
            if bot_id == self._bot_id("lossless"):
                self._waiting_rips[inter] = (time.monotonic(), not is_album)
            reaction = asyncio.create_task(self._expect_reaction(inter, bot_id))
            try:
                ok, _, err = await inter.wait_for_audio(
                    timeout=timeout,
                    is_album=is_album,
                    album_idle_timeout=idle,
                    expected_count=expected_count if is_album else 0,
                )
            finally:
                reaction.cancel()
                sent, _ = self._waiting_rips.pop(inter, (0.0, False))
            if inter.audio_msgs:
                self._last_answered = max(self._last_answered, sent)
            if not ok:
                said = extract_message_text(inter.latest_msg) if inter.latest_msg is not None else ""
                if is_album and _DAILY_LIMIT_RE.search(said):
                    return False, said[:200]
                return False, self._extract_rate_limit_reason(inter.latest_msg, fallback_text=err) or err
            return await self._judge_uploads(inter)

    async def _expect_reaction(self, inter: PendingInteraction, bot_id: int) -> None:
        """End the wait early when the bot is offline, instead of sitting out the whole download time."""
        await asyncio.sleep(self.REACTION_SECONDS)
        if inter.acknowledged:
            return
        try:
            # Telegram's notices can get lost, so look in the chat itself first.
            seen = [m async for m in self.harvester.client.iter_messages(bot_id, min_id=inter.root_msg_id, limit=50)]
        except Exception as exc:
            self.logs.warn("worker", f"Couldn't check for missed answers: {exc!r}")
            return
        for message in reversed(seen):
            await inter._handle(message, is_edit=False)
        if not inter.acknowledged:
            inter.give_up(self.NO_REACTION)

    async def _watch_bot_queue(self) -> None:
        while True:
            await asyncio.sleep(self.QUEUE_CHECK_INTERVAL)
            now = time.monotonic()
            overdue = any(now - sent >= self.QUEUE_CHECK_AFTER for sent, _ in self._waiting_rips.values())
            if not overdue and now >= self._bot_full_until and not self._abandoned:
                self._queued_tasks.clear()
                continue
            try:
                await self._cancel_stuck_tasks()
            except Exception as exc:
                self.logs.warn("worker", f"Couldn't check the lossless bot's queue: {exc!r}")

    async def _cancel_stuck_tasks(self) -> None:
        """Cancel downloads that hang in the lossless bot's queue. Their songs are then asked for again."""
        bot_id = self._bot_id("lossless")
        if bot_id is None or self.harvester.client is None:
            return
        tasks = []
        async for message in self.harvester.client.iter_messages(bot_id, limit=100):
            if int(message.sender_id or 0) == bot_id and is_status_board(extract_message_text(message)):
                tasks = parse_status_board(extract_message_text(message))
                break
        now = time.monotonic()
        # Songs we can tell are lost without knowing their task.
        for rip, (sent, one_song) in list(self._waiting_rips.items()):
            overtaken = self._last_answered > sent and now - sent >= self.OVERTAKEN_SONG_SECONDS
            if one_song and not rip.audio_msgs and (overtaken or not tasks and now - sent >= self.SILENT_BOT_SECONDS):
                self._waiting_rips.pop(rip)
                self._abandoned += 1
                rip.give_up(self.GAVE_UP)
        queued = {}
        stuck: dict[str, tuple[str, float]] = {}  # task -> what is wrong, for how long at least
        running = any(not t.queued and t.song_upload_seconds < self.HUNG_UPLOAD_SECONDS for t in tasks)
        for i, task in enumerate(tasks):
            if task.song_upload_seconds >= self.HUNG_UPLOAD_SECONDS:
                seconds = float(task.song_upload_seconds)
                stuck[task.id] = (f"has been uploading one song for {seconds:.0f}s", seconds - 10)
            elif task.queued:
                since, overtaken = self._queued_tasks.get(task.id, (now, False))
                overtaken = overtaken or self._abandoned > 0 or any(not t.queued for t in tasks[i + 1 :])
                queued[task.id] = (since, overtaken)
                # Waiting behind a big playlist is normal, as long as nothing sent later has started.
                limit = self.STUCK_OVERTAKEN_SECONDS if overtaken else float("inf") if running else self.STUCK_SECONDS
                if now - since >= limit:
                    stuck[task.id] = (f"has been waiting in its queue for {now - since:.0f}s", now - since)
        self._queued_tasks = queued
        if not any(task.queued for task in tasks) and tasks:
            self._abandoned = 0

        for task_id, (what, seconds) in stuck.items():
            if now - self._cancelled_tasks.get(task_id, -1e9) < self.STUCK_SECONDS:
                continue
            self._cancelled_tasks[task_id] = now
            self.logs.warn("worker", f"The lossless bot's task {task_id} {what}; cancelling it.")
            await self._send(self.harvester.client, bot_id, f"/cancel_{task_id}")
            # The bot answers the command that started the task, except when the task was only queued.
            # The board doesn't say which command that was, so it is the oldest song that is still
            # unanswered and was sent before the trouble began. A leftover task has none.
            await asyncio.sleep(self.CANCEL_REPLY_SECONDS)
            if self._abandoned and task_id not in self._confirmed_cancels:
                self._abandoned -= 1  # its song has already been asked for again
                continue
            waiting = [
                rip
                for rip, (sent, one_song) in self._waiting_rips.items()
                if one_song and not rip.audio_msgs and now - sent >= seconds
            ]
            if task_id not in self._confirmed_cancels and waiting:
                oldest = min(waiting, key=lambda rip: rip.root_msg_id)
                self._waiting_rips.pop(oldest)
                oldest.give_up(f"Task {task_id} has been successfully cancelled.")

    @property
    def _context(self) -> dict[str, Any] | None:
        return _request_context.get()

    @_context.setter
    def _context(self, value: dict[str, Any] | None) -> None:
        _request_context.set(value)

    @asynccontextmanager
    async def _command(
        self,
        chat_id: int,
        bot_id: int,
        text: str,
        *,
        expected_title: str = "",
        expected_item_id: str = "",
        is_link_lookup: bool = False,
    ) -> AsyncIterator[PendingInteraction]:
        """Send a command and follow the bot's answers to it."""
        client = self.harvester.client
        if client is None:
            raise ConnectionError("Telegram is not connected")
        context = self._context
        on_track = (
            (lambda mid: self.harvester.register_job_message(chat_id, mid, context)) if context else None
        )
        with PendingInteraction(
            client,
            chat_id,
            bot_id,
            0,
            on_track_msg=on_track,
            expected_title=expected_title,
            expected_item_id=expected_item_id,
            is_link_lookup=is_link_lookup,
        ) as inter:
            sent = await self._send(client, chat_id, text)
            await inter.bind(int(sent.id))
            yield inter

    async def _send(self, client: Any, chat_id: int, text: str) -> Any:
        """Send a command: playlists and albums at a steady pace, and nothing while Telegram blocks us."""
        if _priority(current_job.get() or {"priority": PRIORITY_LIVE}) >= PRIORITY_BULK:
            async with self._send_lock:
                await asyncio.sleep(max(0.0, self._next_bulk_send - time.monotonic()))
                self._next_bulk_send = time.monotonic() + self.BULK_SEND_GAP
        while True:
            while (left := self._send_blocked_until - time.monotonic()) > 0:
                await asyncio.sleep(left)
            try:
                return await client.send_message(chat_id, text)
            except FloodWaitError as exc:
                seconds = int(getattr(exc, "seconds", 0) or 0)
                self._send_blocked_until = max(self._send_blocked_until, time.monotonic() + seconds + 2)
                if seconds > self.config_mgr.config.max_flood_wait:
                    raise
                self.logs.warn("telegram", f"Telegram blocks sending for {seconds}s; all commands wait.")

    async def _judge_uploads(self, inter: PendingInteraction) -> tuple[bool, str]:
        """Hand the bot's files to the harvester. Lossy or Dolby Atmos files don't count as delivered."""
        job = current_job.get()
        delivered = _delivered.get()
        accepted = 0
        reason = "nothing was uploaded"
        for message in list(inter.audio_msgs):
            verdict, why = await self.harvester.ingest(message, job=job, job_ctx=self._context)
            if verdict == "rejected":
                reason = why
                continue
            if verdict == "ignored" and why != "already_seen":
                reason = why
                continue
            accepted += 1
            if delivered is not None:
                delivered.append(int(message.id))
        return accepted > 0, "" if accepted else reason

    async def _run_link_lookup(self, video_id: str) -> tuple[dict[str, Any], list[str], str]:
        bot_id = self._bot_id("lossless")
        self._context = None
        text = f"/altlinks https://music.youtube.com/watch?v={video_id}"

        def is_answer(message: Any) -> bool:
            return "platforms:" in extract_message_text(message).lower()

        async with self._command(bot_id, bot_id, text, is_link_lookup=True) as inter:
            deadline = time.monotonic() + self.LINK_LOOKUP_TIMEOUT
            while True:
                status, msg = await inter.wait_for_text_or_buttons(self.LINK_LOOKUP_RECHECK, is_answer)
                if status != "timeout":
                    break
                # Under load Telegram's notice of the answer can get lost, so look in the chat itself.
                async for m in self.harvester.client.iter_messages(bot_id, min_id=inter.root_msg_id, limit=30):
                    if int(m.sender_id or 0) == bot_id and is_link_lookup_text(extract_message_text(m)) and is_answer(m):
                        status, msg = "match", m  # newest first, so the last one is this command's own
                if status == "match" or time.monotonic() >= deadline:
                    break
            if status != "match":
                return {}, [], "no answer" if status == "timeout" else extract_message_text(msg)[:120]
            return parse_link_lookup(extract_message_text(msg)), extract_message_urls(msg), ""

    async def _pace_after_backup_send(self) -> None:
        """Give the backup bot a short rest after each delivery."""
        rest = self._backup_last_sent_at + self.BACKUP_POST_SEND_DELAY_SECONDS - time.monotonic()
        if self._backup_last_sent_at > 0.0 and rest > 0.0:
            await asyncio.sleep(rest)

    def _record_backup_download(self) -> None:
        self._backup_last_sent_at = time.monotonic()

    @staticmethod
    def _parse_rate_limit_reason(reason: str) -> int:
        try:
            return int(reason.split(":", 1)[1])
        except Exception:
            return 120

    @staticmethod
    def _extract_rate_limit_reason(message: Any, fallback_text: str = "") -> str | None:
        text = extract_message_text(message) if message is not None else fallback_text
        secs = parse_rate_limit_seconds(text or fallback_text)
        return f"rate_limit:{secs}" if secs is not None else None

    async def _run_backup_link(self, url: str) -> tuple[bool, str]:
        """Send an Apple link to the backup bot and choose 'ALAC Lossless' when it asks for the quality.

        The bot shows its menu while it is still busy with another song. So every song gets its menu at
        once, and only waits for its turn to press the button.
        """
        cfg = self.config_mgr.config
        bot_id = self._bot_id("backup")
        answer = ""

        def is_menu(message: Any) -> bool:
            labels = [label.lower() for row in extract_button_matrix(message) for label in row]
            return any(quality in label for label in labels for quality in ("alac", "lossless", "aac"))

        async with AsyncExitStack() as turn:
            for attempt in range(self.BACKUP_TRIES):
                async with self._command(
                    int(cfg.download_group_2_id), bot_id, f"/song {url}", expected_item_id=extract_url_item_id(url)
                ) as inter:
                    status, msg = await inter.wait_for_text_or_buttons(
                        cfg.step_timeout, is_menu, allow_audio_early=True
                    )
                    if status == "match":
                        button = pick_best_lossless_button(extract_button_matrix(msg))
                        if button is None:
                            await self._cancel_if_present(msg)
                            return False, "not available as lossless"
                        if attempt == 0:
                            await turn.enter_async_context(self._backup_slot.slot())
                        await self._pace_after_backup_send()
                        answer = (await self._press(msg, button[0], button[1]) or "").strip()
                        if any(sign in answer.lower() for sign in ("already have a download", "expired")):
                            # Someone uses the bot by hand, or it hasn't finished the previous song yet.
                            await asyncio.sleep(self.BACKUP_REFUSED_SECONDS)
                            continue
                        ok, _, err = await inter.wait_for_audio(
                            timeout=min(cfg.download_timeout, self.BACKUP_LINK_TIMEOUT)
                        )
                        if not ok:
                            return False, self._extract_rate_limit_reason(None, err) or err[-180:]
                        status = "audio"
                    if status == "audio":
                        self._record_backup_download()
                        return await self._judge_uploads(inter)
                    last = msg or inter.latest_msg
                    text = " ".join(extract_message_text(last).split()) if last else ""
                    if status == "timeout" and not text:
                        text = self.NO_REACTION
                    return False, self._extract_rate_limit_reason(None, text) or text[-180:] or status
        return False, f"bot is busy ({answer})"

    async def _run_backup(
        self,
        query: str,
        title: str,
        artists: str,
        duration: int,
    ) -> tuple[bool, str]:
        cfg = self.config_mgr.config
        chat_id = cfg.download_group_2_id
        bot_id = self.harvester.bot_id_by_kind.get("backup")
        if chat_id is None or bot_id is None:
            return False, "backup not configured"

        provider_label = "Apple Music"

        async with self._command(chat_id, bot_id, f"/song {query}") as inter:
            # Step 1: Wait for platform selector containing Apple Music.
            status, msg = await inter.wait_for_text_or_buttons(
                cfg.step_timeout,
                lambda m: find_apple_button(extract_button_matrix(m)) is not None,
            )
            if status != "match":
                rl = self._extract_rate_limit_reason(msg or inter.latest_msg)
                if rl:
                    return False, rl
                await self._cancel_if_present(msg or inter.latest_msg)
                return False, f"no {provider_label} button ({status})"

            prov_btn = find_apple_button(extract_button_matrix(msg))
            if prov_btn is None:
                return False, f"missing {provider_label} button"
            if not await self._safe_click(msg, prov_btn[0], prov_btn[1]):
                return False, f"failed clicking {provider_label}"

            # Step 2: Wait for search results buttons (distinct from platform picker).
            def _is_results_menu(m: Any) -> bool:
                btns = extract_button_matrix(m)
                if not btns:
                    return False
                if is_backup_platform_picker(btns) and pick_best_lossless_button(btns) is None:
                    return False
                return True

            status, res_msg = await inter.wait_for_text_or_buttons(
                cfg.step_timeout, _is_results_menu
            )
            if status != "match":
                rl = self._extract_rate_limit_reason(res_msg or inter.latest_msg)
                if rl:
                    return False, rl
                await self._cancel_if_present(res_msg or inter.latest_msg)
                return False, f"no {provider_label} results ({status})"

            res_btns = extract_button_matrix(res_msg)
            quality_btn = pick_best_lossless_button(res_btns)
            qual_msg = res_msg

            if quality_btn is None:
                min_trust = self.MIN_TRUST_SCORE
                best = pick_best_backup_result(
                    res_btns, title, artists, duration, min_score=min_trust
                )
                if best is None:
                    self.logs.warn(
                        "worker",
                        f"The backup bot ({provider_label}) had no result with trust score >= {min_trust:.0f}% "
                        f"for '{query}'; clicking Cancel",
                    )
                    await self._cancel_if_present(res_msg)
                    return False, f"trust score < {min_trust:.0f}% or no match on {provider_label}"
                self.logs.info(
                    "worker",
                    f"Selected the backup bot's ({provider_label}) result: {best[2]} (score {best[3]:.1f})",
                )
                if not await self._safe_click(res_msg, best[0], best[1]):
                    await self._cancel_if_present(res_msg)
                    return False, "failed clicking result button"

                # Step 3: Wait for quality selection buttons (lossless ALAC/FLAC or lossy-only).
                def _is_quality_menu(m: Any) -> bool:
                    btns = extract_button_matrix(m)
                    if not btns or is_backup_platform_picker(btns):
                        return False
                    flat_list = [t.strip() for row in btns for t in row if t.strip()]
                    if any(t[0].isdigit() and ". " in t[:5] for t in flat_list):
                        return False
                    flat = " ".join(t.lower() for t in flat_list)
                    return any(
                        k in flat
                        for k in ("alac", "flac", "lossless", "aac", "mp3", "kbps", "khz", "atmos")
                    )

                status, qual_msg = await inter.wait_for_text_or_buttons(
                    cfg.step_timeout, _is_quality_menu, allow_audio_early=True
                )
                if status == "audio":
                    self._record_backup_download()
                    return await self._judge_uploads(inter)
                if status != "match":
                    rl = self._extract_rate_limit_reason(qual_msg or inter.latest_msg)
                    if rl:
                        return False, rl
                    await self._cancel_if_present(qual_msg or inter.latest_msg)
                    return False, f"no quality menu ({status})"

                quality_btn = pick_best_lossless_button(extract_button_matrix(qual_msg))

            if quality_btn is None:
                self.logs.info(
                    "worker",
                    f"The backup bot ({provider_label}) offered only lossy formats for '{query}'; clicking Cancel",
                )
                await self._cancel_if_present(qual_msg)
                return False, "only lossy formats offered"

            if not await self._safe_click(qual_msg, quality_btn[0], quality_btn[1]):
                await self._cancel_if_present(qual_msg)
                return False, "failed clicking lossless quality"

            # Step 4: Wait until the audio file is posted.
            ok, _, err = await inter.wait_for_audio(timeout=cfg.download_timeout)
            if ok:
                self._record_backup_download()
                return await self._judge_uploads(inter)
            rl = self._extract_rate_limit_reason(inter.latest_msg, fallback_text=err)
            if rl:
                return False, rl
            return False, err

    async def _run_alac_search(
        self,
        query: str,
        title: str,
        artists: str,
        duration: int,
    ) -> tuple[bool, str]:
        cfg = self.config_mgr.config
        bot_id = self.harvester.bot_id_by_kind.get("alac")
        if bot_id is None:
            return False, "alac bot not configured"

        async with self._command(bot_id, bot_id, f"/search {query}", expected_title=title) as inter:
            # Step 1: Wait for search results message with buttons.
            status, res_msg = await inter.wait_for_text_or_buttons(
                cfg.step_timeout,
                lambda m: bool(extract_button_matrix(m)),
            )
            if status != "match":
                rl = self._extract_rate_limit_reason(res_msg or inter.latest_msg)
                if rl:
                    return False, rl
                await self._cancel_if_present(res_msg or inter.latest_msg)
                return False, f"no Apple Music bot search results ({status})"

            # Step 2: Switch to the Tracks tab if needed.
            tracks_tab = find_tracks_tab_button(extract_button_matrix(res_msg))
            if tracks_tab is not None:
                if await self._safe_click(res_msg, tracks_tab[0], tracks_tab[1]):
                    t_status, t_msg = await inter.wait_for_text_or_buttons(
                        cfg.step_timeout,
                        lambda m: bool(extract_button_matrix(m))
                        and find_tracks_tab_button(extract_button_matrix(m)) is None,
                    )
                    if t_status == "match" and t_msg is not None:
                        res_msg = t_msg

            # Step 3: Pick best matching track and click its Download button.
            res_text = extract_message_text(res_msg)
            min_trust = self.MIN_TRUST_SCORE
            best = pick_best_alac_result(
                res_text,
                extract_button_matrix(res_msg),
                title,
                artists,
                duration,
                min_score=min_trust,
            )
            if best is None:
                self.logs.warn(
                    "worker",
                    f"The Apple Music bot had no result with trust score >= {min_trust:.0f}% "
                    f"for '{query}'; clicking Cancel",
                )
                await self._cancel_if_present(res_msg)
                return False, f"trust score < {min_trust:.0f}% or no match on the Apple Music bot"

            self.logs.info("worker", f"Selected Apple Music bot track: {best[2]} (score {best[3]:.1f})")
            if not await self._safe_click(res_msg, best[0], best[1]):
                await self._cancel_if_present(res_msg)
                return False, "failed clicking Download on the Apple Music bot"

            # Step 4: Within the 30s upload-mode window, click 'Telegram (unZip)'.
            m_status, mode_msg = await inter.wait_for_text_or_buttons(
                cfg.alac_mode_timeout,
                lambda m: find_tg_unzip_button(extract_button_matrix(m)) is not None,
                allow_audio_early=True,
            )
            if m_status == "audio":
                return await self._judge_uploads(inter)
            if m_status == "match" and mode_msg is not None:
                unzip_btn = find_tg_unzip_button(extract_button_matrix(mode_msg))
                if unzip_btn is not None:
                    await self._safe_click(mode_msg, unzip_btn[0], unzip_btn[1])
            elif m_status == "error":
                rl = self._extract_rate_limit_reason(mode_msg or inter.latest_msg)
                if rl:
                    return False, rl
                return False, "bot error before upload mode selection"

            # Step 5: Wait for uploaded audio file.
            ok, _, err = await inter.wait_for_audio(timeout=cfg.download_timeout)
            if not ok:
                rl = self._extract_rate_limit_reason(inter.latest_msg, fallback_text=err)
                return False, rl or err
            return await self._judge_uploads(inter)

    async def _run_alac_album_search(
        self, query: str, album_title: str, artists: str
    ) -> tuple[bool, str]:
        cfg = self.config_mgr.config
        bot_id = self.harvester.bot_id_by_kind.get("alac")
        if bot_id is None:
            return False, "alac bot not configured"

        async with self._command(bot_id, bot_id, f"/search {query}", expected_title=album_title) as inter:
            # Step 1: Wait for search results message with buttons.
            status, res_msg = await inter.wait_for_text_or_buttons(
                cfg.step_timeout,
                lambda m: bool(extract_button_matrix(m)),
            )
            if status != "match":
                await self._cancel_if_present(res_msg or inter.latest_msg)
                return False, f"no Apple Music bot album search results ({status})"

            # Step 2: Switch to the 'Albums' tab if present and not already active.
            albums_tab = find_albums_tab_button(extract_button_matrix(res_msg))
            if albums_tab is not None:
                if await self._safe_click(res_msg, albums_tab[0], albums_tab[1]):
                    a_status, a_msg = await inter.wait_for_text_or_buttons(
                        cfg.step_timeout,
                        lambda m: bool(extract_button_matrix(m))
                        and find_albums_tab_button(extract_button_matrix(m)) is None,
                    )
                    if a_status == "match" and a_msg is not None:
                        res_msg = a_msg

            # Step 3: Pick best matching Album entry (>= 80% confidence).
            res_text = extract_message_text(res_msg)
            min_conf = self.MIN_ALBUM_SEARCH_SCORE
            best = pick_best_alac_album_result(
                res_text,
                extract_button_matrix(res_msg),
                album_title,
                artists,
                min_score=min_conf,
            )
            if best is None:
                self.logs.warn(
                    "worker",
                    f"The Apple Music bot /search had no album with confidence >= {min_conf:.0f}% "
                    f"for '{album_title}'; clicking Cancel",
                )
                await self._cancel_if_present(res_msg)
                return False, f"confidence score < {min_conf:.0f}% on Apple Music bot /search"

            self.logs.info("worker", f"Selected Apple Music bot album: {best[2]} (score {best[3]:.1f})")
            if not await self._safe_click(res_msg, best[0], best[1]):
                await self._cancel_if_present(res_msg)
                return False, "failed clicking Download on Apple Music bot album"

            # Step 4: Within the 30s upload-mode window, click 'Telegram (unZip)'.
            m_status, mode_msg = await inter.wait_for_text_or_buttons(
                cfg.alac_mode_timeout,
                lambda m: find_tg_unzip_button(extract_button_matrix(m)) is not None,
                allow_audio_early=True,
            )
            if m_status == "audio":
                ok, count, err = await inter.wait_for_audio(
                    timeout=cfg.download_timeout,
                    is_album=True,
                    album_idle_timeout=cfg.album_idle_timeout,
                    initial_count=1,
                )
                if ok:
                    self.logs.info("worker", f"The Apple Music bot uploaded {count} album track(s) for '{album_title}'")
                return await self._judge_uploads(inter) if ok else (False, err)
            if m_status == "match" and mode_msg is not None:
                unzip_btn = find_tg_unzip_button(extract_button_matrix(mode_msg))
                if unzip_btn is not None:
                    if not await self._safe_click(mode_msg, unzip_btn[0], unzip_btn[1]):
                        await self._cancel_if_present(mode_msg)
                        return False, "failed clicking Telegram (unZip)"
            elif m_status == "error":
                return False, "bot error before upload mode selection"
            else:
                await self._cancel_if_present(mode_msg or inter.latest_msg)
                return False, f"no Telegram (unZip) prompt ({m_status})"

            # Step 5: Wait for the full album batch to finish uploading.
            ok, count, err = await inter.wait_for_audio(
                timeout=cfg.download_timeout,
                is_album=True,
                album_idle_timeout=cfg.album_idle_timeout,
            )
            if ok:
                self.logs.info("worker", f"The Apple Music bot uploaded {count} album track(s) for '{album_title}'")
            return await self._judge_uploads(inter) if ok else (False, err)

