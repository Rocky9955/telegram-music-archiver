"""Downloads songs the owner is likely to play next, while nothing else needs the bots.

Every song in the ListenBrainz history has a YouTube Music "radio": about 50 songs that go well with
it, and the same kind of list BitChord's autoplay uses. Songs that turn up in many of these lists come
first. When the history has been used up, the songs found so far lead to further ones, so the list never
ends. Nothing here is ever waited for, so every other request goes ahead of it.

Single songs are fetched at night, whole albums (see albums.py) all day long. Songs that an album lacks don't
wait for the night. The owner can start and stop it
at any time: a stop is for everything and lasts until midnight, when the schedule takes over again. Single songs
can be had by day too, by hand; that lasts until the next morning.
"""
from __future__ import annotations

import asyncio
import json
import time
import urllib.parse
from collections import Counter
from typing import Any

import netutil
from albums import AlbumPicks
from config import ConfigManager
from db import PRIORITY_DISCOVERY, Database
from harvester import LogBuffer
from parser import clean_text, extract_version_tag, has_foreign_script, make_dedupe_key, normalize_artist, normalize_title
from song_names import SongName
from url_resolver import SearchUnavailable, TrackUrlResolver

IST = 19800  # India is 5:30 hours ahead of UTC all year
NIGHT_STARTS, NIGHT_ENDS = 0, 8  # hours in India
# When each bot gets single songs. The backup bot has no daily limit, so it works longest. Nobody takes its
# turns while it is switched off or down: hundreds of links a night got the owner limited at another bot.
SONG_HOURS = {"backup": (0, 8), "lossless": (4, 8), "alac": (4, 8)}
LISTENS_URL = "https://api.listenbrainz.org/1/user/{user}/listens?count={count}"


class HistoryError(Exception):
    """The listening history can't be read. The text is shown on the dashboard."""


class Discovery:
    STEP_SECONDS = 5.0
    REST_SECONDS = 30.0
    HISTORY_SECONDS = 900.0
    RETRY_SECONDS = 300.0
    # YouTube Music refuses everything, live songs' name lookups included, after too many requests. One
    # radio a minute is already ten times what 100 songs an hour need.
    RADIO_GAP = 60.0
    RADIO_RETRY = 60.0  # doubles with every failure in a row
    RADIO_RETRY_MAX = 3600.0
    LIST_LOW = 1000  # look beyond the history when fewer songs than this are left
    COUNT_SECONDS = 60.0  # the list gets long, so it isn't counted at every step
    MAX_ACTIVE = 2  # songs one bot is downloading at the same time
    MAX_PER_BOT = 120  # songs an hour
    MAX_ASKED = 30  # including those that wait to be tried again
    MAX_COPIES_WAITING = 10
    MAX_SONG_SECONDS = 900
    PLAYED_VOTES = 1000  # a song from the history that isn't in the Archive goes first
    KEEP_FINISHED = 100

    def __init__(
        self,
        config_mgr: ConfigManager,
        db: Database,
        worker: Any,
        resolver: TrackUrlResolver,
        logs: LogBuffer,
        wake_event: asyncio.Event,
    ) -> None:
        self.config_mgr = config_mgr
        self.db = db
        self.worker = worker
        self.resolver = resolver
        self.logs = logs
        self.wake_event = wake_event
        self.albums = AlbumPicks(config_mgr, db, worker, resolver, logs, wake_event, lambda: self._now())
        self._task: asyncio.Task[None] | None = None
        self._changed = asyncio.Event()
        self._next_history = 0.0
        self._next_radio = 0.0
        self._radio_failures = 0
        self._next_song: dict[str, float] = {}  # bot -> when its next turn is
        self._stood_in = ""  # the last bot that stood in for the backup bot
        self._next_count = 0.0
        self._state = "reading"
        self._problem = ""
        self._counts: dict[str, int] = {}

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop(), name="discovery")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    def settings_changed(self) -> None:
        self._next_history = self._next_count = 0.0
        self._problem = ""
        self._changed.set()

    # ── When it runs ──────────────────────────────────────────────────────────

    def _now(self) -> int:
        return int(time.time())

    def _next(self, hour: int) -> int:
        """The next time it is this hour in India."""
        now = self._now()
        today = (now + IST) // 86400 * 86400 - IST + hour * 3600
        return today if today > now else today + 86400

    def _pressed(self) -> str:
        """The button that was pressed last, "run" or "stop", while it still counts."""
        cfg = self.config_mgr.config
        return cfg.discovery_manual if self._now() < cfg.discovery_manual_until else ""

    def is_on(self) -> bool:
        cfg = self.config_mgr.config
        if not cfg.discovery_user or self._pressed() == "stop":
            return False
        return bool(self.turns()) or cfg.discovery_enabled and self.albums.per_day() > 0

    def turns(self) -> list[str]:
        """The bots that get single songs at this hour."""
        cfg = self.config_mgr.config
        if not cfg.discovery_user or self._pressed() == "stop":
            return []
        if self._pressed() == "run":
            return list(SONG_HOURS)
        hour = (self._now() + IST) // 3600 % 24
        return [bot for bot, (start, end) in SONG_HOURS.items() if cfg.discovery_enabled and start <= hour < end]

    def _bots_now(self) -> list[str]:
        """Those of them that are there at all."""
        there = self.worker.pick_bots()
        return [bot for bot in self.turns() if bot in there]

    def start_now(self, songs: bool = False) -> None:
        """After a stop the schedule goes on. With ``songs``, or without a schedule, all bots get single songs at once."""
        cfg = self.config_mgr.config
        if not cfg.discovery_user:
            raise ValueError("Enter your ListenBrainz user name in Settings first.")
        if not songs and self._pressed() == "stop" and cfg.discovery_enabled and self.albums.per_day() > 0:
            self.config_mgr.update(discovery_manual="", discovery_manual_until=0)
            self._state = "running" if self.turns() else "albums"
            self.logs.info("discovery", "Started again by hand.")
            self._changed.set()
            return
        self.config_mgr.update(discovery_manual="run", discovery_manual_until=self._next(NIGHT_ENDS))
        self._state = "running"
        self.logs.info("discovery", "Started by hand; single songs until the morning.")
        self._changed.set()

    def stop_now(self) -> None:
        self.config_mgr.update(discovery_manual="stop", discovery_manual_until=self._next(NIGHT_STARTS))
        self.logs.info("discovery", "Stopped by hand until the next night.")
        self._changed.set()

    def status(self) -> dict[str, Any]:
        """``state`` is off, reading, yielding (others go first), empty, running or albums (no single songs now)."""
        cfg = self.config_mgr.config
        return {
            "ready": bool(cfg.discovery_user),
            "nightly": cfg.discovery_enabled,
            "state": self._state if self.is_on() else "off",
            "problem": self._problem if cfg.discovery_user else "",
            "songs": bool(self._bots_now()),
            "albums": self.albums.status(),
            **self._counts,
        }

    async def _loop(self) -> None:
        while True:
            wait = self.STEP_SECONDS
            try:
                if self.is_on():
                    await self.step()
                elif self.config_mgr.config.discovery_user:
                    await self.rest()
                    wait = self.REST_SECONDS
                else:
                    wait = 3600.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logs.error("discovery", f"Discovery stopped for {self.RETRY_SECONDS:.0f}s: {exc!r}")
                wait = self.RETRY_SECONDS
            try:
                await asyncio.wait_for(self._changed.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass
            self._changed.clear()

    async def rest(self) -> None:
        """While it is off: finish what is being downloaded, and keep an eye on what the owner plays."""
        await self._settle()
        await self._take_back_songs(all_songs=True)
        await self.albums.take_back()
        now = time.monotonic()
        if now >= self._next_history and self.config_mgr.config.discovery_enabled:
            await self._read_history()
        if now >= self._next_count:
            await self._count()

    async def _take_back_songs(self, all_songs: bool = False) -> None:
        """Songs no bot has started on yet go back on the list, but those an album lacks only with ``all_songs``."""
        cur = await self.db.conn.execute(
            "SELECT s.key, s.job_id FROM discovery_songs s JOIN queue_jobs j ON j.id=s.job_id "
            "WHERE s.state='asked' AND j.status='pending' AND j.priority>=? AND s.soon<=?",
            (PRIORITY_DISCOVERY, int(all_songs)),
        )
        for song in await cur.fetchall():
            if await self.db.delete_job(song["job_id"]):
                await self._mark(song["key"], "new")

    async def step(self) -> None:
        """One round: note what has arrived, learn more about the owner's taste, ask for an album or a song."""
        active, asked = await self._settle()
        now = time.monotonic()
        if now >= self._next_history:
            await self._read_history()
        if now >= self._next_radio and not self.worker.is_busy():
            await self._read_radio()
        if now >= self._next_count:
            await self._count()
        await self.albums.step()
        turns = self._bots_now()
        backup = "backup" in self.worker.pick_bots() and not self.worker.backup_status()["resting"]
        if turns == ["backup"] and not backup:
            turns = []
        only_soon = not turns
        if only_soon:
            await self._take_back_songs()
            self._state = "albums"
            cur = await self.db.conn.execute("SELECT 1 FROM discovery_songs WHERE state='new' AND soon=1 LIMIT 1")
            if await cur.fetchone() is None:
                return
            turns = ["soon"]
        due = [t for t in turns if now >= self._next_song.get(t, 0.0)]
        if not due:
            return
        spare = self.worker.spare_bots()
        if (
            asked >= self.MAX_ASKED
            or not spare
            or await self.db.requested_work_due()
            or (await self.db.copy_counts())["pending"] >= self.MAX_COPIES_WAITING
        ):
            self._state = "albums" if only_soon else "yielding"
            return
        gap = 3600.0 / min(self.MAX_PER_BOT, max(1, self.config_mgr.config.discovery_per_hour) / len(turns))
        free = [bot for bot in spare if active[bot] < self.MAX_ACTIVE]
        for turn in due:
            # One that has trouble simply misses its turns. The others don't get more for that.
            bot = turn
            if turn == "soon":  # at any hour: from the backup bot, or without it from the other two in turn
                bot = "backup" if backup else self._stand_in(free)
            if bot not in free:
                continue
            if not await self._ask_next(bot, only_soon):
                if only_soon:
                    return
                if not sum(active.values()):
                    self._state = "reading" if await self._next_seed() else "empty"
                return
            # A turn that came a few seconds late doesn't delay the next one.
            self._next_song[turn] = max(self._next_song.get(turn, now), now - gap / 4) + gap
            self._state = "albums" if only_soon else "running"

    def _stand_in(self, free: list[str]) -> str:
        others = [bot for bot in ("lossless", "alac") if bot in free]
        if len(others) > 1 and self._stood_in in others:
            others.remove(self._stood_in)
        self._stood_in = others[0] if others else self._stood_in
        return others[0] if others else ""

    # ── Learning what the owner likes ─────────────────────────────────────────

    async def _read_history(self) -> None:
        user = self.config_mgr.config.discovery_user
        first_time = await self.db.get_meta("discovery_user") != user
        self._next_history = time.monotonic() + self.HISTORY_SECONDS
        try:
            listens = await netutil.run_blocking(self._fetch_listens, user, 1000 if first_time else 100)
        except Exception as exc:
            self._next_history = time.monotonic() + self.RETRY_SECONDS
            self._problem = str(exc) if isinstance(exc, HistoryError) else "ListenBrainz can't be reached"
            self.logs.warn("discovery", f"Couldn't read the listening history: {exc}")
            return
        self._problem = ""
        if first_time:  # another person's taste says nothing about this one's
            await self.db.conn.execute("DELETE FROM discovery_seeds")
            await self.db.conn.execute("DELETE FROM discovery_songs WHERE state='new'")
        for title, artists, duration, played_at in listens:
            key = make_dedupe_key(title, artists)
            await self.db.conn.execute(
                "INSERT INTO discovery_seeds(key, title, artists, duration, played_at) VALUES(?, ?, ?, ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET played_at=MAX(played_at, excluded.played_at)",
                (key, title, artists, duration, played_at),
            )
            await self.db.conn.execute(
                "UPDATE discovery_songs SET played=1 WHERE key=? AND state='saved' AND saved_at<?", (key, played_at)
            )
        # The queue's history is for songs someone asked for, so only the latest of these stay in it.
        await self.db.conn.execute(
            "DELETE FROM queue_jobs WHERE source='discovery' AND status IN ('done', 'skipped', 'cancelled') "
            "AND id NOT IN (SELECT id FROM queue_jobs WHERE source='discovery' ORDER BY id DESC LIMIT ?)",
            (self.KEEP_FINISHED,),
        )
        await self.db.set_meta("discovery_user", user)
        if first_time:
            self.logs.info("discovery", f"Read {len(listens)} plays from ListenBrainz.")

    @staticmethod
    def _fetch_listens(user: str, count: int) -> list[tuple[str, str, int, int]]:
        """Runs in its own thread: a long history is close to a megabyte of JSON."""
        url = LISTENS_URL.format(user=urllib.parse.quote(user, safe=""), count=count)
        status, _, raw = netutil.fetch("GET", url, {"User-Agent": "BitChordArchiver/1.0"}, None, 20.0)
        if status == 404:
            raise HistoryError("ListenBrainz doesn't know this user name")
        if status != 200:
            raise HistoryError(f"ListenBrainz answered with an error ({status})")
        found = []
        for listen in json.loads(raw)["payload"]["listens"]:
            track = listen.get("track_metadata") or {}
            title, artists = clean_text(track.get("track_name")), clean_text(track.get("artist_name"))
            if title:
                length = (track.get("additional_info") or {}).get("duration_ms")
                duration = round(length / 1000) if isinstance(length, (int, float)) else 0
                found.append((title, artists, duration, int(listen.get("listened_at") or 0)))
        return found

    async def _next_seed(self) -> dict[str, Any] | None:
        """The song whose radio is read next: the latest played, then those already found, nearest first."""
        cur = await self.db.conn.execute(
            "SELECT key, title, artists, duration, played_at AS heard_at, 0 AS distance, '' AS video_id "
            "FROM discovery_seeds WHERE read=0 ORDER BY failed, played_at DESC LIMIT 1"
        )
        seed = await cur.fetchone()
        if seed is None and self._counts.get("new", 0) < self.LIST_LOW:
            # The whole history is read, so the search moves on from the songs it led to. This never ends.
            cur = await self.db.conn.execute(
                "SELECT key, title, artists, duration, heard_at, distance, video_id FROM discovery_songs "
                "WHERE read=0 AND state!='new' ORDER BY failed, distance, votes DESC, heard_at DESC LIMIT 1"
            )
            seed = await cur.fetchone()
        return dict(seed) if seed is not None else None

    async def _read_radio(self) -> None:
        """Vote for the songs that go well with one song."""
        seed = await self._next_seed()
        if seed is None:
            return
        self._next_radio = time.monotonic() + self.RADIO_GAP
        table = "discovery_songs" if seed["video_id"] else "discovery_seeds"
        try:
            votes = await self._similar(seed)
        except SearchUnavailable as exc:
            # The others go first now, so a song that never works can't hold them up.
            self.logs.warn("discovery", f"YouTube Music didn't answer: {exc}")
            self._next_radio = time.monotonic() + min(self.RADIO_RETRY_MAX, self.RADIO_RETRY * 2**min(self._radio_failures, 10))
            self._radio_failures += 1
            await self.db.conn.execute(f"UPDATE {table} SET failed=failed+1 WHERE key=?", (seed["key"],))
            await self.db.commit()
            return
        self._radio_failures = 0
        for song, count in votes:
            if song.duration <= self.MAX_SONG_SECONDS:
                await self.db.conn.execute(
                    "INSERT INTO discovery_songs(key, video_id, title, artists, duration, distance, votes, heard_at) "
                    "VALUES(?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(key) DO UPDATE SET votes=votes+excluded.votes, "
                    "distance=MIN(distance, excluded.distance), heard_at=MAX(heard_at, excluded.heard_at)",
                    (
                        make_dedupe_key(song.title, song.artist), song.video_id, song.title, song.artist,
                        song.duration, seed["distance"] + 1, count, seed["heard_at"],
                    ),
                )
        await self.db.conn.execute(f"UPDATE {table} SET read=1 WHERE key=?", (seed["key"],))
        await self.db.commit()

    async def _similar(self, seed: dict[str, Any]) -> list[tuple[SongName, int]]:
        """Songs with their votes. Raises SearchUnavailable when YouTube Music gives no answer."""
        if self.resolver.names_paused():
            raise SearchUnavailable("it refused an earlier request")
        if seed["video_id"]:
            return [(s, 1) for s in await self.resolver.similar_songs(seed["video_id"])]
        failed = self.resolver.names_failed
        song = await self.resolver.find_song_name(seed["title"], seed["artists"], seed["duration"])
        if self.resolver.names_failed != failed:
            raise SearchUnavailable("no answer to a search")
        if song is None or not song.video_id:
            return []
        similar = await self.resolver.similar_songs(song.video_id)
        return [(song, self.PLAYED_VOTES), *((s, 1) for s in similar)]

    # ── Downloading ───────────────────────────────────────────────────────────

    async def _ask_next(self, bot: str, only_soon: bool = False) -> bool:
        """Have ``bot`` get the most promising song the Archive doesn't have. False when there is none left.

        Those an album lacks go first, and are the only ones with ``only_soon``.
        """
        while True:
            songs = await self.db.conn.fetch(
                "SELECT * FROM discovery_songs WHERE state='new' AND soon=1 LIMIT 20"
            ) or not only_soon and await self.db.conn.fetch(
                "SELECT * FROM discovery_songs WHERE state='new' ORDER BY distance, votes DESC, heard_at DESC LIMIT 20"
            )
            if not songs:
                return False
            # Apple's search needs several tries for a title in another script, and it allows few.
            easy = (s for s in songs if bot == "lossless" or not has_foreign_script(s["title"]))
            song = next(easy, songs[0])
            status, job_id = await self.db.enqueue_job(
                kind="song",
                query=f"{song['title']} {song['artists']}".strip(),
                title=song["title"],
                artists=song["artists"],
                duration=song["duration"],
                dedupe_key=song["key"],
                source="discovery",
                norm_title=normalize_title(song["title"]),
                norm_artist=normalize_artist(song["artists"]),
                version_tag=extract_version_tag(song["title"]),
                media_id=song["video_id"],
                store=bot,
            )
            queued = status == "queued"
            await self._mark(song["key"], "asked" if queued else "have", int(job_id or 0) if queued else 0)
            if queued:
                self.wake_event.set()
                return True

    async def _mark(self, key: str, state: str, job_id: int = 0) -> None:
        await self.db.conn.execute(
            "UPDATE discovery_songs SET state=?, job_id=?, saved_at=? WHERE key=?",
            (state, job_id, int(time.time()) if state == "saved" else 0, key),
        )
        await self.db.commit()

    async def _settle(self) -> tuple[Counter[str], int]:
        """Note how the songs asked for turned out. Returns how many each bot is busy with, and all that aren't over."""
        cur = await self.db.conn.execute(
            "SELECT s.*, j.status, j.store, j.next_try_at > strftime('%Y-%m-%dT%H:%M:%S', 'now') AS paused "
            "FROM discovery_songs s LEFT JOIN queue_jobs j ON j.id=s.job_id WHERE s.state='asked'"
        )
        active: Counter[str] = Counter()
        asked = 0
        for song in await cur.fetchall():
            status = song["status"]
            if status in ("pending", "processing", "archiving", "waiting"):
                asked += 1
                active[song["store"]] += not (status == "pending" and song["paused"])
                continue
            state = {"done": "saved", "partial": "saved", "skipped": "have"}.get(status, "missing")
            if status is None and await self.db.find_archived(song["title"], song["artists"], song["duration"]):
                state = "saved"  # the finished list was cleared before we looked
            await self._mark(song["key"], state)
        return active, asked

    async def _count(self) -> None:
        self._next_count = time.monotonic() + self.COUNT_SECONDS
        # Each of these is answered by an index alone, without a look at the songs themselves.
        found = dict(map(tuple, await self.db.conn.read_aside("SELECT state, COUNT(*) FROM discovery_songs GROUP BY state")))
        (played,), = await self.db.conn.read_aside(
            "SELECT COUNT(*) FROM discovery_songs WHERE state='saved' AND played=1"
        )
        self._counts = {state: int(found.get(state, 0)) for state in ("new", "saved", "have", "missing")}
        self._counts["played"] = int(played)
