"""Today's "Picked for you" playlist: songs Discovery saved that the owner hasn't played yet.

A new list is made every morning, when Discovery's night is over. BitChord asks for it and keeps it as a
playlist. Songs from it that get played end up in the listening history, so they shape the next lists.
"""
from __future__ import annotations

import asyncio
import json
import random
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any

from config import ConfigManager
from db import Database
from harvester import LogBuffer
from parser import limit_artists_for_query, normalize_artist
from url_resolver import SearchUnavailable, TrackUrlResolver

INDIA = timezone(timedelta(hours=5, minutes=30))


class Picks:
    HOUR = 8  # in India
    SIZE = 120
    SPARE = 15  # some may have left YouTube Music since
    PER_ARTIST = 2
    REST_DAYS = 14  # before a song that was shown and not played is shown again
    POOL = 2000
    CHECK_SECONDS = 60.0
    COVER_TRIES = 5

    def __init__(self, config_mgr: ConfigManager, db: Database, resolver: TrackUrlResolver, logs: LogBuffer) -> None:
        self.config_mgr = config_mgr
        self.db = db
        self.resolver = resolver
        self.logs = logs
        self._task: asyncio.Task[None] | None = None
        self._list: dict[str, Any] | None = None  # {"day": ..., "songs": [...]}, as saved in the database
        self._tries = 0

    def start(self) -> None:
        self._list = None
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop(), name="picks")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    def _now(self) -> datetime:
        return datetime.now(INDIA)

    def _day(self) -> str:
        """The day whose list is the current one: a new day begins at 8 in the morning."""
        return (self._now() - timedelta(hours=self.HOUR)).date().isoformat()

    async def _loop(self) -> None:
        while True:
            try:
                if self.config_mgr.config.discovery_user and (await self._current())["day"] != self._day():
                    await self.make()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logs.error("discovery", f"Today's playlist couldn't be made: {exc!r}")
            await asyncio.sleep(self.CHECK_SECONDS)

    async def _current(self) -> dict[str, Any]:
        if self._list is None:
            try:
                self._list = dict(json.loads(await self.db.get_meta("picks") or "{}"))
            except ValueError:
                self._list = {}
            self._list.setdefault("day", "")
            self._list.setdefault("songs", [])
        return self._list

    # ── Choosing ──────────────────────────────────────────────────────────────

    async def _pool(self, state: str, shown_before: int) -> list[dict[str, Any]]:
        """Songs in the Archive that were never played, best first."""
        return [dict(r) for r in await self.db.conn.read_aside(
            "SELECT s.key, s.video_id, m.msg_id, s.artists, s.distance, s.votes, s.heard_at FROM discovery_songs s "
            "JOIN media_mappings m ON m.media_id=s.video_id AND m.msg_id>0 "
            "WHERE s.state=? AND s.played=0 AND s.shown_at<=? AND s.key NOT IN (SELECT key FROM discovery_seeds) "
            "ORDER BY s.distance, s.votes DESC, s.heard_at DESC LIMIT ?",
            (state, shown_before, self.POOL),
        )]

    async def _choose(self) -> list[dict[str, Any]]:
        now = int(time.time())
        rested = now - self.REST_DAYS * 86400

        def rank(song: dict[str, Any]) -> tuple[int, int]:
            # What goes well with this week's music counts as much as being on two more lists.
            days = (now - song["heard_at"]) / 86400
            return song["distance"], -(song["votes"] + (2 if days < 3 else 1 if days < 14 else 0))

        chosen: list[dict[str, Any]] = []
        by_artist: Counter[str] = Counter()
        wanted = self.SIZE + self.SPARE
        # Songs that are new here come first. Older ones, some shown lately, and at last more songs by the
        # same artists only fill up a short list.
        order = [("saved", rested), ("have", rested), ("saved", now), ("have", now)]
        for most, (state, before) in [(most, step) for most in (self.PER_ARTIST, wanted) for step in order]:
            if len(chosen) >= wanted:
                break
            have = {s["msg_id"] for s in chosen}
            for song in sorted(await self._pool(state, before), key=rank):
                artist = normalize_artist(limit_artists_for_query(song["artists"], 1))
                if len(chosen) < wanted and song["msg_id"] not in have and by_artist[artist] < most:
                    have.add(song["msg_id"])
                    by_artist[artist] += 1
                    chosen.append(song)
        return chosen

    async def make(self) -> None:
        day = self._day()
        chosen = await self._choose()
        if not chosen:
            return  # nothing saved so far; the last list stays
        try:
            known = {s.video_id: s for s in await self.resolver.songs_by_id([c["video_id"] for c in chosen])}
        except SearchUnavailable as exc:
            self._tries += 1
            if self._tries < self.COVER_TRIES:
                self.logs.warn("discovery", f"Today's playlist waits for its covers: {exc}")
                return
            known = {}
        self._tries = 0
        if len(known) > len(chosen) // 2:
            chosen = [c for c in chosen if c["video_id"] in known]  # the others aren't on YouTube Music any more
        chosen = chosen[: self.SIZE]
        now = int(time.time())
        async with self.db.conn.together():
            await self.db.conn.executemany("UPDATE discovery_songs SET shown_at=? WHERE key=?", [(now, c["key"]) for c in chosen])
        random.Random(day).shuffle(chosen)
        songs = []
        for c in chosen:
            song = known.get(c["video_id"])
            songs.append({"video_id": c["video_id"], "cover": song.cover if song else "", "album": song.album if song else ""})
        self._list = {"day": day, "songs": songs}
        await self.db.set_meta("picks", json.dumps(self._list, separators=(",", ":")))
        self.logs.info("discovery", f"Today's playlist is ready: {len(songs)} songs.")

    # ── For BitChord and the dashboard ────────────────────────────────────────

    async def today(self, have: str = "") -> dict[str, Any]:
        """The current list, or only its day when BitChord has it already."""
        current = await self._current() if self.config_mgr.config.discovery_user else {"day": "", "songs": []}
        answer: dict[str, Any] = {"status": "ok", "title": "Picked for you", "day": current["day"]}
        if not current["day"] or have == current["day"]:
            return answer
        links = await self.db.media_mappings_for([s["video_id"] for s in current["songs"]])
        return {**answer, "songs": [
            {**links[s["video_id"]], "cover": s["cover"], "album": s["album"]}
            for s in current["songs"] if s["video_id"] in links
        ]}

    async def status(self) -> dict[str, Any]:
        current = await self._current()
        return {"day": current["day"], "songs": len(current["songs"])}
