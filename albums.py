"""Downloads whole albums all day long, so that the bots' daily limits for albums get used.

The artists are those the owner plays, the most played first, and then those of the songs Discovery has saved.
A visit to an artist puts a few albums on the list, so that nobody with a hundred of them fills it alone. An
album we have most of isn't fetched: the bot would send everything again, and there are only so many albums a
day. The songs it lacks go to the single songs of the night instead, and are the first of them.
"""
from __future__ import annotations

import asyncio
import json
import re
import time
from collections import Counter
from typing import Any, Callable

import netutil
from config import ConfigManager
from db import PRIORITY_DISCOVERY, Database
from harvester import LogBuffer
from parser import (
    _normalize_album_compare, artists_match, limit_artists_for_query, make_album_dedupe_key, names_artist, normalize_artist,
    normalize_title,
)
from url_resolver import AlbumTrack, TrackUrlResolver

IST = 19800  # India is 5:30 hours ahead of UTC all year
VARIOUS = "Various Artists"
_TAG = re.compile(r"\s*\[\d{4}\]\s+by\s+.*$|\s+by\s+Various Artists\s*$", re.IGNORECASE)  # 'UTOPIA [2023] by Travis Scott'
_ACTIVE = ("pending", "processing", "archiving", "waiting")


def _core(album: str) -> str:
    title = _TAG.sub("", album or "")
    return _normalize_album_compare(title, strip_editions=True) or normalize_title(title)


class AlbumPicks:
    BOTS = ("lossless", "alac")
    MIN_GAP = 180.0  # after a pause the rest of the day's albums come faster, but not faster than this
    RETRY_SECONDS = 60.0
    LIST_LOW = 30  # visit another artist when fewer albums than this are left
    ARTIST_GAP = 300.0  # Tidal lists 20 releases per request and refuses many in a row, live songs included
    PER_VISIT = 8
    REVISIT_DAYS = 30  # an artist whose albums are all on the list may have a new one by then
    COMPILATIONS_EVERY = 10  # visits
    LOOKS = 5  # albums looked at in one round
    MAX_FAILED = 3
    MAX_COPIES_WAITING = 10
    ENOUGH = 8  # new songs that are worth an album, even when they are less than half of it

    def __init__(
        self,
        config_mgr: ConfigManager,
        db: Database,
        worker: Any,
        resolver: TrackUrlResolver,
        logs: LogBuffer,
        wake_event: asyncio.Event,
        now: Callable[[], int],
    ) -> None:
        self.config_mgr = config_mgr
        self.db = db
        self.worker = worker
        self.resolver = resolver
        self.logs = logs
        self.wake_event = wake_event
        self._now = now
        self._next: dict[str, float] = {}  # bot -> when it gets another album
        self._next_artist = 0.0
        self._artists: list[str] = []
        self._visits = 0
        self._day = -1
        self._asked: Counter[str] = Counter()  # today, by bot
        self._counts: dict[str, int] = {}

    def per_day(self) -> int:
        """Albums for each bot. Both allow 100 a day; the rest is for albums the owner asks for."""
        return self.config_mgr.config.discovery_albums_per_day

    def status(self) -> dict[str, Any]:
        bots = [b for b in self.BOTS if b in self.worker.pick_bots()]
        today = self._day == self._today()
        return {
            "today": sum(self._asked[b] for b in bots) if today else 0,
            "per_day": self.per_day() * len(bots),
            **self._counts,
        }

    def _today(self) -> int:
        return (self._now() + IST) // 86400

    async def step(self) -> None:
        """One round: note what has arrived, ask for an album when it is time, and keep the list filled."""
        busy = await self.settle()
        if not self.per_day():
            return
        await self._count()
        now = time.monotonic()
        due = [
            b for b in self.BOTS
            if b in self.worker.pick_bots() and b not in busy and now >= self._next.get(b, 0.0)
            and self._asked[b] < self.per_day() and not self.worker.album_limit_reached(b)
        ]
        if due and not await self.db.requested_work_due():
            copies = (await self.db.copy_counts())["pending"]
            spare = self.worker.spare_bots() if copies < self.MAX_COPIES_WAITING else []
            for bot in due:
                if bot in spare:
                    await self._ask(bot)
        if self._counts["new"] < self.LIST_LOW and now >= self._next_artist and not self.worker.is_busy():
            self._next_artist = now + self.ARTIST_GAP
            await self._visit()

    async def settle(self) -> set[str]:
        """Note how the albums asked for turned out. Returns the bots that are still busy with one."""
        cur = await self.db.conn.execute(
            "SELECT a.*, j.status, j.next_try_at > strftime('%Y-%m-%dT%H:%M:%S', 'now') AS paused "
            "FROM discovery_albums a LEFT JOIN queue_jobs j ON j.id=a.job_id WHERE a.state='asked'"
        )
        busy = set()
        for album in await cur.fetchall():
            status, bot = album["status"], album["bot"]
            if status in _ACTIVE:
                if not (status == "pending" and album["paused"]):
                    busy.add(bot)
            elif status in ("done", "partial"):
                await self._mark(album["key"], "saved")
            elif status in ("skipped", "cancelled", "failed"):
                await self._mark(album["key"], "have" if status == "skipped" else "missing")
            elif await self.db.has_downloaded_album(album["key"]) is not None:
                await self._mark(album["key"], "saved")  # the finished list was cleared before we looked
            elif self.worker.album_limit_reached(bot):
                await self._mark(album["key"], "new")
            else:
                await self._not_there(album, bot)
        return busy

    async def take_back(self) -> None:
        """It was stopped: albums no bot has started on yet go back on the list."""
        await self.settle()
        cur = await self.db.conn.execute(
            "SELECT a.key, a.job_id FROM discovery_albums a JOIN queue_jobs j ON j.id=a.job_id "
            "WHERE a.state='asked' AND j.status='pending' AND j.priority>=?",
            (PRIORITY_DISCOVERY,),
        )
        for album in await cur.fetchall():
            if await self.db.delete_job(album["job_id"]):
                await self._mark(album["key"], "new")

    async def _count(self) -> None:
        if self._day != self._today():
            day, _, asked = (await self.db.get_meta("discovery_albums_asked")).partition("|")
            self._day = self._today()
            self._asked = Counter(json.loads(asked)) if day == str(self._day) else Counter()
        cur = await self.db.conn.execute("SELECT state, COUNT(*) FROM discovery_albums GROUP BY state")
        found = dict(map(tuple, await cur.fetchall()))
        self._counts = {state: int(found.get(state, 0)) for state in ("new", "saved", "have", "missing")}

    async def _mark(self, key: str, state: str, bot: str = "", job_id: int = 0) -> None:
        await self.db.conn.execute(
            "UPDATE discovery_albums SET state=?, bot=?, job_id=? WHERE key=?", (state, bot, job_id, key)
        )
        await self.db.commit()

    async def _not_there(self, album: Any, bot: str) -> None:
        """This bot can't get the album, so it is left to the other one."""
        tried = set(filter(None, album["tried"].split(","))) | {bot}
        left = [b for b in self.BOTS if b not in tried and b in self.worker.pick_bots()]
        await self.db.conn.execute(
            "UPDATE discovery_albums SET state=?, tried=?, failed=0 WHERE key=?",
            ("new" if left else "missing", ",".join(sorted(tried)), album["key"]),
        )
        await self.db.commit()

    # ── Asking for one ────────────────────────────────────────────────────────

    async def _ask(self, bot: str) -> None:
        """Have ``bot`` fetch the next album that brings enough new songs."""
        for _ in range(self.LOOKS):
            cur = await self.db.conn.execute(
                "SELECT * FROM discovery_albums WHERE state='new' AND instr(tried, ?)=0 "
                # What only Apple Music has can't be had from the other bot.
                "ORDER BY (instr(tried, 'lossless')>0) DESC, place LIMIT 1",
                (bot,),
            )
            album = await cur.fetchone()
            links = await self._links(bot, album) if album is not None else None
            if links is None:  # nothing left, or the stores refuse searches at the moment
                self._next[bot] = time.monotonic() + self.RETRY_SECONDS
                return
            if not links:
                await self._not_there(album, bot)
                continue
            artists = album["artists"]
            sure = json.loads(album["link"]).get("url", "") if '"tidal"' in album["link"] else ""
            listed = False
            while links:
                songs = await self.resolver.album_tracks(links[0]["platform"], links[0]["url"])
                # Tidal's own list of the artist is right. What was found by a name may be somebody else's album.
                if songs and (links[0]["url"] == sure or self._is_by(artists, songs)):
                    break
                listed = listed or bool(songs)
                links = links[1:]
            if not links:
                await (self._not_there if listed else self._later)(album, bot)
                continue
            missing = [s for s in songs if await self.db.find_archived(s.title, s.artist or artists, s.duration) is None]
            if len(missing) < self.ENOUGH and 2 * len(missing) < len(songs):
                await self.db.add_discovery_songs([(s.title, s.artist or artists, s.duration) for s in missing])
                await self._mark(album["key"], "have")
                continue
            await self._send(bot, album, links, songs, len(missing))
            return
        self._next[bot] = time.monotonic() + self.RETRY_SECONDS / 4

    @staticmethod
    def _is_by(artists: str, songs: list[AlbumTrack]) -> bool:
        """Most songs may name only their singer, but some have to name the artist."""
        return artists == VARIOUS or 3 * sum(names_artist(s.artist or artists, artists) for s in songs) >= len(songs)

    async def _send(self, bot: str, album: Any, links: list[dict[str, Any]], songs: list[AlbumTrack], new: int) -> None:
        title, artists = album["title"], album["artists"]
        status, job_id = await self.db.enqueue_job(
            kind="album",
            query=f"{title} {artists}".strip(),
            title=title,
            artists=artists,
            album=title,
            dedupe_key=album["key"],
            source="discovery",
            store="apple" if bot == "alac" else "lossless",
            detail={
                "links": links,
                "songs": [{"title": s.title, "artists": s.artist or artists, "duration": s.duration} for s in songs],
            },
        )
        if status != "queued":
            await self._mark(album["key"], "have")
            return
        await self._mark(album["key"], "asked", bot, int(job_id or 0))
        self._asked[bot] += 1
        await self.db.set_meta("discovery_albums_asked", f"{self._day}|{json.dumps(self._asked)}")
        left = 86400 - (self._now() + IST) % 86400
        gap = max(self.MIN_GAP, left / (self.per_day() - self._asked[bot] + 1))
        self._next[bot] = time.monotonic() + gap
        self.logs.info("discovery", f"Album {self._asked[bot]} of {self.per_day()} today for the {bot} bot: {title} by {artists} ({new} of {len(songs)} songs are new)")
        self.wake_event.set()

    async def _links(self, bot: str, album: Any) -> list[dict[str, Any]] | None:
        """Where ``bot`` can get the album, best first. None when the stores can't be asked now."""
        known = json.loads(album["link"])
        title, artists, size = album["title"], album["artists"], int(known.get("track_count") or 0)
        platform = known.get("platform")
        if bot == "alac":
            found = [known] if platform == "apple" else [
                await self.resolver.resolve_itunes_album(title, artists, track_count=size)
            ]
        elif platform == "qobuz":
            found = [known]
        else:
            qobuz = await self.resolver.resolve_qobuz_album(title, artists) if self.resolver.qobuz_configured() else None
            if qobuz is not None and qobuz.track_count < size:
                qobuz = None  # a shorter edition
            found = [qobuz, known or await self.resolver.resolve_tidal_album(title, artists)]
        links = [
            link if isinstance(link, dict) else {"platform": link.platform, "url": link.url, "track_count": link.track_count}
            for link in found if link
        ]
        return links if links or self.resolver.pause_remaining() <= 0 else None

    async def _later(self, album: Any, bot: str) -> None:
        """Its songs can't be listed. That may be the store's bad moment, so it isn't given up at once."""
        if album["failed"] + 1 >= self.MAX_FAILED:
            await self._not_there(album, bot)
            return
        await self.db.conn.execute(
            "UPDATE discovery_albums SET failed=failed+1, place=place+? WHERE key=?", (self.LIST_LOW, album["key"])
        )
        await self.db.commit()

    # ── Finding them ──────────────────────────────────────────────────────────

    async def _visit(self) -> None:
        """Put the next few albums of one artist on the list."""
        self._visits += 1
        if self._visits % self.COMPILATIONS_EVERY == 0:
            await self._visit_compilations()
            return
        if not self._artists:
            self._artists = await self._rank_artists()
        if not self._artists:
            await self._visit_compilations()
            return
        name = self._artists[0]
        albums: list[Any] = []
        try:
            albums = await self._albums_by(name)
        except (RuntimeError, ValueError) as exc:
            if self.resolver.pause_remaining() > 0:
                self._next_artist = time.monotonic() + self.resolver.pause_remaining()
                return
            self.logs.info("discovery", f"No albums by {name}: {exc}")
        self._artists.pop(0)
        added, left = 0, 0
        for album in albums:
            if added >= self.PER_VISIT:
                left += 1
                continue
            link = {"platform": album.platform, "url": album.url, "track_count": album.track_count}
            added += await self._add(album.title, name, link)
        await self.db.conn.execute(
            "INSERT INTO discovery_artists(key, name, visits, left, read_at) VALUES(?, ?, 1, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET visits=visits+1, left=excluded.left, read_at=excluded.read_at",
            (normalize_artist(name), name, left, self._now()),
        )
        await self.db.commit()

    async def _add(self, title: str, artists: str, link: dict[str, Any]) -> bool:
        key = make_album_dedupe_key(title, artists)
        before = await self.db.has_downloaded_album(key, title, artists)
        if before is not None and not int(before.get("partial") or 0):
            return False
        cur = await self.db.conn.execute(
            "INSERT INTO discovery_albums(key, title, artists, link, tried, place) "
            "VALUES(?, ?, ?, ?, ?, (SELECT COALESCE(MAX(place), 0) + 1 FROM discovery_albums)) ON CONFLICT(key) DO NOTHING",
            (key, title, artists, json.dumps(link), "lossless" if link.get("platform") == "apple" else ""),
        )
        return cur.rowcount > 0

    async def _albums_by(self, name: str) -> list[Any]:
        """An artist's albums: first those some songs are archived from, then the newest.

        What only Qobuz lists is left out: it has albums of other artists with the same name on one page.
        """
        found = await self.resolver.resolve_tidal_discography(name, merge_apple=True)
        if normalize_artist(found.artist_name) != normalize_artist(name) and not artists_match(found.artist_name, name):
            return []
        rows = await self.db.conn.read_aside(
            "SELECT title, album FROM tracks WHERE artist LIKE ? LIMIT 2000", (f"%{name}%",)
        )
        archived = Counter(filter(None, (_core(r["album"]) for r in rows)))
        if sum(archived.values()) >= 3 and not any(_core(a.title) in archived for a in found.albums):
            # Many artists share a name. None of the songs we have would be by the one that was found, then.
            singles = await self.resolver.resolve_tidal_discography(name, include_singles=True, merge_apple=True)
            ours = set(archived) | {normalize_title(r["title"]) for r in rows}
            if not any(_core(a.title) in ours or normalize_title(a.title) in ours for a in singles.albums):
                self.logs.info("discovery", f"The stores know another artist by the name {name}, so no albums come from there.")
                return []
        return sorted(found.albums, key=lambda a: -archived[_core(a.title)])

    async def _visit_compilations(self) -> None:
        """Albums of various artists that a song in the archive is from."""
        rows = await self.db.conn.read_aside(
            "SELECT album, COUNT(*) AS songs FROM tracks WHERE album LIKE '% by Various Artists' "
            "GROUP BY album ORDER BY songs DESC, MAX(id) DESC", ()
        )
        added = 0
        for row in rows:
            title = _TAG.sub("", row["album"]).strip()
            if title and added < self.PER_VISIT:
                added += await self._add(title, VARIOUS, {})
        await self.db.commit()

    async def _rank_artists(self) -> list[str]:
        played = await self.db.conn.read_aside("SELECT artists, COUNT(*) FROM discovery_seeds GROUP BY artists", ())
        similar = await self.db.conn.read_aside(
            "SELECT artists, SUM(MIN(votes, 50) * 1.0 / (1 + distance)) FROM discovery_songs "
            "WHERE state IN ('saved', 'have') GROUP BY artists", ()
        )
        visited = await self.db.conn.read_aside("SELECT * FROM discovery_artists", ())
        return await netutil.run_blocking(
            self._rank, [tuple(r) for r in played], [tuple(r) for r in similar],
            {r["key"]: (r["visits"], r["left"], r["read_at"]) for r in visited}, self._now() - self.REVISIT_DAYS * 86400,
        )

    @staticmethod
    def _rank(
        played: list[tuple[str, int]], similar: list[tuple[str, float]],
        visited: dict[str, tuple[int, int, int]], long_ago: int, limit: int = 50,
    ) -> list[str]:
        """The artists to visit next. A second visit to one the owner plays ranks with the first to a similar one."""
        names: dict[str, str] = {}
        plays: Counter[str] = Counter()
        score: Counter[str] = Counter()
        for rows, points in ((played, plays), (similar, score)):
            for artists, amount in rows:
                name = limit_artists_for_query(artists, 1)
                key = normalize_artist(name)
                if key and key != normalize_artist(VARIOUS):
                    names.setdefault(key, name)
                    points[key] += amount
        order = []
        for key, name in names.items():
            visits, left, read_at = visited.get(key, (0, 0, 0))
            if not visits or left or read_at < long_ago:
                order.append((visits + (not plays[key]), not plays[key], -plays[key], -score[key], name))
        return [name for *_, name in sorted(order)[:limit]]
