from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from dataclasses import asdict
from pathlib import Path
from typing import Any, AsyncIterator, Iterable

from parser import (
    ParsedTrack,
    _normalize_album_compare,
    artist_credited,
    artists_match,
    extract_version_tag,
    clean_text,
    make_album_dedupe_key,
    make_dedupe_key,
    normalize_artist,
    normalize_title,
    song_belongs_to_album,
    same_length,
    split_bilingual_title_variants,
    tracks_match_for_dedupe,
)

# Order in which queued work is served. Lower goes first.
PRIORITY_LIVE = 0
PRIORITY_UPCOMING = 1
PRIORITY_MANUAL = 2
PRIORITY_BULK = 3
PRIORITY_PASSIVE = 4  # uploads other people asked for, collected from the groups
PRIORITY_DISCOVERY = 5  # songs nobody asked for yet, picked from the listening history

_FINAL_STATUSES = ("done", "failed", "skipped", "cancelled", "partial")


def job_priority(source: str, kind: str = "song") -> int:
    """Live songs, then upcoming songs, then direct requests, then playlists and albums."""
    src = (source or "").strip().lower()
    if src == "webhook":
        return PRIORITY_LIVE
    if src == "webhook_queue":
        return PRIORITY_UPCOMING
    if src in ("telegram_channel", "web_ui"):
        return PRIORITY_MANUAL
    if src == "discovery":
        return PRIORITY_DISCOVERY
    return PRIORITY_BULK


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _midnight_ist() -> str:
    """The start of the current day in India, as a UTC timestamp."""
    now = datetime.now(timezone(timedelta(hours=5, minutes=30)))
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return start.astimezone(timezone.utc).isoformat(timespec="seconds")


def _utc_in(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat(timespec="seconds")


class _Result:
    """What a statement gave. The rows are read at once, so later changes can't alter them."""

    __slots__ = ("_rows", "rowcount", "lastrowid")

    def __init__(self, cur: sqlite3.Cursor) -> None:
        self._rows = iter(cur.fetchall() if cur.description else ())
        self.rowcount, self.lastrowid = cur.rowcount, cur.lastrowid

    async def fetchone(self) -> sqlite3.Row | None:
        return next(self._rows, None)

    async def fetchall(self) -> list[sqlite3.Row]:
        return list(self._rows)


class _Connection:
    """SQLite in the event loop's own thread.

    One lookup takes a few dozen microseconds; handing it to another thread and back takes ten times
    as long. What is slow, reading the whole library or waiting for the disk, uses a second
    connection in a thread: ``read_aside`` and the checkpoints, which copy the log into the database.
    """

    TURN_SECONDS = 0.005  # a long row of statements lets other tasks run this often
    CHECKPOINT_COMMITS = 100
    LOG_LIMIT = 8 << 20

    def __init__(self, path: str) -> None:
        self._db = self._open(path)
        self._aside: sqlite3.Connection | None = None
        self._path = path
        self._lock = threading.Lock()
        self._turn_ends = 0.0
        self._commits = 0
        self._together = 0
        self._checkpoint: asyncio.Future[None] | None = None

    @staticmethod
    def _open(path: str) -> sqlite3.Connection:
        db = sqlite3.connect(path, check_same_thread=False)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=NORMAL")
            db.execute("PRAGMA busy_timeout=5000")
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA wal_autocheckpoint=0")
        except sqlite3.Error:
            db.close()
            raise
        return db

    async def _give_way(self) -> None:
        # Never inside a transaction: another task's commit would save half of it.
        if time.perf_counter() >= self._turn_ends and not self._together and not self._db.in_transaction:
            await asyncio.sleep(0)
            self._turn_ends = time.perf_counter() + self.TURN_SECONDS

    async def execute(self, sql: str, params: Iterable[Any] = ()) -> _Result:
        result = _Result(self._db.execute(sql, params))
        await self._give_way()
        return result

    async def executemany(self, sql: str, params: Iterable[Iterable[Any]]) -> _Result:
        return _Result(self._db.executemany(sql, params))

    async def executescript(self, sql: str) -> None:
        self._db.executescript(sql)

    async def commit(self) -> None:
        if not self._together:
            self._save()
            await self._give_way()

    @asynccontextmanager
    async def together(self) -> AsyncIterator[None]:
        """Save all changes made inside in one step, with nothing else in between.

        Only this connection's own calls may be awaited inside; they never let another task run here.
        """
        self._together += 1
        try:
            yield
        finally:
            self._together -= 1
            if not self._together:
                self._save()
        await self._give_way()

    def _save(self) -> None:
        if not self._db.in_transaction:
            return
        self._db.commit()
        self._commits += 1
        if self._commits >= self.CHECKPOINT_COMMITS and (self._checkpoint is None or self._checkpoint.done()):
            self._commits = 0
            self._checkpoint = asyncio.ensure_future(self._empty_log())
            self._checkpoint.add_done_callback(lambda task: task.cancelled() or task.exception())

    async def _empty_log(self) -> None:
        """Copy the log into the database file, after which it starts again from the beginning."""
        await self.read_aside("PRAGMA wal_checkpoint(PASSIVE)")
        if not self._db.in_transaction and os.path.getsize(f"{self._path}-wal") > self.LOG_LIMIT:
            # During constant writing the thread never quite gets to the end, so finish it here.
            self._db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchall()

    async def fetch(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        return await (await self.execute(sql, params)).fetchall()

    async def read_aside(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        """Read committed data in a thread, for statements that take long."""
        return await asyncio.to_thread(self._read, sql, params)

    def _read(self, sql: str, params: Iterable[Any]) -> list[sqlite3.Row]:
        with self._lock:
            if self._aside is None:
                self._aside = self._open(self._path)
            return self._aside.execute(sql, params).fetchall()

    async def close(self) -> None:
        if self._checkpoint is not None:
            await asyncio.gather(self._checkpoint, return_exceptions=True)
        with self._lock:
            if self._aside is not None:
                self._aside.close()
                self._aside = None
        self._db.close()


class Database:
    """Lightweight async SQLite store for archived tracks, FIFO queue, and harvester state."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._conn: _Connection | None = None
        self._library_stats: dict[str, int] | None = None
        self._library_stats_day = ""
        self._library_last_id = 0
        self._library_changes = 0
        # BitChord songs that no store had in their own length. They aren't searched again until the next start.
        self.only_other_length: set[str] = set()

    @property
    def conn(self) -> _Connection:
        if self._conn is None:
            raise RuntimeError("Database is not initialized")
        return self._conn

    async def init(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = _Connection(str(self.db_path))
        self._library_stats, self._library_last_id = None, 0

        await self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS tracks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                archive_msg_id INTEGER UNIQUE NOT NULL,
                title TEXT NOT NULL,
                artist TEXT NOT NULL DEFAULT '',
                album TEXT NOT NULL DEFAULT '',
                norm_title TEXT NOT NULL,
                norm_artist TEXT NOT NULL DEFAULT '',
                version_tag TEXT NOT NULL DEFAULT '',
                duration INTEGER NOT NULL DEFAULT 0,
                format TEXT NOT NULL,
                bit_depth INTEGER NOT NULL DEFAULT 0,
                sample_rate REAL NOT NULL DEFAULT 0,
                file_size INTEGER NOT NULL DEFAULT 0,
                file_name TEXT NOT NULL DEFAULT '',
                source_bot TEXT NOT NULL DEFAULT '',
                caption TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tracks_norm
                ON tracks(norm_title, version_tag);
            CREATE INDEX IF NOT EXISTS idx_tracks_duration
                ON tracks(duration);

            CREATE TABLE IF NOT EXISTS queue_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                query TEXT NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                artists TEXT NOT NULL DEFAULT '',
                album TEXT NOT NULL DEFAULT '',
                duration INTEGER NOT NULL DEFAULT 0,
                media_id TEXT NOT NULL DEFAULT '',
                dedupe_key TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT 'webhook',
                status TEXT NOT NULL DEFAULT 'pending',
                bot_used TEXT NOT NULL DEFAULT '',
                attempts INTEGER NOT NULL DEFAULT 0,
                error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_queue_status
                ON queue_jobs(status, id);
            CREATE INDEX IF NOT EXISTS idx_queue_dedupe
                ON queue_jobs(dedupe_key, status);

            CREATE TABLE IF NOT EXISTS media_mappings (
                media_id TEXT PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                msg_id INTEGER NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                artists TEXT NOT NULL DEFAULT '',
                duration INTEGER NOT NULL DEFAULT 0,
                track_id INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_media_mappings_updated
                ON media_mappings(updated_at);
            CREATE INDEX IF NOT EXISTS idx_media_mappings_msg
                ON media_mappings(chat_id, msg_id);

            CREATE TABLE IF NOT EXISTS downloaded_albums (
                album_key TEXT PRIMARY KEY,
                album TEXT NOT NULL,
                artists TEXT NOT NULL DEFAULT '',
                norm_album TEXT NOT NULL DEFAULT '',
                norm_artist TEXT NOT NULL DEFAULT '',
                platform TEXT NOT NULL DEFAULT '',
                url TEXT NOT NULL DEFAULT '',
                bot_used TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_downloaded_albums_norm
                ON downloaded_albums(norm_album);

            CREATE TABLE IF NOT EXISTS processed_messages (
                chat_id INTEGER NOT NULL,
                msg_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (chat_id, msg_id)
            );

            CREATE TABLE IF NOT EXISTS pending_copies (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                msg_id INTEGER NOT NULL,
                track TEXT NOT NULL,
                caption_override TEXT NOT NULL DEFAULT '',
                context TEXT NOT NULL DEFAULT '',
                job_id INTEGER NOT NULL DEFAULT 0,
                priority INTEGER NOT NULL DEFAULT 3,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                next_try_at TEXT NOT NULL DEFAULT '',
                error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                UNIQUE (chat_id, msg_id)
            );
            CREATE INDEX IF NOT EXISTS idx_pending_copies_due
                ON pending_copies(status, priority, id);
            CREATE INDEX IF NOT EXISTS idx_pending_copies_job
                ON pending_copies(job_id);

            CREATE TABLE IF NOT EXISTS track_aliases (
                track_id INTEGER NOT NULL,
                norm_title TEXT NOT NULL,
                norm_artist TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (norm_title, norm_artist, track_id)
            );
            CREATE INDEX IF NOT EXISTS idx_track_aliases_track
                ON track_aliases(track_id);

            CREATE TABLE IF NOT EXISTS discovery_seeds (
                key TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                artists TEXT NOT NULL DEFAULT '',
                duration INTEGER NOT NULL DEFAULT 0,
                played_at INTEGER NOT NULL DEFAULT 0,
                read INTEGER NOT NULL DEFAULT 0,
                failed INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS discovery_songs (
                key TEXT PRIMARY KEY,
                video_id TEXT NOT NULL,
                title TEXT NOT NULL,
                artists TEXT NOT NULL DEFAULT '',
                duration INTEGER NOT NULL DEFAULT 0,
                distance INTEGER NOT NULL DEFAULT 1,
                votes INTEGER NOT NULL DEFAULT 1,
                heard_at INTEGER NOT NULL DEFAULT 0,
                read INTEGER NOT NULL DEFAULT 0,
                failed INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'new',
                job_id INTEGER NOT NULL DEFAULT 0,
                saved_at INTEGER NOT NULL DEFAULT 0,
                played INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_discovery_songs_next
                ON discovery_songs(state, distance, votes DESC, heard_at DESC);
            CREATE INDEX IF NOT EXISTS idx_discovery_songs_seed
                ON discovery_songs(read, failed, distance, votes DESC, heard_at DESC);
            CREATE INDEX IF NOT EXISTS idx_discovery_songs_played
                ON discovery_songs(state) WHERE played=1;

            CREATE TABLE IF NOT EXISTS discovery_artists (
                key TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                visits INTEGER NOT NULL DEFAULT 0,
                left INTEGER NOT NULL DEFAULT 0,  -- albums that aren't on the list yet
                read_at INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS discovery_albums (
                key TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                artists TEXT NOT NULL DEFAULT '',
                link TEXT NOT NULL DEFAULT '{}',
                place INTEGER NOT NULL DEFAULT 0,  -- the lowest goes first
                state TEXT NOT NULL DEFAULT 'new',
                tried TEXT NOT NULL DEFAULT '',  -- bots that can't get it
                failed INTEGER NOT NULL DEFAULT 0,
                bot TEXT NOT NULL DEFAULT '',
                job_id INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_discovery_albums_next ON discovery_albums(state, place);

            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )
        # Safe in-place migrations for existing databases: columns are only ever added.
        # soon: an album lacks this song, so it goes before the others at night
        if "soon" in await self._add_missing_columns(
            "discovery_songs", {"shown_at": "INTEGER NOT NULL DEFAULT 0", "soon": "INTEGER NOT NULL DEFAULT 0"}
        ):
            await self._conn.execute("UPDATE discovery_songs SET soon=1 WHERE state='new' AND video_id=''")
        await self._conn.execute("CREATE INDEX IF NOT EXISTS idx_discovery_songs_soon ON discovery_songs(state) WHERE soon=1")
        if not await self.get_meta("albums_by_namesakes_removed"):
            # Listed before albums of other artists with the same name were told apart. The rest is found again.
            await self._conn.execute(
                "DELETE FROM discovery_albums WHERE state='new' AND (link LIKE '%\"qobuz\"%' OR link LIKE '%\"apple\"%')"
            )
            await self._conn.execute("UPDATE discovery_artists SET left=MAX(left, 1)")
            await self.set_meta("albums_by_namesakes_removed", "1")
        added = await self._add_missing_columns(
            "queue_jobs",
            {
                "media_id": "TEXT NOT NULL DEFAULT ''",
                "priority": "INTEGER NOT NULL DEFAULT 3",
                "covered_by": "INTEGER NOT NULL DEFAULT 0",
                "solo": "INTEGER NOT NULL DEFAULT 0",
                "detail": "TEXT NOT NULL DEFAULT ''",
                "next_try_at": "TEXT NOT NULL DEFAULT ''",
                # Where an album can come from: 'apple' or 'lossless' when only one bot has it, else ''.
                "store": "TEXT NOT NULL DEFAULT ''",
            },
        )
        await self._add_missing_columns(
            "downloaded_albums",
            {"partial": "INTEGER NOT NULL DEFAULT 0"},
        )
        if "priority" in added:
            await self._conn.execute(
                "UPDATE queue_jobs SET priority=CASE source WHEN 'webhook' THEN 0 "
                "WHEN 'webhook_queue' THEN 1 WHEN 'telegram_channel' THEN 2 WHEN 'web_ui' THEN 2 ELSE 3 END"
            )
            # The quality upgrader is gone, so its unfinished jobs have nothing left to do.
            await self._conn.execute(
                "UPDATE queue_jobs SET status='cancelled' "
                "WHERE source='upgrade' AND status IN ('pending', 'processing')"
            )
        await self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_queue_priority ON queue_jobs(status, priority, id)"
        )
        await self._conn.commit()
        await self._backfill_aliases()

    async def _add_missing_columns(self, table: str, columns: dict[str, str]) -> set[str]:
        cur = await self.conn.execute(f"PRAGMA table_info({table})")
        have = {str(r["name"]) for r in await cur.fetchall()}
        missing = {name for name in columns if name not in have}
        for name in columns:
            if name in missing:
                await self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {columns[name]}")
        return missing

    async def _backfill_aliases(self) -> None:
        """Learn the names BitChord already used for archived tracks (runs once)."""
        if await self.get_meta("aliases_backfilled"):
            return
        cur = await self.conn.execute(
            "SELECT m.track_id, m.title, m.artists, t.version_tag FROM media_mappings m "
            "JOIN tracks t ON t.id = m.track_id WHERE m.title != ''"
        )
        for row in await cur.fetchall():
            await self.add_track_aliases(
                int(row["track_id"]),
                [(str(row["title"]), str(row["artists"] or ""))],
                version_tag=str(row["version_tag"] or ""),
                commit=False,
            )
        await self.set_meta("aliases_backfilled", _utc_now())

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def reset_interrupted_jobs(self) -> int:
        now = _utc_now()
        cur = await self.conn.execute(
            "UPDATE queue_jobs SET status='pending', updated_at=? WHERE status='processing'",
            (now,),
        )
        await self.conn.commit()
        return cur.rowcount or 0

    async def get_meta(self, key: str, default: str = "") -> str:
        cur = await self.conn.execute("SELECT value FROM meta WHERE key=?", (key,))
        row = await cur.fetchone()
        return str(row["value"]) if row else default

    async def set_meta(self, key: str, value: str) -> None:
        await self.conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )
        await self.conn.commit()

    async def increment_stat(self, name: str, delta: int = 1) -> int:
        key = f"stat:{name}"
        cur = await self.conn.execute("SELECT value FROM meta WHERE key=?", (key,))
        row = await cur.fetchone()
        new_val = (int(row["value"]) if row else 0) + delta
        await self.set_meta(key, str(new_val))
        return new_val

    async def get_stats_counters(self) -> dict[str, int]:
        cur = await self.conn.execute("SELECT key, value FROM meta WHERE key LIKE 'stat:%'")
        rows = await cur.fetchall()
        out = {
            "total_archived": 0,
            "total_upgraded": 0,
            "total_duplicates_skipped": 0,
            "total_rejected": 0,
        }
        for row in rows:
            name = str(row["key"])[5:]
            try:
                out[name] = int(row["value"])
            except ValueError:
                pass
        return out

    async def is_message_seen(self, chat_id: int, msg_id: int) -> bool:
        cur = await self.conn.execute(
            "SELECT 1 FROM processed_messages WHERE chat_id=? AND msg_id=? LIMIT 1",
            (int(chat_id), int(msg_id)),
        )
        return await cur.fetchone() is not None

    async def mark_message_seen(self, chat_id: int, msg_id: int) -> bool:
        """Record (chat_id, msg_id); return True if new, False if already processed."""
        cur = await self.conn.execute(
            "INSERT OR IGNORE INTO processed_messages(chat_id, msg_id, created_at) VALUES(?, ?, ?)",
            (int(chat_id), int(msg_id), _utc_now()),
        )
        await self.conn.commit()
        is_new = (cur.rowcount or 0) > 0
        if is_new and msg_id % 250 == 0:
            await self.trim_processed_messages()
        return is_new

    async def latest_seen_message(self, chat_id: int) -> int:
        cur = await self.conn.execute(
            "SELECT MAX(msg_id) AS m FROM processed_messages WHERE chat_id=?", (int(chat_id),)
        )
        row = await cur.fetchone()
        return int(row["m"] or 0) if row is not None else 0

    # ── Delivered tracks waiting to be copied into the Archive ────────────────

    async def stage_copy(
        self,
        chat_id: int,
        msg_id: int,
        track: ParsedTrack,
        *,
        caption_override: str = "",
        context: dict[str, Any] | None = None,
        job_id: int = 0,
        priority: int = PRIORITY_BULK,
    ) -> None:
        """Save a delivered track and mark its message seen in one step, so neither exists alone."""
        now = _utc_now()
        await self.conn.execute(
            "INSERT OR IGNORE INTO pending_copies"
            "(chat_id, msg_id, track, caption_override, context, job_id, priority, created_at) "
            "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
            (
                int(chat_id),
                int(msg_id),
                json.dumps(asdict(track), ensure_ascii=False),
                caption_override or "",
                json.dumps(context, ensure_ascii=False) if context else "",
                int(job_id or 0),
                int(priority),
                now,
            ),
        )
        await self.conn.execute(
            "INSERT OR IGNORE INTO processed_messages(chat_id, msg_id, created_at) VALUES(?, ?, ?)",
            (int(chat_id), int(msg_id), now),
        )
        await self.conn.commit()

    @staticmethod
    def _copy_row(row: Any) -> dict[str, Any]:
        d = dict(row)
        d["track"] = ParsedTrack(**json.loads(d["track"]))
        d["context"] = json.loads(d["context"]) if d["context"] else None
        return d

    async def link_copy_to_job(
        self, chat_id: int, msg_id: int, job_id: int, priority: int, context: dict[str, Any] | None
    ) -> bool:
        """Attach a staged copy to the job that asked for it. False when it is no longer staged."""
        cur = await self.conn.execute(
            "UPDATE pending_copies SET job_id=?, priority=MIN(priority, ?), "
            "context=CASE WHEN ? != '' THEN ? ELSE context END WHERE chat_id=? AND msg_id=?",
            (
                int(job_id),
                int(priority),
                *(2 * (json.dumps(context, ensure_ascii=False) if context else "",)),
                int(chat_id),
                int(msg_id),
            ),
        )
        await self.conn.commit()
        return (cur.rowcount or 0) > 0

    async def due_copies(self, limit: int = 10) -> list[dict[str, Any]]:
        cur = await self.conn.execute(
            "SELECT * FROM pending_copies WHERE status='pending' AND next_try_at <= ? "
            "ORDER BY priority, id LIMIT ?",
            (_utc_now(), int(limit)),
        )
        return [self._copy_row(r) for r in await cur.fetchall()]

    async def get_copy(self, chat_id: int, msg_id: int) -> dict[str, Any] | None:
        cur = await self.conn.execute(
            "SELECT * FROM pending_copies WHERE chat_id=? AND msg_id=?", (int(chat_id), int(msg_id))
        )
        row = await cur.fetchone()
        return self._copy_row(row) if row is not None else None

    async def finish_copy(self, copy_id: int) -> None:
        await self.conn.execute("DELETE FROM pending_copies WHERE id=?", (int(copy_id),))
        await self.conn.commit()

    async def postpone_copy(self, copy_id: int, delay: float, error: str, *, count: bool = True) -> None:
        await self.conn.execute(
            "UPDATE pending_copies SET attempts=attempts+?, next_try_at=?, error=? WHERE id=?",
            (1 if count else 0, _utc_in(delay), error[:300], int(copy_id)),
        )
        await self.conn.commit()

    async def fail_copy(self, copy_id: int, error: str) -> None:
        await self.conn.execute(
            "UPDATE pending_copies SET status='failed', attempts=attempts+1, error=? WHERE id=?",
            (error[:300], int(copy_id)),
        )
        await self.conn.commit()

    async def copy_counts(self, job_id: int | None = None) -> dict[str, int]:
        where, params = ("WHERE job_id=?", (int(job_id),)) if job_id is not None else ("", ())
        cur = await self.conn.execute(
            f"SELECT status, COUNT(*) AS c FROM pending_copies {where} GROUP BY status", params
        )
        out = {"pending": 0, "failed": 0}
        for row in await cur.fetchall():
            out[str(row["status"])] = int(row["c"])
        return out

    async def retry_failed_copies(self, job_id: int | None = None) -> int:
        where, params = ("AND job_id=?", (int(job_id),)) if job_id is not None else ("", ())
        cur = await self.conn.execute(
            "UPDATE pending_copies SET status='pending', attempts=0, next_try_at='', error='' "
            f"WHERE status='failed' {where}",
            params,
        )
        await self.conn.commit()
        return cur.rowcount or 0

    # ── Names a track is known by ─────────────────────────────────────────────

    async def add_track_aliases(
        self,
        track_id: int,
        names: list[tuple[str, str]],
        *,
        version_tag: str | None = None,
        commit: bool = True,
    ) -> None:
        """Remember other names for an archived track, including each half of a bilingual title."""
        if int(track_id or 0) <= 0:
            return
        if version_tag is None:
            cur = await self.conn.execute(
                "SELECT version_tag FROM tracks WHERE id=?", (int(track_id),)
            )
            row = await cur.fetchone()
            if row is None:
                return
            version_tag = str(row["version_tag"] or "")
        for title, artist in names:
            if not title or extract_version_tag(title) != version_tag:
                continue
            for variant in split_bilingual_title_variants(title):
                norm = normalize_title(variant)
                if norm:
                    await self.conn.execute(
                        "INSERT OR IGNORE INTO track_aliases(track_id, norm_title, norm_artist) "
                        "VALUES(?, ?, ?)",
                        (int(track_id), norm, normalize_artist(artist)),
                    )
        if commit:
            await self.conn.commit()

    async def find_archived(
        self, title: str, artists: str = "", duration: int = 0, tolerance: int = 3
    ) -> dict[str, Any] | None:
        """Find an archived track by its full title or either half of a bilingual title."""
        tag = extract_version_tag(title)
        artist = normalize_artist(artists)
        for variant in split_bilingual_title_variants(title):
            hit = await self.find_matching_track(
                normalize_title(variant), artist, tag, duration, tolerance, credit=artists
            )
            if hit is not None:
                return hit
        return None

    async def trim_processed_messages(self, keep: int = 50000) -> None:
        await self.conn.execute(
            # Rows are only ever added at the end and removed at the start, so their numbers have no gaps.
            "DELETE FROM processed_messages WHERE rowid <= (SELECT MAX(rowid) FROM processed_messages) - ?",
            (keep,),
        )
        await self.conn.commit()

    async def find_matching_track(
        self,
        norm_title: str,
        norm_artist: str,
        version_tag: str,
        duration: int,
        tolerance: int = 3,
        credit: str = "",
    ) -> dict[str, Any] | None:
        """Find an archived track by title or alias + artist + version_tag + duration (±3s).

        With ``credit`` (the artists as written) and no duration to go by, a whole artist name has to
        match: 'Кино Фильм' isn't 'Кино'.
        """
        if not norm_title:
            return None
        cur = await self.conn.execute(
            "SELECT t.*, '' AS alias_artist FROM tracks t WHERE t.norm_title=? AND t.version_tag=? "
            "UNION ALL "
            "SELECT t.*, a.norm_artist AS alias_artist FROM track_aliases a "
            "JOIN tracks t ON t.id = a.track_id WHERE a.norm_title=? AND t.version_tag=?",
            (norm_title, version_tag or "", norm_title, version_tag or ""),
        )
        rows = await cur.fetchall()
        best: dict[str, Any] | None = None
        for row in rows:
            d = dict(row)
            alias_artist = str(d.pop("alias_artist") or "")
            if (
                credit
                and d["artist"]
                and not (int(duration or 0) and int(d["duration"] or 0))
                and alias_artist != norm_artist
                and not artist_credited(credit, d["artist"])
            ):
                continue
            if any(
                tracks_match_for_dedupe(
                    norm_title,
                    norm_artist,
                    version_tag or "",
                    int(duration or 0),
                    norm_title,
                    known_artist,
                    d["version_tag"],
                    int(d["duration"] or 0),
                    duration_tolerance=tolerance,
                )
                for known_artist in {d["norm_artist"], alias_artist or d["norm_artist"]}
            ):
                if best is None or (d["bit_depth"], d["sample_rate"]) > (
                    best["bit_depth"],
                    best["sample_rate"],
                ):
                    best = d
        return best

    async def commit(self) -> None:
        if self._conn is not None:
            await self._conn.commit()

    async def upsert_track(
        self, archive_msg_id: int, track: ParsedTrack, commit: bool = True
    ) -> int:
        now = _utc_now()
        cur = await self.conn.execute("SELECT id FROM tracks WHERE archive_msg_id=?", (int(archive_msg_id),))
        known = await cur.fetchone()
        if known is not None:
            self._library_changed()
        cur = await self.conn.execute(
            """
            INSERT INTO tracks (
                archive_msg_id, title, artist, album, norm_title, norm_artist,
                version_tag, duration, format, bit_depth, sample_rate,
                file_size, file_name, source_bot, caption, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(archive_msg_id) DO UPDATE SET
                title=excluded.title,
                artist=excluded.artist,
                album=excluded.album,
                norm_title=excluded.norm_title,
                norm_artist=excluded.norm_artist,
                version_tag=excluded.version_tag,
                duration=excluded.duration,
                format=excluded.format,
                bit_depth=excluded.bit_depth,
                sample_rate=excluded.sample_rate,
                file_size=excluded.file_size,
                file_name=excluded.file_name,
                source_bot=excluded.source_bot,
                caption=excluded.caption,
                updated_at=excluded.updated_at
            """,
            (
                int(archive_msg_id),
                track.title,
                track.artist,
                track.album,
                track.norm_title,
                track.norm_artist,
                track.version_tag,
                int(track.duration or 0),
                track.format,
                int(track.bit_depth or 0),
                float(track.sample_rate or 0.0),
                int(track.file_size or 0),
                track.file_name,
                track.source_bot,
                track.caption,
                now,
                now,
            ),
        )
        if commit:
            await self.conn.commit()
        return int(known["id"] if known is not None else cur.lastrowid or 0)

    async def replace_track_archive(
        self, track_id: int, new_archive_msg_id: int, track: ParsedTrack
    ) -> None:
        now = _utc_now()
        await self.conn.execute(
            """
            UPDATE tracks SET
                archive_msg_id=?,
                title=?,
                artist=?,
                album=?,
                norm_title=?,
                norm_artist=?,
                version_tag=?,
                duration=?,
                format=?,
                bit_depth=?,
                sample_rate=?,
                file_size=?,
                file_name=?,
                source_bot=?,
                caption=?,
                updated_at=?
            WHERE id=?
            """,
            (
                int(new_archive_msg_id),
                track.title,
                track.artist,
                track.album,
                track.norm_title,
                track.norm_artist,
                track.version_tag,
                int(track.duration or 0),
                track.format,
                int(track.bit_depth or 0),
                float(track.sample_rate or 0.0),
                int(track.file_size or 0),
                track.file_name,
                track.source_bot,
                track.caption,
                now,
                int(track_id),
            ),
        )
        self._library_changed()
        await self.conn.commit()

    async def tracks_named_after_stores(self) -> list[dict[str, Any]]:
        """Tracks that may have a store for an artist. ``names_a_store`` tells for sure."""
        return [dict(r) for r in await self.conn.read_aside(
            "SELECT * FROM tracks WHERE norm_artist IN ('tidal', 'qobuz', 'apple music', 'deezer', 'spotify') ORDER BY archive_msg_id"
        )]

    async def correct_artists(self, items: list[dict[str, Any]]) -> int:
        """Give archived tracks their real artist, and an album when they have none. Returns how many there were."""
        corrected = 0
        for item in items:
            artist, album = clean_text(item.get("artist")), clean_text(item.get("album"))
            if not normalize_artist(artist):
                continue
            cur = await self.conn.execute(
                "UPDATE tracks SET artist=?, norm_artist=?, album=CASE WHEN album='' THEN ? ELSE album END, updated_at=? "
                "WHERE id=?",
                (artist, normalize_artist(artist), album, _utc_now(), int(item["id"])),
            )
            corrected += cur.rowcount or 0
        self._library_changed()
        await self.conn.commit()
        return corrected

    async def set_track_quality(self, track_id: int, bit_depth: int, sample_rate: float) -> None:
        await self.conn.execute(
            "UPDATE tracks SET bit_depth=?, sample_rate=?, updated_at=? WHERE id=?",
            (int(bit_depth), float(sample_rate), _utc_now(), int(track_id)),
        )
        self._library_changed()
        await self.conn.commit()

    async def rename_track(self, track_id: int, title: str, artist: str) -> None:
        """Give an archived track another title and artist. It is still found by the old ones."""
        cur = await self.conn.execute("SELECT title, artist FROM tracks WHERE id=?", (int(track_id),))
        old = await cur.fetchone()
        if old is None:
            return
        await self.conn.execute(
            "UPDATE tracks SET title=?, artist=?, norm_title=?, norm_artist=?, version_tag=?, updated_at=? WHERE id=?",
            (title, artist, normalize_title(title), normalize_artist(artist), extract_version_tag(title), _utc_now(), int(track_id)),
        )
        self._library_changed()
        await self.add_track_aliases(int(track_id), [(str(old["title"]), str(old["artist"]))])

    async def forget_tracks(self, archive_msg_ids: list[int]) -> int:
        """Drop tracks whose archive message is gone, so they can be requested again."""
        removed = 0
        for start in range(0, len(archive_msg_ids), 500):
            ids = [int(i) for i in archive_msg_ids[start : start + 500]]
            marks = ",".join("?" for _ in ids)
            await self.conn.execute(
                f"DELETE FROM track_aliases WHERE track_id IN "
                f"(SELECT id FROM tracks WHERE archive_msg_id IN ({marks}))",
                ids,
            )
            await self.conn.execute(f"DELETE FROM media_mappings WHERE msg_id IN ({marks})", ids)
            cur = await self.conn.execute(f"DELETE FROM tracks WHERE archive_msg_id IN ({marks})", ids)
            removed += cur.rowcount or 0
        self._library_changed()
        await self.conn.commit()
        return removed

    async def archive_message_ids(self) -> set[int]:
        return {int(r[0]) for r in await self.conn.read_aside("SELECT archive_msg_id FROM tracks")}

    async def get_library_stats(self) -> dict[str, int]:
        """Counts of the whole library. Songs added since the last time are simply added to them."""
        midnight = _midnight_ist()
        if self._library_stats is None or self._library_stats_day != midnight:
            changes = self._library_changes
            stats, last_id = await self._count_library(0, midnight, self.conn.read_aside)
            if changes != self._library_changes:
                return stats  # a song was replaced or removed during the count, so count again next time
            self._library_stats, self._library_last_id, self._library_stats_day = stats, last_id, midnight
        stats = self._library_stats
        async with self.conn.together():  # so that no other task counts the same songs at this moment
            added, last_id = await self._count_library(self._library_last_id, midnight, self.conn.fetch)
            if last_id:
                self._library_last_id = last_id
                for key, count in added.items():
                    stats[key] += count
        return dict(stats)

    async def _count_library(self, after_id: int, midnight: str, read: Any) -> tuple[dict[str, int], int]:
        """Count the tracks with a higher id. Also gives the highest id there is, or 0 without any."""
        (total, flac, alac, hires, today, last_id), = await read(
            """
            SELECT
                COUNT(*),
                SUM(format='flac'),
                SUM(format='alac'),
                SUM(bit_depth >= 24),
                SUM(created_at >= ?),
                MAX(id)
            FROM tracks WHERE id > ?
            """,
            (midnight, after_id),
        )
        counts = {"total": total, "flac": flac, "alac": alac, "hires": hires, "today": today}
        return {k: int(v or 0) for k, v in counts.items()}, int(last_id or 0)

    def _library_changed(self) -> None:
        """A track that may have been counted already was changed or removed."""
        self._library_stats = None
        self._library_changes += 1

    async def list_tracks(
        self, search: str = "", limit: int = 50, offset: int = 0, quality: str = ""
    ) -> tuple[list[dict[str, Any]], int]:
        """``quality`` is 'hires', 'cd' or empty for everything."""
        clauses, params = ["1=1"], []
        if q := (search or "").strip():
            # Also under the names people asked for, such as a song's Korean title.
            clauses.append(
                "(title LIKE ? OR artist LIKE ? OR album LIKE ? "
                "OR id IN (SELECT track_id FROM track_aliases WHERE norm_title LIKE ?))"
            )
            params += [f"%{q}%"] * 3 + [f"%{normalize_title(q) or q}%"]
        if quality in ("hires", "cd"):
            clauses.append("bit_depth >= 24" if quality == "hires" else "bit_depth < 24")
        where = " AND ".join(clauses)
        rows = [dict(r) for r in await self.conn.read_aside(
            f"SELECT * FROM tracks WHERE {where} ORDER BY id DESC LIMIT ? OFFSET ?", [*params, limit, offset]
        )]
        if len(rows) < limit and (rows or not offset):
            return rows, offset + len(rows)  # this is the last page, so there is nothing left to count
        (count,), = await self.conn.read_aside(f"SELECT COUNT(*) FROM tracks WHERE {where}", params)
        return rows, int(count or 0)

    async def find_track_by_id(self, track_id: int) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM tracks WHERE id=? LIMIT 1", (int(track_id),))
        row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def find_track_by_msg(self, archive_msg_id: int) -> dict[str, Any] | None:
        cur = await self.conn.execute(
            "SELECT * FROM tracks WHERE archive_msg_id=? LIMIT 1", (int(archive_msg_id),)
        )
        row = await cur.fetchone()
        return dict(row) if row is not None else None

    @staticmethod
    def _format_mapping(row: Any) -> dict[str, Any]:
        d = dict(row)
        msg_id = int(d.get("msg_id") or 0)
        d["chat_id"] = int(d.get("chat_id") or 0)
        d["msg_id"] = msg_id
        d["tdlib_msg_id"] = (msg_id << 20) if msg_id > 0 else 0
        d["duration"] = int(d.get("duration") or 0)
        d["track_id"] = int(d.get("track_id") or 0)
        return d

    async def upsert_media_mapping(
        self,
        media_id: str,
        chat_id: int,
        msg_id: int,
        title: str = "",
        artists: str = "",
        duration: int = 0,
        track_id: int = 0,
    ) -> dict[str, Any] | None:
        mid = (media_id or "").strip()[:128]
        cid = int(chat_id or 0)
        msgid = int(msg_id or 0)
        if not mid or cid == 0 or msgid <= 0:
            return None
        now = _utc_now()
        await self.conn.execute(
            """
            INSERT INTO media_mappings (
                media_id, chat_id, msg_id, title, artists, duration, track_id, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(media_id) DO UPDATE SET
                chat_id=excluded.chat_id,
                msg_id=excluded.msg_id,
                title=CASE WHEN excluded.title != '' THEN excluded.title ELSE media_mappings.title END,
                artists=CASE WHEN excluded.artists != '' THEN excluded.artists ELSE media_mappings.artists END,
                duration=CASE WHEN excluded.duration > 0 THEN excluded.duration ELSE media_mappings.duration END,
                track_id=CASE WHEN excluded.track_id > 0 THEN excluded.track_id ELSE media_mappings.track_id END,
                updated_at=excluded.updated_at
            """,
            (
                mid,
                cid,
                msgid,
                (title or "").strip()[:200],
                (artists or "").strip()[:200],
                max(0, int(duration or 0)),
                max(0, int(track_id or 0)),
                now,
            ),
        )
        await self.conn.commit()
        return await self.get_media_mapping(mid)

    async def link_songs(self, chat_id: int, songs: list[tuple[int, int, str, str, int]]) -> None:
        """Links that carry only names: (id, message, title, artist, duration) of songs that a search can't find."""
        now = _utc_now()
        await self.conn.executemany(
            "INSERT INTO media_mappings(media_id, chat_id, msg_id, title, artists, duration, track_id, updated_at) "
            "VALUES(?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(media_id) DO UPDATE SET msg_id=excluded.msg_id, "
            "title=excluded.title, artists=excluded.artists, duration=excluded.duration, updated_at=excluded.updated_at "
            "WHERE msg_id!=excluded.msg_id OR title!=excluded.title OR artists!=excluded.artists",
            [
                (f"title:{track}", int(chat_id), msg, title[:200], artist[:200], int(duration or 0), track, now)
                for track, msg, title, artist, duration in songs
            ],
        )
        await self.conn.commit()

    async def name_links(self) -> list[dict[str, Any]]:
        rows = await self.conn.read_aside(
            "SELECT * FROM media_mappings WHERE media_id LIKE 'title:%' ORDER BY updated_at", ()
        )
        return [self._format_mapping(r) for r in rows]

    async def get_media_mapping(self, media_id: str) -> dict[str, Any] | None:
        mid = (media_id or "").strip()
        if not mid:
            return None
        cur = await self.conn.execute(
            "SELECT * FROM media_mappings WHERE media_id=? LIMIT 1", (mid,)
        )
        row = await cur.fetchone()
        return self._format_mapping(row) if row is not None else None

    async def _is_playable(self, mapped: dict[str, Any], duration: int) -> bool:
        """False when a song is linked to another version of it, and the right one is still worth a search.

        BitChord refuses a file with another length, so for that song nothing is Archived yet.
        """
        if mapped["media_id"] in self.only_other_length:
            return True
        cur = await self.conn.execute("SELECT duration FROM tracks WHERE archive_msg_id=?", (mapped["msg_id"],))
        row = await cur.fetchone()
        return row is None or same_length(int(duration or 0) or mapped["duration"], int(row["duration"] or 0))

    async def media_mappings_for(self, media_ids: list[str]) -> dict[str, dict[str, Any]]:
        marks = ",".join("?" for _ in media_ids)
        rows = await self.conn.fetch(f"SELECT * FROM media_mappings WHERE msg_id>0 AND media_id IN ({marks})", media_ids)
        return {str(r["media_id"]): self._format_mapping(r) for r in rows}

    async def update_media_mapping_msg(
        self, old_msg_id: int, new_msg_id: int, chat_id: int
    ) -> list[dict[str, Any]]:
        old_id = int(old_msg_id or 0)
        new_id = int(new_msg_id or 0)
        cid = int(chat_id or 0)
        if old_id <= 0 or new_id <= 0 or cid == 0:
            return []
        cur = await self.conn.execute(
            "SELECT media_id FROM media_mappings WHERE chat_id=? AND msg_id=?",
            (cid, old_id),
        )
        affected = [str(r["media_id"]) for r in await cur.fetchall()]
        if not affected:
            return []
        now = _utc_now()
        await self.conn.execute(
            "UPDATE media_mappings SET msg_id=?, updated_at=? WHERE chat_id=? AND msg_id=?",
            (new_id, now, cid, old_id),
        )
        await self.conn.commit()
        placeholders = ",".join("?" for _ in affected)
        cur2 = await self.conn.execute(
            f"SELECT * FROM media_mappings WHERE media_id IN ({placeholders})",
            tuple(affected),
        )
        return [self._format_mapping(r) for r in await cur2.fetchall()]

    async def list_media_mappings(
        self, since: str = "", limit: int = 2000
    ) -> list[dict[str, Any]]:
        cap = max(1, min(int(limit or 2000), 5000))
        since_clean = (since or "").strip()
        if since_clean:
            cur = await self.conn.execute(
                "SELECT * FROM media_mappings WHERE updated_at >= ? "
                "ORDER BY updated_at ASC LIMIT ?",
                (since_clean, cap),
            )
        else:
            cur = await self.conn.execute(
                "SELECT * FROM media_mappings ORDER BY updated_at DESC LIMIT ?",
                (cap,),
            )
        return [self._format_mapping(r) for r in await cur.fetchall()]

    async def has_downloaded_album(
        self, album_key: str = "", album: str = "", artists: str = ""
    ) -> dict[str, Any] | None:
        """Check whether an album was previously downloaded (exact key or normalized album + artist)."""
        key = (album_key or "").strip()
        if not key and album:
            key = make_album_dedupe_key(album, artists)
        if key:
            cur = await self.conn.execute(
                "SELECT * FROM downloaded_albums WHERE album_key=? LIMIT 1", (key,)
            )
            row = await cur.fetchone()
            if row is not None:
                return dict(row)

        norm_alb = _normalize_album_compare(album, strip_editions=True) or normalize_title(album)
        if not norm_alb:
            return None
        cur = await self.conn.execute(
            "SELECT * FROM downloaded_albums WHERE norm_album=?", (norm_alb,)
        )
        rows = await cur.fetchall()
        norm_art = normalize_artist(artists)
        for r in rows:
            d = dict(r)
            existing_art = str(d.get("norm_artist") or "")
            if not norm_art or not existing_art or artists_match(norm_art, existing_art):
                return d
        return None

    async def record_downloaded_album(
        self,
        album: str,
        artists: str = "",
        *,
        album_key: str = "",
        platform: str = "",
        url: str = "",
        bot_used: str = "",
        partial: bool = False,
    ) -> None:
        clean_album = (album or "").strip()
        clean_artists = (artists or "").strip()
        if not clean_album:
            return
        key = (album_key or "").strip() or make_album_dedupe_key(clean_album, clean_artists)
        norm_alb = _normalize_album_compare(clean_album, strip_editions=True) or normalize_title(
            clean_album
        )
        norm_art = normalize_artist(clean_artists)
        now = _utc_now()
        await self.conn.execute(
            """
            INSERT INTO downloaded_albums (
                album_key, album, artists, norm_album, norm_artist,
                platform, url, bot_used, created_at, partial
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(album_key) DO UPDATE SET
                platform=CASE WHEN excluded.platform != '' THEN excluded.platform ELSE downloaded_albums.platform END,
                url=CASE WHEN excluded.url != '' THEN excluded.url ELSE downloaded_albums.url END,
                bot_used=CASE WHEN excluded.bot_used != '' THEN excluded.bot_used ELSE downloaded_albums.bot_used END,
                created_at=excluded.created_at,
                partial=excluded.partial
            """,
            (
                key,
                clean_album[:200],
                clean_artists[:200],
                norm_alb[:200],
                norm_art[:200],
                (platform or "").strip()[:32],
                (url or "").strip()[:512],
                (bot_used or "").strip()[:64],
                now,
                1 if partial else 0,
            ),
        )
        await self.conn.commit()

    async def find_active_album_job(
        self, song_title: str, song_album: str, song_artists: str = ""
    ) -> dict[str, Any] | None:
        """Return an active (pending/processing) album job that already covers this song, if any.

        Nobody waits for an album that wasn't asked for: a song alone is here much sooner.
        """
        if not (song_album or "").strip() and not (song_title or "").strip():
            return None
        cur = await self.conn.execute(
            "SELECT id, album, title, artists FROM queue_jobs "
            "WHERE kind IN ('album', 'alac_album') AND status IN ('pending', 'processing', 'archiving') "
            "AND priority<? ORDER BY id ASC",
            (PRIORITY_DISCOVERY,),
        )
        for job_id, album, title, artists in await cur.fetchall():
            if song_belongs_to_album(
                song_title, song_album, str(album or title or "").strip(), song_artists, str(artists or "").strip()
            ):
                return await self.get_job(job_id)
        return None

    async def cover_songs_with_album(
        self, album_job_id: int, album_title: str, album_artists: str = ""
    ) -> int:
        """Park pending songs that a queued album will deliver, and give the album their rank."""
        if not (album_title or "").strip():
            return 0
        cur = await self.conn.execute(
            "SELECT id, title, album, artists, priority FROM queue_jobs "
            "WHERE kind='song' AND status='pending' AND solo=0"
        )
        covered = [
            row
            for row in await cur.fetchall()
            if song_belongs_to_album(
                str(row["title"] or ""),
                str(row["album"] or ""),
                album_title,
                str(row["artists"] or ""),
                album_artists,
            )
        ]
        async with self.conn.together():
            for row in covered:
                await self.cover_job(int(row["id"]), album_job_id)
        return len(covered)

    async def cover_job(self, job_id: int, by_job_id: int) -> None:
        """Make a job wait for another one that will deliver the same track."""
        await self.conn.execute(
            "UPDATE queue_jobs SET status='waiting', covered_by=?, updated_at=? WHERE id=?",
            (int(by_job_id), _utc_now(), int(job_id)),
        )
        await self.conn.execute(
            "UPDATE queue_jobs SET priority=MIN(priority, "
            "(SELECT priority FROM queue_jobs WHERE id=?)) WHERE id=?",
            (int(job_id), int(by_job_id)),
        )
        await self.conn.commit()

    async def queue_playlist(self, url: str, name: str, source: str, song_ids: list[int]) -> int:
        """Queue one download for a whole playlist and park its queued songs until it has ended."""
        now = _utc_now()
        # Not claimable until its songs are parked: the worker shares this connection.
        cur = await self.conn.execute(
            "INSERT INTO queue_jobs (kind, query, title, dedupe_key, source, priority, next_try_at, "
            "created_at, updated_at) VALUES ('spotify_playlist', ?, ?, ?, ?, ?, ?, ?, ?)",
            (url, name, f"playlist:{url}", source, PRIORITY_BULK, _utc_in(60), now, now),
        )
        job_id = int(cur.lastrowid)
        await self.conn.executemany(
            "UPDATE queue_jobs SET status='waiting', covered_by=?, updated_at=? WHERE id=? AND status='pending'",
            [(job_id, now, int(song_id)) for song_id in song_ids],
        )
        await self.conn.execute("UPDATE queue_jobs SET next_try_at='' WHERE id=?", (job_id,))
        await self.conn.commit()
        return job_id

    async def _leave_playlist(self, job_id: int) -> bool:
        """Let a song somebody wants now go ahead alone, instead of waiting for its whole playlist."""
        cur = await self.conn.execute(
            "UPDATE queue_jobs SET status='pending', covered_by=0, solo=1 WHERE id=? AND status='waiting' "
            "AND covered_by IN (SELECT id FROM queue_jobs WHERE kind='spotify_playlist')",
            (int(job_id),),
        )
        await self.conn.commit()
        return (cur.rowcount or 0) > 0

    async def list_waiting_songs(self) -> list[dict[str, Any]]:
        cur = await self.conn.execute("SELECT * FROM queue_jobs WHERE status='waiting' ORDER BY id")
        return [dict(r) for r in await cur.fetchall()]

    async def waiting_titles(self) -> list[tuple[int, str]]:
        cur = await self.conn.execute("SELECT id, title FROM queue_jobs WHERE status='waiting' ORDER BY id")
        return [(int(r[0]), str(r[1])) for r in await cur.fetchall()]

    async def track_names(self, track_id: int) -> set[tuple[str, str]]:
        """The (normalized title, version tag) pairs under which ``find_archived`` finds this track."""
        cur = await self.conn.execute(
            "SELECT norm_title, version_tag FROM tracks WHERE id=? UNION "
            "SELECT a.norm_title, t.version_tag FROM track_aliases a JOIN tracks t ON t.id=a.track_id "
            "WHERE a.track_id=?",
            (int(track_id), int(track_id)),
        )
        return {(str(r[0]), str(r[1])) for r in await cur.fetchall()}

    async def release_waiting(self) -> int:
        """Requeue songs whose covering job has ended. They check the Archive first, then download alone."""
        cur = await self.conn.execute(
            "UPDATE queue_jobs SET status='pending', covered_by=0, solo=1, updated_at=? "
            "WHERE status='waiting' AND covered_by NOT IN "
            "(SELECT id FROM queue_jobs WHERE status IN ('pending', 'processing', 'archiving', 'waiting'))",
            (_utc_now(),),
        )
        await self.conn.commit()
        return cur.rowcount or 0

    async def enqueue_job(
        self,
        kind: str,
        query: str,
        title: str = "",
        artists: str = "",
        album: str = "",
        duration: int = 0,
        dedupe_key: str = "",
        source: str = "webhook",
        norm_title: str = "",
        norm_artist: str = "",
        version_tag: str = "",
        media_id: str = "",
        priority: int | None = None,
        store: str = "",
        detail: dict[str, Any] | None = None,
    ) -> tuple[str, int | None]:
        """Deduplicate against media_mappings, archived tracks, downloaded albums, and active queue jobs."""
        query, title, artists, album = clean_text(query, 2000), clean_text(title), clean_text(artists), clean_text(album)
        mid = clean_text(media_id, 128)
        if priority is None:
            priority = job_priority(source, kind)
        covering_id = 0

        if kind == "song":
            if mid:
                mapped = await self.get_media_mapping(mid)
                if mapped is not None and int(mapped["msg_id"]) > 0 and await self._is_playable(mapped, duration):
                    return "already_archived", int(mapped["track_id"] or mapped["msg_id"])
            existing = None
            if title:
                existing = await self.find_archived(title, artists, int(duration or 0))
            elif norm_title:
                existing = await self.find_matching_track(
                    norm_title, norm_artist, version_tag, int(duration or 0)
                )
            if existing is not None:
                return "already_archived", int(existing["id"])
        elif kind in {"album", "alac_album"}:
            prev_album = await self.has_downloaded_album(dedupe_key, album or title, artists)
            if prev_album is not None and not int(prev_album.get("partial") or 0):
                return "already_archived", 0

        if dedupe_key:
            cur = await self.conn.execute(
                "SELECT id, media_id, covered_by FROM queue_jobs WHERE dedupe_key=? "
                "AND status IN ('pending', 'processing', 'archiving', 'waiting') ORDER BY id LIMIT 1",
                (dedupe_key,),
            )
            active = await cur.fetchone()
            if active is not None:
                active_id = int(active["id"])
                await self.raise_priority(active_id, priority)
                covered_by = int(active["covered_by"] or 0)
                if covered_by and priority < PRIORITY_BULK and await self._leave_playlist(active_id):
                    covered_by = 0
                if covered_by:
                    await self.raise_priority(covered_by, priority)
                active_mid = str(active["media_id"] or "").strip()
                if not mid or mid == active_mid:
                    return "already_queued", active_id
                if not active_mid:
                    await self.conn.execute(
                        "UPDATE queue_jobs SET media_id=? WHERE id=?", (mid, active_id)
                    )
                    await self.conn.commit()
                    return "already_queued", active_id
                # Another BitChord entry for the same song: keep its media_id so it is mapped too.
                cur = await self.conn.execute(
                    "SELECT id FROM queue_jobs WHERE media_id=? AND status IN "
                    "('pending', 'processing', 'archiving', 'waiting') LIMIT 1",
                    (mid,),
                )
                if await cur.fetchone() is not None:
                    return "already_queued", active_id
                covering_id = covered_by or active_id

        if kind == "song" and not covering_id:
            album_job = await self.find_active_album_job(title or query, album, artists)
            if album_job is not None:
                covering_id = int(album_job["id"])

        now = _utc_now()
        cur = await self.conn.execute(
            """
            INSERT INTO queue_jobs (
                kind, query, title, artists, album, duration, media_id, dedupe_key,
                source, status, priority, covered_by, store, detail, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                kind,
                query,
                title,
                artists,
                album,
                int(duration or 0),
                mid,
                dedupe_key,
                source,
                "waiting" if covering_id else "pending",
                priority,
                covering_id,
                store,
                json.dumps(detail, ensure_ascii=False) if detail else "",
                now,
                now,
            ),
        )
        await self.conn.commit()
        new_id = int(cur.lastrowid)
        if covering_id:
            await self.raise_priority(covering_id, priority)
            return "already_queued", covering_id
        if kind in {"album", "alac_album"} and priority < PRIORITY_DISCOVERY:
            await self.cover_songs_with_album(new_id, album or title, artists)
        return "queued", new_id

    async def postpone_job(self, job_id: int, delay: float, error: str, count: bool = True) -> None:
        """Put a job back in the queue, to be claimed again after a pause. ``count`` uses up an attempt."""
        await self.conn.execute(
            "UPDATE queue_jobs SET status='pending', next_try_at=?, error=?, updated_at=?, "
            "attempts=MAX(attempts - ?, 0) WHERE id=?",
            (_utc_in(delay), error[:500], _utc_now(), 0 if count else 1, int(job_id)),
        )
        await self.conn.commit()

    async def leave_to_other_bot(self, job_id: int, store: str) -> None:
        """Put an album back in the queue for the bot of the other store. This uses up no attempt."""
        await self.conn.execute("UPDATE queue_jobs SET store=? WHERE id=?", (store, int(job_id)))
        await self.postpone_job(job_id, 0.0, "", count=False)

    async def set_job_names(self, job_id: int, title: str, artists: str, duration: int) -> None:
        """Name a job that was only a link until now."""
        await self.conn.execute(
            "UPDATE queue_jobs SET title=?, artists=?, duration=? WHERE id=?",
            (clean_text(title), clean_text(artists), int(duration), int(job_id)),
        )
        await self.conn.commit()

    async def raise_priority(self, job_id: int, priority: int) -> None:
        """Move a job forward. Never moves it back."""
        await self.conn.execute(
            "UPDATE queue_jobs SET priority=? WHERE id=? AND priority>?",
            (int(priority), int(job_id), int(priority)),
        )
        await self.conn.commit()

    async def get_job(self, job_id: int) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM queue_jobs WHERE id=?", (int(job_id),))
        row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def list_jobs_with_status(self, status: str) -> list[dict[str, Any]]:
        cur = await self.conn.execute(
            "SELECT * FROM queue_jobs WHERE status=? ORDER BY priority, id", (status,)
        )
        return [dict(r) for r in await cur.fetchall()]

    async def set_job_detail(self, job_id: int, detail: dict[str, Any]) -> None:
        await self.conn.execute(
            "UPDATE queue_jobs SET detail=? WHERE id=?",
            (json.dumps(detail, ensure_ascii=False), int(job_id)),
        )
        await self.conn.commit()

    async def count_pending_jobs(
        self,
        allowed_kinds: tuple[str, ...] | None = None,
        max_priority: int | None = None,
    ) -> int:
        clauses = ["status='pending'"]
        params: list[Any] = []
        if allowed_kinds:
            clauses.append(f"kind IN ({','.join('?' for _ in allowed_kinds)})")
            params.extend(allowed_kinds)
        if max_priority is not None:
            clauses.append("priority <= ?")
            params.append(int(max_priority))
        cur = await self.conn.execute(
            f"SELECT COUNT(*) AS c FROM queue_jobs WHERE {' AND '.join(clauses)}",
            tuple(params),
        )
        row = await cur.fetchone()
        return int(row["c"] or 0) if row is not None else 0

    async def add_discovery_songs(self, songs: list[tuple[str, str, int]]) -> None:
        """Songs an album lacks. They have no YouTube ID, so none is a start for a search (read=1)."""
        await self.conn.executemany(
            "INSERT INTO discovery_songs(key, video_id, title, artists, duration, read, soon) VALUES(?, '', ?, ?, ?, 1, 1) "
            "ON CONFLICT(key) DO UPDATE SET soon=1",
            [(make_dedupe_key(title, artists), title, artists, int(duration)) for title, artists, duration in songs],
        )
        await self.commit()

    async def requested_work_due(self) -> bool:
        """Is a song, album or playlist that someone asked for ready to start?"""
        cur = await self.conn.execute(
            "SELECT 1 FROM queue_jobs WHERE status='pending' AND next_try_at <= ? AND priority < ? LIMIT 1",
            (_utc_now(), PRIORITY_DISCOVERY),
        )
        return await cur.fetchone() is not None

    async def claim_next_job(
        self,
        allowed_kinds: tuple[str, ...] | None = None,
        max_priority: int | None = None,
        album_stores: tuple[str, ...] | None = None,
    ) -> dict[str, Any] | None:
        rows = await self.claim_next_jobs(
            limit=1, allowed_kinds=allowed_kinds, max_priority=max_priority, album_stores=album_stores
        )
        return rows[0] if rows else None

    async def claim_next_jobs(
        self,
        limit: int = 5,
        allowed_kinds: tuple[str, ...] | None = None,
        max_priority: int | None = None,
        album_stores: tuple[str, ...] | None = None,
    ) -> list[dict[str, Any]]:
        """Atomically claim up to ``limit`` pending jobs, best priority first, then oldest first."""
        cap = max(1, min(int(limit or 1), 20))
        clauses = ["status='pending'", "next_try_at <= ?"]
        params: list[Any] = [_utc_now()]
        if allowed_kinds:
            clauses.append(f"kind IN ({','.join('?' for _ in allowed_kinds)})")
            params.extend(allowed_kinds)
        if max_priority is not None:
            clauses.append("priority <= ?")
            params.append(int(max_priority))
        if album_stores is not None:
            clauses.append(f"(kind != 'album' OR store IN ({','.join('?' for _ in album_stores)}))")
            params.extend(album_stores)
        params.append(cap)
        cur = await self.conn.execute(
            f"SELECT * FROM queue_jobs WHERE {' AND '.join(clauses)} "
            # One command that brings many songs goes before single songs of the same rank.
            # Albums that only one bot has don't wait behind those that either can fetch.
            "ORDER BY priority, kind='spotify_playlist' DESC, (kind='album' AND store='apple') DESC, id LIMIT ?",
            tuple(params),
        )
        rows = await cur.fetchall()
        if not rows:
            return []
        now = _utc_now()
        ids = [int(r["id"]) for r in rows]
        id_placeholders = ",".join("?" for _ in ids)
        await self.conn.execute(
            f"UPDATE queue_jobs SET status='processing', attempts=attempts+1, updated_at=? "
            f"WHERE id IN ({id_placeholders})",
            (now, *ids),
        )
        await self.conn.commit()
        claimed: list[dict[str, Any]] = []
        for row in rows:
            result = dict(row)
            result["status"] = "processing"
            result["attempts"] = int(result["attempts"]) + 1
            result["updated_at"] = now
            claimed.append(result)
        return claimed

    async def complete_job(
        self, job_id: int, status: str, bot_used: str = "", error: str = ""
    ) -> None:
        async with self.conn.together():
            await self.conn.execute(
                "UPDATE queue_jobs SET status=?, bot_used=?, error=?, updated_at=? WHERE id=?",
                (status, bot_used, error, _utc_now(), int(job_id)),
            )
            await self.conn.commit()
            if status in _FINAL_STATUSES:
                await self.release_waiting()

    async def cancel_job(self, job_id: int) -> bool:
        now = _utc_now()
        cur = await self.conn.execute(
            "UPDATE queue_jobs SET status='cancelled', updated_at=? "
            "WHERE id=? AND status IN ('pending', 'waiting')",
            (now, int(job_id)),
        )
        await self.conn.commit()
        await self.release_waiting()
        return (cur.rowcount or 0) > 0

    async def retry_job(self, job_id: int) -> bool:
        now = _utc_now()
        if await self.retry_failed_copies(job_id):
            # The bot already delivered these tracks; only the copy has to be repeated.
            await self.conn.execute(
                "UPDATE queue_jobs SET status='archiving', error='', updated_at=? WHERE id=?",
                (now, int(job_id)),
            )
            await self.conn.commit()
            return True
        cur = await self.conn.execute(
            "UPDATE queue_jobs SET status='pending', error='', attempts=0, next_try_at='', updated_at=? "
            "WHERE id=? AND status IN ('failed', 'cancelled')",
            (now, int(job_id)),
        )
        await self.conn.commit()
        return (cur.rowcount or 0) > 0

    async def retry_all_failed(self) -> int:
        failed = await self.list_jobs_with_status("failed")
        for job in failed:
            await self.retry_job(int(job["id"]))
        return len(failed)

    async def cancel_all_pending(self) -> int:
        now = _utc_now()
        cur = await self.conn.execute(
            "UPDATE queue_jobs SET status='cancelled', updated_at=? WHERE status IN ('pending', 'waiting')",
            (now,),
        )
        await self.conn.commit()
        return cur.rowcount or 0

    async def clear_failed_jobs(self) -> int:
        cur = await self.conn.execute("DELETE FROM queue_jobs WHERE status='failed'")
        await self.conn.commit()
        return cur.rowcount or 0

    async def delete_job(self, job_id: int) -> bool:
        cur = await self.conn.execute(
            "DELETE FROM queue_jobs WHERE id=? AND status NOT IN ('processing', 'archiving')",
            (int(job_id),),
        )
        await self.conn.commit()
        await self.release_waiting()
        return (cur.rowcount or 0) > 0

    async def edit_and_retry_job(
        self,
        job_id: int,
        *,
        query: str = "",
        title: str = "",
        artists: str | None = None,
        album: str = "",
        kind: str = "",
        dedupe_key: str = "",
    ) -> dict[str, Any] | None:
        """Update a failed/cancelled job's names (or direct URL) and re-queue it as pending."""
        cur = await self.conn.execute(
            "SELECT * FROM queue_jobs WHERE id=? AND status IN ('failed', 'cancelled') LIMIT 1",
            (int(job_id),),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        new_kind = (kind or str(row["kind"])).strip()
        new_title = title.strip() if title.strip() else str(row["title"] or "")
        new_artists = str(row["artists"] or "") if artists is None else artists.strip()
        new_album = album.strip() if album.strip() else str(row["album"] or "")
        new_query = query.strip() if query.strip() else (
            f"{new_title} {new_artists}".strip() if new_title else str(row["query"])
        )
        now = _utc_now()
        await self.conn.execute(
            "UPDATE queue_jobs SET kind=?, query=?, title=?, artists=?, album=?, dedupe_key=?, store='', "
            "status='pending', error='', attempts=0, next_try_at='', updated_at=? WHERE id=?",
            (
                new_kind, new_query, new_title, new_artists, new_album,
                dedupe_key or str(row["dedupe_key"] or ""), now, int(job_id),
            ),
        )
        await self.conn.commit()
        cur2 = await self.conn.execute("SELECT * FROM queue_jobs WHERE id=? LIMIT 1", (int(job_id),))
        updated = await cur2.fetchone()
        return dict(updated) if updated is not None else None

    async def clear_finished_jobs(self) -> int:
        """Forget finished jobs. Failed ones stay until they are dealt with."""
        cur = await self.conn.execute(
            "DELETE FROM queue_jobs WHERE status IN ('done', 'skipped', 'cancelled', 'partial')"
        )
        await self.conn.commit()
        return cur.rowcount or 0

    async def count_jobs(self, status: str) -> int:
        cur = await self.conn.execute(
            "SELECT COUNT(*) AS c FROM queue_jobs WHERE status=?", (status,)
        )
        row = await cur.fetchone()
        return int(row["c"] or 0)

    async def list_failed_jobs(
        self,
        limit: int = 200,
        kind_filter: str = "",
        search: str = "",
    ) -> list[dict[str, Any]]:
        clauses = ["status='failed'"]
        params: list[Any] = []
        kf = (kind_filter or "").strip().lower()
        if kf == "songs":
            clauses.append("kind IN ('song', 'tidal_url', 'qobuz_url', 'apple_url')")
        elif kf == "albums":
            clauses.append("kind IN ('album', 'alac_album')")
        q = (search or "").strip()
        if q:
            like = f"%{q}%"
            clauses.append("(query LIKE ? OR title LIKE ? OR artists LIKE ? OR album LIKE ? OR error LIKE ?)")
            params.extend([like, like, like, like, like])
        params.append(max(1, min(int(limit or 200), 500)))
        cur = await self.conn.execute(
            f"SELECT * FROM queue_jobs WHERE {' AND '.join(clauses)} ORDER BY updated_at DESC, id DESC LIMIT ?",
            tuple(params),
        )
        return [dict(r) for r in await cur.fetchall()]

    async def count_finished_jobs(self) -> int:
        cur = await self.conn.execute(
            "SELECT COUNT(*) AS c FROM queue_jobs WHERE status IN ('done', 'skipped', 'partial', 'cancelled')"
        )
        return int((await cur.fetchone())["c"] or 0)

    async def playlist_progress(self, job_id: int) -> tuple[int, int]:
        """How many songs wait for a playlist download, and how many of them have arrived."""
        cur = await self.conn.execute(
            "SELECT COUNT(*) AS n, SUM(status IN ('done', 'skipped')) AS arrived FROM queue_jobs WHERE covered_by=?",
            (int(job_id),),
        )
        row = await cur.fetchone()
        return int(row["n"] or 0), int(row["arrived"] or 0)

    async def list_queue(self, limit: int = 100, view: str = "") -> list[dict[str, Any]]:
        where = {
            "active": "WHERE status IN ('processing', 'archiving', 'pending', 'waiting')",
            "finished": "WHERE status IN ('done', 'skipped', 'partial', 'cancelled')",
        }.get(view, "")
        if view == "finished":  # newest first, without sorting the whole history
            cur = await self.conn.execute(f"SELECT * FROM queue_jobs {where} ORDER BY id DESC LIMIT ?", (limit,))
            return [dict(r) for r in await cur.fetchall()]
        cur = await self.conn.execute(
            f"""
            SELECT * FROM queue_jobs {where}
            ORDER BY
                CASE status
                    WHEN 'processing' THEN 0
                    WHEN 'archiving' THEN 1
                    WHEN 'pending' THEN 2
                    WHEN 'waiting' THEN 2
                    ELSE 3
                END,
                CASE WHEN status IN ('pending', 'waiting') THEN priority ELSE 0 END,
                CASE WHEN status IN ('processing', 'archiving', 'pending', 'waiting') THEN id ELSE -id END
            LIMIT ?
            """,
            (limit,),
        )
        return [dict(r) for r in await cur.fetchall()]
