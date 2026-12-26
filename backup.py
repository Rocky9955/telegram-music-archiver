"""Keeps copies of the database in the owner's Saved Messages, one for each of the last seven days.

The songs themselves are safe in the Archive. What only the database knows is which BitChord song each
of them belongs to, the names they are known by, and what Discovery has learned. Logins and keys are in
another file and are never part of a backup.
"""
from __future__ import annotations

import asyncio
import gzip
import re
import sqlite3
import time
import zlib
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from config import ConfigManager
from db import Database
from harvester import LogBuffer, call_with_flood_wait

INDIA = timezone(timedelta(hours=5, minutes=30))
CHAT = "me"  # Saved Messages
TAG = "archiverbackup"
NAME_RE = re.compile(r"archiver-backup-(\d{4}-\d\d-\d\d)\.db\.gz")
SONGS_RE = re.compile(r"([\d,]+) songs")


class BackupError(Exception):
    """The text is shown on the dashboard."""


class Backup:
    AT = (8, 10)  # in India, when Discovery's night is over
    KEEP_DAYS = 7
    CHECK_SECONDS = 60.0
    RETRY_SECONDS = 1800.0
    CPU_SHARE = 0.08  # free hosting stops a server that computes for too long at a time
    CHUNK = 1 << 20
    MAX_BYTES = 2 << 30

    def __init__(
        self,
        config_mgr: ConfigManager,
        db: Database,
        logs: LogBuffer,
        get_client: Callable[[], Any],
        replace_database: Callable[[Path], Awaitable[None]],
    ) -> None:
        self.config_mgr = config_mgr
        self.db = db
        self.logs = logs
        self.get_client = get_client
        self.replace_database = replace_database
        self.state = ""  # "saving" or "restoring" while it does that
        self.problem = ""
        self._items: list[dict[str, Any]] | None = None
        self._retry_at = 0.0
        self._loop_task: asyncio.Task[None] | None = None
        self._job: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._loop_task is None or self._loop_task.done():
            self._loop_task = asyncio.create_task(self._loop(), name="backup")

    async def stop(self) -> None:
        tasks = [t for t in (self._loop_task, self._job) if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._loop_task = self._job = None

    def _now(self) -> datetime:
        return datetime.now(INDIA)

    async def _loop(self) -> None:
        while True:
            await asyncio.sleep(self.CHECK_SECONDS)
            try:
                if await self._due():
                    await self._begin("saving", self._save(by_hand=False))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logs.error("backup", f"The backup check failed: {exc!r}")

    async def _due(self) -> bool:
        now = self._now()
        return (
            not self.state
            and time.monotonic() >= self._retry_at
            and (now.hour, now.minute) >= self.AT
            and self.get_client() is not None
            and bool(self.config_mgr.config.archive_channel_id)
            and await self.db.get_meta("backup_day") != now.date().isoformat()
        )

    def _begin(self, state: str, work: Any) -> asyncio.Task[None]:
        """Do one thing at a time, and remember for the dashboard how it went."""
        if self.state:
            work.close()
            raise BackupError("A backup is being saved or restored already.")
        self.state = state

        async def run() -> None:
            try:
                await work
                self.problem = ""
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._retry_at = time.monotonic() + self.RETRY_SECONDS
                self.problem = str(exc) if isinstance(exc, BackupError) else f"It didn't work: {exc}"
                self.logs.error("backup", f"{'Backup' if state == 'saving' else 'Restoring'} failed: {exc!r}")
            finally:
                self.state = ""

        self._job = asyncio.create_task(run(), name=f"backup-{state}")
        return self._job

    # ── For the dashboard ─────────────────────────────────────────────────────

    def status(self) -> dict[str, Any]:
        return {"state": self.state, "problem": self.problem}

    async def overview(self) -> dict[str, Any]:
        problem = self.problem
        if self._items is None and not self.state and self.get_client() is not None:
            try:
                await self._list()
            except Exception as exc:
                problem = problem or f"The backups couldn't be listed: {exc}"
        return {**self.status(), "problem": problem, "items": self._items or []}

    def save_now(self) -> None:
        self._begin("saving", self._save(by_hand=True))

    def restore(self, msg_id: int) -> None:
        self._begin("restoring", self._restore(int(msg_id)))

    # ── Saving ────────────────────────────────────────────────────────────────

    def _client(self) -> Any:
        client = self.get_client()
        if client is None:
            raise BackupError("Telegram isn't connected.")
        return client

    async def _list(self) -> list[dict[str, Any]]:
        """The backups in Saved Messages, newest first. Nothing else there is ever touched."""
        found = []
        async for message in self._client().iter_messages(CHAT, search=TAG, limit=100):
            if item := self._item(message):
                found.append(item)
        known = {i["id"] for i in found}
        # A message that was sent a moment ago may not be searchable yet.
        found += [i for i in self._items or () if i["id"] not in known and time.time() - i["at"] < 300]
        self._items = sorted(found, key=lambda i: -i["id"])
        return self._items

    @staticmethod
    def _item(message: Any) -> dict[str, Any] | None:
        file = getattr(message, "file", None)
        name = NAME_RE.fullmatch(str(getattr(file, "name", "") or ""))
        songs = SONGS_RE.search(str(getattr(message, "message", "") or ""))
        if name is None or songs is None:
            return None
        return {
            "id": int(message.id), "day": name[1], "songs": int(songs[1].replace(",", "")),
            "size": int(file.size or 0), "at": int(message.date.timestamp()),
        }

    async def _save(self, by_hand: bool) -> None:
        client = self._client()
        today = self._now().date()
        songs = (await self.db.get_library_stats())["total"]
        items = await self._list()
        if not by_hand and items and songs < items[0]["songs"] // 2:
            # Most likely a new server. In a week its small backups would have pushed out the good ones.
            raise BackupError(
                f"Not saved: there are {songs:,} songs here, but {items[0]['songs']:,} in the last backup. "
                "Restore that one, or press Back up now if this is right."
            )
        folder = self.config_mgr.data_dir
        packed = folder / f"archiver-backup-{today.isoformat()}.db.gz"
        copy = folder / "backup.tmp"
        try:
            await asyncio.to_thread(self._pack, copy, packed)
            size = packed.stat().st_size
            kept = await asyncio.to_thread(self._unpack, packed, copy)
            if kept < songs:
                raise BackupError(f"Not sent: the new backup has only {kept:,} of {songs:,} songs.")
            message = await call_with_flood_wait(
                client.send_file, CHAT, str(packed), force_document=True, silent=True,
                caption=f"Backup of the music archiver, {today.day} {today:%B %Y}\n{songs:,} songs\n#{TAG}",
                max_wait=self.config_mgr.config.max_flood_wait, logs=self.logs,
            )
        finally:
            for file in (copy, packed):
                file.unlink(missing_ok=True)
        item = self._item(message)
        if item is None or item["size"] != size:
            raise BackupError("Telegram didn't keep the file as it was sent.")
        self._items = [item, *(i for i in items if i["id"] != item["id"])]
        await self.db.set_meta("backup_day", today.isoformat())
        self.logs.info("backup", f"Checked and saved {songs:,} songs to Saved Messages ({item['size'] / 1e6:.1f} MB).")
        await self._tidy(client)

    async def _tidy(self, client: Any) -> None:
        """Keep the newest backup of each of the last days."""
        days: dict[str, int] = {}
        for item in self._items or ():
            days.setdefault(item["day"], item["id"])
        keep = {days[day] for day in sorted(days, reverse=True)[: self.KEEP_DAYS]}
        old = [i["id"] for i in self._items or () if i["id"] not in keep]
        if old:
            await client.delete_messages(CHAT, old)
            self._items = [i for i in self._items or () if i["id"] in keep]

    def _pack(self, copy: Path, packed: Path) -> None:
        """Runs in a thread, with pauses, while the server goes on writing to the database."""
        copy.unlink(missing_ok=True)
        source, target = sqlite3.connect(self.db.db_path, timeout=30), sqlite3.connect(copy)
        try:
            # With a transaction open, all pages are of the same moment, whatever is saved meanwhile.
            source.execute("BEGIN")
            source.execute("SELECT COUNT(*) FROM meta").fetchone()
            source.backup(target, pages=256, sleep=0.05)
            source.execute("COMMIT")
        finally:
            target.close()
            source.close()
        with open(copy, "rb") as plain, gzip.open(packed, "wb", compresslevel=6) as out:
            while True:
                used = time.thread_time()
                if not (chunk := plain.read(self.CHUNK)):
                    return
                out.write(chunk)
                time.sleep((time.thread_time() - used) * (1 / self.CPU_SHARE - 1))

    # ── Restoring ─────────────────────────────────────────────────────────────

    async def _restore(self, msg_id: int) -> None:
        client = self._client()
        message = await client.get_messages(CHAT, ids=msg_id)
        item = self._item(message) if message is not None else None
        if item is None:
            self._items = None
            raise BackupError("This backup isn't in Saved Messages any more.")
        folder = self.config_mgr.data_dir
        packed, restored = folder / "restore.tmp.gz", folder / "restore.tmp"
        try:
            await client.download_media(message, file=str(packed))
            await asyncio.to_thread(self._unpack, packed, restored)
            await self.replace_database(restored)
        finally:
            for file in (packed, restored):
                file.unlink(missing_ok=True)
        await self.db.set_meta("backup_day", self._now().date().isoformat())
        self.logs.info("backup", f"Restored the backup of {item['day']} with {item['songs']:,} songs.")

    def _unpack(self, packed: Path, restored: Path) -> int:
        """Unpack a backup and make sure that it is whole. Returns the number of songs in it."""
        restored.unlink(missing_ok=True)
        try:
            with gzip.open(packed, "rb") as source, open(restored, "wb") as out:
                while chunk := source.read(self.CHUNK):
                    out.write(chunk)
                    if out.tell() > self.MAX_BYTES:
                        raise BackupError("This file is too large to be a backup.")
            db = sqlite3.connect(restored)
            try:
                whole = db.execute("PRAGMA quick_check").fetchone()[0] == "ok"
                db.execute("SELECT archive_msg_id, norm_title FROM tracks LIMIT 1")
                songs = int(db.execute("SELECT COUNT(*) FROM tracks").fetchone()[0])
                db.execute("SELECT media_id, msg_id FROM media_mappings LIMIT 1")
                if whole:
                    # What was under way on that day is long over, and may be in the Archive by now.
                    db.execute("DELETE FROM queue_jobs WHERE status IN ('pending', 'processing', 'archiving', 'waiting')")
                    db.execute("DELETE FROM pending_copies")
                    db.execute("UPDATE discovery_songs SET state='new', job_id=0 WHERE state='asked'")
                    db.commit()
            finally:
                db.close()
        except (OSError, EOFError, zlib.error, sqlite3.Error) as exc:
            raise BackupError(f"This backup can't be read, so nothing was changed ({exc}).") from exc
        if not whole:
            raise BackupError("This backup is damaged, so nothing was changed.")
        return songs
