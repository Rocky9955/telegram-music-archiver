"""Finds the real artist of old files that name a store, 'Tidal' or 'Qobuz', in its place.

A bot once uploaded them that way. BitChord then asks for a song by its artist and the Archive seems not
to have it. M4A files still carry the right name inside, close to the start, so a small part of each is
enough. FLAC files from that time only tell their exact length. ``unnamed`` lists them with it, so that
they can be looked up elsewhere, and ``correct_artists`` takes the names.
"""
from __future__ import annotations

import asyncio
import json
import re
import struct
from typing import Any

from db import Database
from harvester import Harvester, LogBuffer
from parser import clean_text, names_a_store, nfkc


def read_m4a_names(head: bytes) -> dict[str, str]:
    """Title, artist and album from the first part of an M4A file. Empty when they aren't in it."""
    start = head.find(b"ilst")
    names: dict[str, str] = {}
    if start < 4:
        return names
    end = min(len(head), start - 4 + struct.unpack(">I", head[start - 4 : start])[0])
    at = start + 4
    while at + 24 <= end:
        size, kind = struct.unpack(">I4s", head[at : at + 8])
        key = {b"\xa9nam": "title", b"\xa9ART": "artist", b"aART": "album_artist", b"\xa9alb": "album"}.get(kind)
        if size < 8 or at + size > end:
            break
        if key and head[at + 12 : at + 16] == b"data":
            length = struct.unpack(">I", head[at + 8 : at + 12])[0]
            names[key] = clean_text(head[at + 24 : at + 8 + length].decode("utf-8", "replace"))
        at += size
    return names


def same_title(inside: str, outside: str) -> bool:
    """The bot cut long titles off, and wrote '_' for signs that a file name can't have."""
    a, b = (re.sub(r"[\W_]+", "", nfkc(title).lower()) for title in (inside, outside))
    return bool(a and b) and (a == b or len(outside) >= 60 and a.startswith(b))


def read_flac_seconds(head: bytes) -> float:
    """The exact length of a FLAC file from its first 26 bytes, or 0."""
    if len(head) < 26 or head[:4] != b"fLaC" or head[4] & 127:
        return 0.0
    numbers = int.from_bytes(head[18:26], "big")  # 20 bits rate, 3 channels, 5 depth, 36 samples
    rate = numbers >> 44
    return round((numbers & (1 << 36) - 1) / rate, 3) if rate else 0.0


class ArtistRepair:
    HEAD = 128 * 1024  # the names come before the cover
    FLAC_HEAD = 4096
    GAP_SECONDS = 1.0
    START_SECONDS = 600.0  # by then a backup has been saved
    RETRY_SECONDS = 60.0
    DONE = "artists_read_from_files"
    LENGTHS = "exact_lengths"

    def __init__(self, db: Database, harvester: Harvester, logs: LogBuffer) -> None:
        self.db = db
        self.harvester = harvester
        self.logs = logs
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="artist-repair")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _run(self) -> None:
        wait = self.START_SECONDS
        while not await self.db.get_meta(self.DONE):
            await asyncio.sleep(wait)
            wait = self.RETRY_SECONDS
            if self.harvester.client is None or not self.harvester.config_mgr.config.archive_channel_id:
                continue
            try:
                await self.read_files()
            except Exception as exc:
                self.logs.warn("library", f"Reading artists from files stopped, it goes on in a minute: {exc!r}")

    async def read_files(self) -> int:
        """Look into every file with a store for an artist. What was found is kept at once, so nothing is done twice."""
        corrected = 0
        lengths = await self._lengths()
        unread = [t for t in await self._unnamed() if str(t["id"]) not in lengths]
        for track in unread:
            while self.harvester.is_busy():
                await asyncio.sleep(1.0)
            flac = track["file_name"].lower().endswith(".flac")
            head = await self._head(track["archive_msg_id"], self.FLAC_HEAD if flac else self.HEAD)
            if flac:
                lengths[str(track["id"])] = read_flac_seconds(head)
                await self.db.set_meta(self.LENGTHS, json.dumps(lengths, separators=(",", ":")))
                await asyncio.sleep(self.GAP_SECONDS)
                continue
            names = read_m4a_names(head)
            artist = names.get("artist") or names.get("album_artist") or ""
            if artist and same_title(names.get("title", ""), track["title"]):
                corrected += await self.db.correct_artists([{"id": track["id"], "artist": artist, "album": names.get("album")}])
            await asyncio.sleep(self.GAP_SECONDS)
        await self.db.set_meta(self.DONE, "1")
        if unread:
            self.logs.info("library", f"Looked into {len(unread)} files that name a store: {corrected} gave their real artist.")
        return corrected

    async def _unnamed(self) -> list[dict[str, Any]]:
        return [t for t in await self.db.tracks_named_after_stores() if names_a_store(t["artist"], t["caption"])]

    async def _lengths(self) -> dict[str, float]:
        return dict(json.loads(await self.db.get_meta(self.LENGTHS) or "{}"))

    async def unnamed(self) -> list[dict[str, Any]]:
        """The files that still name a store, with their exact length in seconds when it is known."""
        lengths = await self._lengths()
        keep = ("id", "archive_msg_id", "title", "artist", "album", "duration", "file_name")
        return [{**{k: t[k] for k in keep}, "seconds": lengths.get(str(t["id"]), 0)} for t in await self._unnamed()]

    async def _head(self, msg_id: int, size: int) -> bytes:
        client: Any = self.harvester.client
        message = await client.get_messages(self.harvester.config_mgr.config.archive_channel_id, ids=int(msg_id))
        if message is None or getattr(message, "document", None) is None:
            return b""
        head = b""
        async for chunk in client.iter_download(message.document, request_size=size, limit=1):
            head += bytes(chunk)
        return head
