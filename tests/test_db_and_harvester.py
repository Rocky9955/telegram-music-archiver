from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer


class FakeDoc:
    def __init__(self, file_name: str, mime_type: str, title: str, performer: str, duration: int, size: int = 20_000_000):
        self.mime_type = mime_type
        self.size = size
        self.attributes = [
            SimpleNamespace(file_name=file_name),
            SimpleNamespace(title=title, performer=performer, duration=duration),
        ]


class FakeClient:
    def __init__(self, history: list | None = None):
        self.forwarded: list[dict] = []
        self.sent_files: list[dict] = []
        self.deleted: list[tuple] = []
        self._next_id = 1000
        self._history = history or []
        self.entities = {
            "@my_backup_bot": SimpleNamespace(id=111),
            "@my_apple_bot": SimpleNamespace(id=222),
            "@my_lossless_bot": SimpleNamespace(id=333),
        }

    async def get_entity(self, handle: str):
        return self.entities[handle]

    def add_event_handler(self, *args, **kwargs):
        pass

    def remove_event_handler(self, *args, **kwargs):
        pass

    async def forward_messages(self, entity, messages, from_peer=None, drop_author=False):
        self._next_id += 1
        self.forwarded.append(
            {"entity": entity, "msg_id": messages, "from_peer": from_peer, "drop_author": drop_author}
        )
        return SimpleNamespace(id=self._next_id)

    async def send_file(self, entity, file=None, caption="", formatting_entities=None):
        self._next_id += 1
        self.sent_files.append({"entity": entity, "file": file, "caption": caption})
        return SimpleNamespace(id=self._next_id)

    async def get_messages(self, entity, limit=20):
        return list(self._history)[:limit]

    async def delete_messages(self, entity, message_ids):
        self.deleted.append((entity, message_ids))

    async def iter_messages(self, entity):
        for m in self._history:
            yield m


def _make_msg(
    msg_id: int,
    chat_id: int,
    sender_id: int,
    file_name: str,
    mime: str,
    caption: str,
    title: str,
    artist: str,
    duration: int,
    reply_to_msg_id: int | None = None,
):
    return SimpleNamespace(
        id=msg_id,
        chat_id=chat_id,
        sender_id=sender_id,
        reply_to_msg_id=reply_to_msg_id,
        document=FakeDoc(file_name, mime, title, artist, duration),
        raw_text=caption,
        entities=[],
        media=object(),
    )


@pytest.mark.asyncio
async def test_harvester_archive_upgrade_and_filters(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(
        download_group_1_id=-1001,
        download_group_2_id=-1002,
        archive_channel_id=-1009,
    )
    db = Database(cfg.db_path)
    await db.init()
    logs = LogBuffer()
    wake = asyncio.Event()
    client = FakeClient()
    harvester = Harvester(cfg, db, logs, wake)
    await harvester.attach(client)

    try:
        # 1. Non-bot user upload is ignored
        m_user = _make_msg(1, -1001, 999, "song.flac", "audio/flac", "", "Song", "Artist", 200)
        assert await harvester.process_group_message(m_user) == "ignored_non_bot"

        # 2. Lossy AAC from @my_apple_bot is rejected
        m_aac = _make_msg(2, -1001, 222, "song.m4a", "audio/mp4", "Quality: 256kbps AAC", "Song", "Artist", 200)
        assert await harvester.process_group_message(m_aac) == "rejected"

        # 3. 16-bit FLAC from @my_backup_bot (triggered by another group member!) is archived with drop_author=True
        m_16 = _make_msg(
            3, -1002, 111, "odoriko.flac", "audio/flac",
            "𝙎𝙊𝙉𝙂 ➺ odoriko\n𝘼𝙍𝙏𝙄𝙎𝙏 ➺ Vaundy\n𝘽𝙄𝙏𝙍𝘼𝙏𝙀 ➺ FLAC 16-bit / 44.1\nkHz",
            "odoriko", "Vaundy", 229,
        )
        assert await harvester.process_group_message(m_16) == "archived"
        assert client.forwarded[-1]["drop_author"] is True
        first_archive_id = 1001

        # 4. Duplicate same quality (within ±3s duration tolerance) is skipped
        m_dup = _make_msg(
            4, -1001, 333, "odoriko.flac", "audio/flac",
            "Quality: 16bit-44.1kHz FLAC",
            "odoriko", "Vaundy", 231,
        )
        assert await harvester.process_group_message(m_dup) == "duplicate"
        assert len(client.forwarded) == 1

        # 5. Higher quality (24-bit/48kHz) copies FIRST, deletes old msg, updates SQLite
        m_24 = _make_msg(
            5, -1001, 333, "odoriko.flac", "audio/flac",
            "Quality: 24bit-48kHz FLAC",
            "odoriko", "Vaundy", 230,
        )
        assert await harvester.process_group_message(m_24) == "upgraded"
        assert len(client.forwarded) == 2
        assert client.deleted == [(-1009, first_archive_id)]
        stats = await db.get_library_stats()
        assert stats["total"] == 1 and stats["hires"] == 1

        # 6. Live version with same base title stays separate
        m_live = _make_msg(
            6, -1001, 222, "odoriko_live.m4a", "audio/mp4",
            "Track: odoriko (Live)\nQuality: 24bit-96kHz ALAC",
            "odoriko (Live)", "Vaundy", 230,
        )
        assert await harvester.process_group_message(m_live) == "archived"
        assert (await db.get_library_stats())["total"] == 2
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_archive_history_scan_idempotent(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(archive_channel_id=-1009)
    db = Database(cfg.db_path)
    await db.init()
    hist = [
        _make_msg(50, -1009, 111, "a.flac", "audio/flac", "FLAC 24-bit / 96 kHz", "Track A", "Artist A", 180),
        _make_msg(51, -1009, 222, "b.m4a", "audio/mp4", "Quality: 16bit-44.1kHz ALAC", "Track B", "Artist B", 210),
    ]
    harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
    await harvester.attach(FakeClient(history=hist))
    try:
        res1 = await harvester.scan_archive(force=False)
        assert res1["indexed"] == 2
        res2 = await harvester.scan_archive(force=False)
        assert res2.get("skipped") is True
        res3 = await harvester.scan_archive(force=True)
        assert res3["indexed"] == 2
        assert (await db.get_library_stats())["total"] == 2
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_alac_captionless_album_batch_inherits_header(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(download_group_1_id=-1001, archive_channel_id=-1009)
    db = Database(cfg.db_path)
    await db.init()

    # Cover photo posted by @my_apple_bot replying to cmd_msg_id=500 (lossless ALAC album)
    cover_alac = SimpleNamespace(
        id=501,
        chat_id=-1001,
        sender_id=222,
        reply_to_msg_id=500,
        document=None,
        raw_text=(
            "Album: FutureSex/LoveSounds [2006] by Justin Timberlake\n"
            "Quality: 16bit-44.1kHz ALAC\n"
            "Total Tracks: 12 [Tracklist]\n"
            "File Size: 461.18 MB\n"
            "Platform: Apple Music"
        ),
    )
    # Cover photo for a lossy AAC album (cmd_msg_id=600) — must still reject!
    cover_aac = SimpleNamespace(
        id=601,
        chat_id=-1001,
        sender_id=222,
        reply_to_msg_id=600,
        document=None,
        raw_text="Album: Lossy Album [2025] by Artist\nQuality: 256kbps AAC\nPlatform: Apple Music",
    )
    # Mid-album restart cover photo in chat history (cmd_msg_id=700)
    cover_history = SimpleNamespace(
        id=701,
        chat_id=-1001,
        sender_id=222,
        reply_to_msg_id=700,
        document=None,
        raw_text="Album: Hi-Res Album [2026] by Artist\nQuality: 24bit-96kHz ALAC\nPlatform: Apple Music",
    )

    client = FakeClient(history=[cover_history])
    harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
    await harvester.attach(client)
    try:
        assert await harvester.process_group_message(cover_alac) == "ignored_not_media"

        t1 = _make_msg(
            502, -1001, 222, "02. SexyBack (feat. Timbaland).m4a", "audio/mp4",
            "", "SexyBack (feat. Timbaland)", "Justin Timberlake", 242, reply_to_msg_id=500,
        )
        t2 = _make_msg(
            503, -1001, 222, "09. Summer Love.m4a", "audio/mp4",
            "", "Summer Love", "Justin Timberlake", 252, reply_to_msg_id=500,
        )
        assert await harvester.process_group_message(t1) == "archived"
        assert await harvester.process_group_message(t2) == "archived"
        assert len(client.sent_files) == 2
        assert "Quality: 16bit-44.1kHz ALAC" in client.sent_files[0]["caption"]
        assert "Track: SexyBack (feat. Timbaland)" in client.sent_files[0]["caption"]
        assert "Total Tracks:" not in client.sent_files[0]["caption"]

        # Lossy AAC album header must still cause captionless tracks to be rejected
        assert await harvester.process_group_message(cover_aac) == "ignored_not_media"
        t_aac = _make_msg(
            602, -1001, 222, "01. Lossy.m4a", "audio/mp4",
            "", "Lossy", "Artist", 190, reply_to_msg_id=600,
        )
        assert await harvester.process_group_message(t_aac) == "rejected"

        # Cache miss (e.g. mid-album restart) falls back to recent chat lookup
        t_hist = _make_msg(
            702, -1001, 222, "01. HiRes.m4a", "audio/mp4",
            "", "HiRes", "Artist", 210, reply_to_msg_id=700,
        )
        assert await harvester.process_group_message(t_hist) == "archived"
        stats = await db.get_library_stats()
        assert stats["total"] == 3 and stats["alac"] == 3 and stats["hires"] == 1
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_flood_wait_full_sleep_and_archive_pacing(tmp_path: Path, monkeypatch):
    from telethon.errors import FloodWaitError
    from harvester import call_with_flood_wait

    sleeps: list[float] = []

    async def _fake_sleep(secs: float) -> None:
        sleeps.append(secs)

    monkeypatch.setattr(asyncio, "sleep", _fake_sleep)

    # 1. call_with_flood_wait sleeps the full required duration (533 + 2s) in one shot, not waking early
    attempts = 0

    async def _flaky_send():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            exc = FloodWaitError(request=None, capture=0)
            exc.seconds = 533
            raise exc
        return "ok"

    res = await call_with_flood_wait(_flaky_send, max_wait=900, logs=LogBuffer())
    assert res == "ok"
    assert sleeps == [535]

    # 2. Harvester._pace_archive_send allows 5 instant burst sends, then paces at 3.2s/track
    sleeps.clear()
    cfg = ConfigManager(tmp_path)
    db = Database(cfg.db_path)
    harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
    for _ in range(7):
        await harvester._pace_archive_send()
    # First 5 sends: no sleep; 6th & 7th sends: paced (~3.2s each)
    assert len(sleeps) == 2
    assert all(3.0 <= s <= 3.3 for s in sleeps)


@pytest.mark.asyncio
async def test_harvester_reply_chain_media_mapping_upgrade_and_events(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(download_group_1_id=-1001, archive_channel_id=-100999)
    db = Database(cfg.db_path)
    await db.init()

    client = FakeClient()
    harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
    await harvester.attach(client)
    sub = harvester.events.subscribe()

    try:
        # 1. Reply-chain binding links a mismatched YouTube title/media_id to the exact forwarded msg
        harvester.register_job_message(
            -1001,
            800,
            {
                "media_id": "ytMediaId01",
                "title": "Yoru ni Kakeru (Official MV)",
                "artists": "YOASOBI",
                "duration": 261,
                "norm_title": "yoru ni kakeru",
                "norm_artist": "yoasobi",
                "version_tag": "",
            },
        )
        m1 = _make_msg(
            801,
            -1001,
            111,
            "Racing Into The Night.m4a",
            "audio/mp4",
            "Quality: 16-bit / 44.1 kHz ALAC",
            "Racing Into The Night",
            "YOASOBI",
            262,
            reply_to_msg_id=800,
        )
        assert await harvester.process_group_message(m1) == "archived"
        ev1 = sub.get_nowait()
        assert ev1["event"] == "archived"
        assert ev1["media_id"] == "ytMediaId01"
        assert ev1["chat_id"] == -100999
        assert ev1["msg_id"] == 1001
        assert ev1["tdlib_msg_id"] == (1001 << 20)
        assert ev1["title"] == "Yoru ni Kakeru (Official MV)"

        saved1 = await db.get_media_mapping("ytMediaId01")
        assert saved1 is not None and saved1["msg_id"] == 1001 and saved1["tdlib_msg_id"] == (1001 << 20)

        # 2. Higher-quality upgrade updates media_mappings msg_id and emits 'upgraded' event
        m2 = _make_msg(
            802,
            -1001,
            111,
            "Racing Into The Night.flac",
            "audio/flac",
            "Quality: 24-bit / 96 kHz FLAC",
            "Racing Into The Night",
            "YOASOBI",
            262,
        )
        assert await harvester.process_group_message(m2) == "upgraded"
        ev2 = sub.get_nowait()
        assert ev2["event"] == "upgraded"
        assert ev2["media_id"] == "ytMediaId01"
        assert ev2["msg_id"] == 1002
        assert ev2["tdlib_msg_id"] == (1002 << 20)

        saved2 = await db.get_media_mapping("ytMediaId01")
        assert saved2 is not None and saved2["msg_id"] == 1002

        # 3. Duplicate upload for a different YouTube media_id still maps & emits 'mapped' event
        harvester.register_job_message(
            -1001,
            810,
            {
                "media_id": "ytMediaId02",
                "title": "Into The Night",
                "artists": "YOASOBI",
                "duration": 262,
                "norm_title": "into the night",
                "norm_artist": "yoasobi",
                "version_tag": "",
            },
        )
        m3 = _make_msg(
            811,
            -1001,
            111,
            "Racing Into The Night.m4a",
            "audio/mp4",
            "Quality: 16-bit / 44.1 kHz ALAC",
            "Racing Into The Night",
            "YOASOBI",
            262,
            reply_to_msg_id=810,
        )
        assert await harvester.process_group_message(m3) == "duplicate"
        ev3 = sub.get_nowait()
        assert ev3["event"] == "mapped"
        assert ev3["media_id"] == "ytMediaId02"
        assert ev3["msg_id"] == 1002
        assert (await db.get_media_mapping("ytMediaId02"))["msg_id"] == 1002
    finally:
        harvester.events.unsubscribe(sub)
        await db.close()

