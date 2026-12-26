from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeFilename

from bot_worker import BotWorker
from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer
from url_resolver import ResolvedTrack


class _FakeBtn:
    def __init__(self, text: str):
        self.text = text


class _FakeMsg:
    def __init__(
        self,
        client,
        msg_id: int,
        chat_id: int,
        sender_id: int,
        text: str = "",
        reply_to_msg_id: int | None = None,
        buttons=None,
        document=None,
    ):
        self._client = client
        self.id = msg_id
        self.chat_id = chat_id
        self.sender_id = sender_id
        self.raw_text = text
        self.message = text
        self.reply_to_msg_id = reply_to_msg_id
        self.buttons = [[_FakeBtn(t) for t in row] for row in (buttons or [])]
        self.document = document
        self.media = document

    async def click(self, row: int, col: int):
        label = self.buttons[row][col].text
        await self._client.on_click(self, label)


def _audio_doc(filename: str, mime: str, title: str, performer: str, duration: int = 200):
    return SimpleNamespace(
        mime_type=mime,
        size=28_000_000,
        attributes=[
            DocumentAttributeFilename(file_name=filename),
            DocumentAttributeAudio(duration=duration, title=title, performer=performer),
        ],
    )


class _FourLaneMockClient:
    """Simulates @my_lossless_bot DM (333), @my_apple_bot DM (222, 2x concurrent), and @my_backup_bot Group 2 (-1002)."""

    def __init__(self) -> None:
        self.handlers: list = []
        self.sent: list[tuple[int, str]] = []
        self.forwarded: list[tuple[int, int, int]] = []
        self._next_id = 100
        self.entities = {
            "@my_backup_bot": SimpleNamespace(id=111),
            "@my_apple_bot": SimpleNamespace(id=222),
            "@my_lossless_bot": SimpleNamespace(id=333),
        }
        self.in_flight = 0
        self.max_in_flight = 0
        self.alac_in_flight = 0
        self.max_alac_in_flight = 0
        self.all_four_active = asyncio.Event()
        self.release_uploads = asyncio.Event()
        self._backup_cmd: dict[int, tuple[int, str]] = {}

    async def get_entity(self, handle: str):
        return self.entities[handle]

    def add_event_handler(self, cb, event_filter=None):
        self.handlers.append((cb, event_filter))

    def remove_event_handler(self, cb):
        self.handlers = [(h, f) for h, f in self.handlers if h != cb]

    async def emit(self, msg: _FakeMsg, is_edit: bool = False):
        ev = SimpleNamespace(message=msg)
        for cb, ef in list(self.handlers):
            ef_name = type(ef).__name__ if ef is not None else ""
            chats = getattr(ef, "chats", None)
            if chats is not None and msg.chat_id not in chats:
                continue
            if is_edit and ef_name == "MessageEdited":
                await cb(ev)
            elif not is_edit and ef_name == "NewMessage":
                await cb(ev)

    async def forward_messages(self, target, msg_id, from_peer=None, drop_author=True):
        ids = msg_id if isinstance(msg_id, list) else [msg_id]
        out = []
        for mid in ids:
            self._next_id += 1
            self.forwarded.append((int(target), int(from_peer or 0), int(mid)))
            out.append(SimpleNamespace(id=self._next_id))
        return out if isinstance(msg_id, list) else out[0]

    async def send_file(self, target, file=None, caption="", formatting_entities=None):
        self._next_id += 1
        self.forwarded.append((int(target), 0, self._next_id))
        return SimpleNamespace(id=self._next_id)

    async def send_message(self, chat_id: int, text: str):
        self._next_id += 1
        cmd_id = self._next_id
        self.sent.append((int(chat_id), text))
        msg = _FakeMsg(self, cmd_id, int(chat_id), 999, text=text)
        asyncio.create_task(self._handle_cmd(int(chat_id), cmd_id, text))
        return msg

    async def _handle_cmd(self, chat_id: int, cmd_id: int, text: str):
        await asyncio.sleep(0.01)
        if chat_id == 333 and text.startswith("/rip "):
            self._enter(is_alac=False)
            try:
                await asyncio.wait_for(self.release_uploads.wait(), timeout=3.0)
                self._next_id += 1
                doc = _audio_doc(f"tidal_{cmd_id}.flac", "audio/flac", f"Song {cmd_id}", "Artist")
                await self.emit(
                    _FakeMsg(
                        self,
                        self._next_id,
                        333,
                        333,
                        text="Quality: 24-bit - 48.0kHz FLAC",
                        reply_to_msg_id=cmd_id,
                        document=doc,
                    )
                )
            finally:
                self._leave(is_alac=False)
        elif chat_id == 222 and text.startswith("/amdl "):
            self._enter(is_alac=True)
            try:
                await asyncio.wait_for(self.release_uploads.wait(), timeout=3.0)
                self._next_id += 1
                doc = _audio_doc(f"alac_{cmd_id}.m4a", "audio/mp4", f"Song {cmd_id}", "Artist")
                await self.emit(
                    _FakeMsg(
                        self,
                        self._next_id,
                        222,
                        222,
                        text="Quality: 24-bit - 48.0kHz ALAC",
                        reply_to_msg_id=cmd_id,
                        document=doc,
                    )
                )
            finally:
                self._leave(is_alac=True)
        elif chat_id == -1002 and text.startswith("/song "):
            self._enter(is_alac=False)
            self._next_id += 1
            pick_id = self._next_id
            self._backup_cmd[pick_id] = (cmd_id, text[6:].strip())
            await self.emit(
                _FakeMsg(
                    self,
                    pick_id,
                    -1002,
                    111,
                    text="Select platform",
                    reply_to_msg_id=cmd_id,
                    buttons=[["Apple Music", "Tidal"]],
                )
            )

    async def on_click(self, msg: _FakeMsg, label: str):
        cmd_id, query = self._backup_cmd[msg.id]
        if label == "Apple Music":
            parts = query.split(" Artist ", 1)
            btn_label = f"1. {parts[0]} — Artist {parts[1]}" if len(parts) == 2 else f"1. {query}"
            await self.emit(
                _FakeMsg(
                    self,
                    msg.id,
                    -1002,
                    111,
                    text="Results",
                    reply_to_msg_id=cmd_id,
                    buttons=[[btn_label]],
                ),
                is_edit=True,
            )
        elif label.startswith("1. "):
            await self.emit(
                _FakeMsg(
                    self,
                    msg.id,
                    -1002,
                    111,
                    text="Select quality",
                    reply_to_msg_id=cmd_id,
                    buttons=[["ALAC 24-bit 48kHz"]],
                ),
                is_edit=True,
            )
        elif "ALAC" in label:
            try:
                await asyncio.wait_for(self.release_uploads.wait(), timeout=3.0)
                self._next_id += 1
                doc = _audio_doc("backup.m4a", "audio/mp4", query, "Artist 4")
                await self.emit(
                    _FakeMsg(
                        self,
                        self._next_id,
                        -1002,
                        111,
                        text="QUALITY: ALAC 24-bit 48kHz",
                        reply_to_msg_id=cmd_id,
                        document=doc,
                    )
                )
            finally:
                self._leave(is_alac=False)

    def _enter(self, is_alac: bool) -> None:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        if is_alac:
            self.alac_in_flight += 1
            self.max_alac_in_flight = max(self.max_alac_in_flight, self.alac_in_flight)
        if self.in_flight >= 4:
            self.all_four_active.set()

    def _leave(self, is_alac: bool) -> None:
        self.in_flight = max(0, self.in_flight - 1)
        if is_alac:
            self.alac_in_flight = max(0, self.alac_in_flight - 1)


class _StubResolver:
    def tidal_configured(self) -> bool:
        return True

    def qobuz_configured(self) -> bool:
        return False

    async def resolve_tidal(self, title: str, artists: str, duration: int = 0, **kwargs):
        return ResolvedTrack(
            platform="tidal",
            url=f"https://tidal.com/browse/track/{abs(hash(title)) % 900000 + 100000}",
            title=title,
            artist=artists,
            duration=200,
            score=95.0,
            bit_depth=16,
        )

    async def resolve_itunes(
        self,
        title: str,
        artists: str,
        duration: int = 0,
    ):
        tid = abs(hash(title)) % 900000 + 100000
        return ResolvedTrack(
            platform="apple",
            url=f"https://music.apple.com/us/album/x/{tid}?i={tid + 1}",
            title=title,
            artist=artists,
            duration=200,
            score=95.0,
            storefront="US",
        )


@pytest.mark.asyncio
async def test_four_lane_donor_dm_concurrency_and_group1_passive_harvesting(tmp_path: Path):
    cfg = ConfigManager(data_dir=tmp_path)
    cfg.update(
        download_group_1_id=-1001,
        download_group_2_id=-1002,
        archive_channel_id=-1009,
        step_timeout=3,
        download_timeout=5,
    )
    db = Database(cfg.db_path)
    await db.init()
    logs = LogBuffer()
    wake = asyncio.Event()
    client = _FourLaneMockClient()
    harvester = Harvester(cfg, db, logs, wake)
    harvester._archive_pace_interval = 0.0
    await harvester.attach(client)

    worker = BotWorker(cfg, db, harvester, logs, wake, resolver=_StubResolver())
    worker.BULK_SEND_GAP = 0.0
    worker.BACKUP_POST_SEND_DELAY_SECONDS = 0.0

    try:
        # 1. Verify Group 1 (-1001), Group 2 (-1002), @my_lossless_bot DM (333), and @my_apple_bot DM (222) are all monitored!
        group_handler_filters = [
            ef for cb, ef in client.handlers if cb == harvester.on_group_message
        ]
        assert len(group_handler_filters) == 1
        assert set(group_handler_filters[0].chats) == {-1001, -1002, 333, 222}

        # 2. Enqueue 9 background playlist songs (fills 4 general lossless lanes + 5 alac lanes, leaving Express Lane lossless_5 free!)
        for i in range(1, 10):
            await db.enqueue_job(
                kind="song",
                query=f"Song {i} Artist {i}",
                title=f"Song {i}",
                artists=f"Artist {i}",
                dedupe_key=f"song{i}|artist{i}",
                source="playlist_webui",
            )

        worker.start()
        for _ in range(80):
            if client.in_flight >= 9:
                break
            await asyncio.sleep(0.02)

        # Background jobs saturate 4 lossless + 5 alac = 9 slots, NEVER touching lossless_5 (Express) or Backup (-1002)!
        assert client.in_flight == 9
        assert client.max_alac_in_flight == 5
        assert "lossless_5" not in worker.active_lanes_summary()
        assert -1002 not in [cid for cid, _ in client.sent]

        # 3. Now send a live BitChord webhook song -> MUST immediately claim Express Lane lossless_5 (10th concurrent slot)!
        await db.enqueue_job(
            kind="song",
            query="Live Song Live Artist",
            title="Live Song",
            artists="Live Artist",
            dedupe_key="livesong|liveartist",
            source="webhook",
        )
        wake.set()
        for _ in range(80):
            if "lossless_5" in worker.active_lanes_summary() and client.max_in_flight >= 10:
                break
            await asyncio.sleep(0.02)
        assert "lossless_5" in worker.active_lanes_summary()
        assert client.max_in_flight == 10

        # Release all 10 bot uploads and wait for queue to finish!
        client.release_uploads.set()
        for _ in range(100):
            rows = await db.list_queue()
            if len(rows) == 10 and all(r["status"] == "done" for r in rows):
                break
            await asyncio.sleep(0.03)

        rows = await db.list_queue()
        assert len(rows) == 10
        assert all(r["status"] == "done" for r in rows)

        # Commands went ONLY to @my_lossless_bot DM (5x) and @my_apple_bot DM (5x) — ZERO commands to Group 1 (-1001) or backup Backup (-1002)!
        sent_chats = [cid for cid, _ in client.sent]
        assert -1001 not in sent_chats
        assert -1002 not in sent_chats
        assert sent_chats.count(333) == 5
        assert sent_chats.count(222) == 5

        # 3. Verify Group 1 (-1001) passive harvesting is STILL active alongside DMs!
        passive_doc = _audio_doc("other_user.flac", "audio/flac", "Passive Gem", "Other Artist")
        await client.emit(
            _FakeMsg(
                client,
                9001,
                -1001,
                333,
                text="Quality: 24-bit - 96.0kHz FLAC",
                document=passive_doc,
            )
        )
        # 4. Verify unreplied DM album header + captionless track inheritance on @my_apple_bot DM (222)!
        await client.emit(
            _FakeMsg(
                client,
                9010,
                222,
                222,
                text="Album: DM Album [2026] by DM Artist\nQuality: 24-bit - 48.0kHz ALAC",
                reply_to_msg_id=None,
            )
        )
        dm_batch_doc = _audio_doc("01. DM Track.m4a", "audio/mp4", "DM Track", "DM Artist")
        await client.emit(
            _FakeMsg(
                client,
                9011,
                222,
                222,
                text="",
                reply_to_msg_id=None,
                document=dm_batch_doc,
            )
        )

        tracks, total = await db.list_tracks(limit=20)
        titles = {t["title"] for t in tracks}
        assert "Passive Gem" in titles
        assert "DM Track" in titles
    finally:
        await worker.stop()
        await db.close()
