from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon.errors import FloodWaitError

from bot_worker import BotWorker
from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer


class MockButton:
    def __init__(self, text: str):
        self.text = text


class MockMessage:
    def __init__(self, client, msg_id: int, chat_id: int, sender_id: int, text: str = "", reply_to_msg_id: int | None = None, buttons=None, document=None):
        self._client = client
        self.id = msg_id
        self.chat_id = chat_id
        self.sender_id = sender_id
        self.raw_text = text
        self.message = text
        self.reply_to_msg_id = reply_to_msg_id
        self.buttons = [[MockButton(t) for t in row] for row in (buttons or [])]
        self.document = document
        self.media = document

    async def click(self, row: int, col: int):
        label = self.buttons[row][col].text
        self._client.clicks.append((self.id, label))
        await self._client.on_click(self, label)


class MockTelegramClient:
    def __init__(self, scenario: str):
        self.scenario = scenario
        self.handlers: list = []
        self.sent: list[tuple[int, str]] = []
        self.clicks: list[tuple[int, str]] = []
        self.order: list[str] = []
        self._cmd_text: dict[int, str] = {}
        self._next_id = 10
        self._next_archive_id = 5000
        self.archived: list = []
        self._flood_once = scenario == "flood"
        self.entities = {
            "@my_backup_bot": SimpleNamespace(id=111),
            "@my_apple_bot": SimpleNamespace(id=222),
            "@my_lossless_bot": SimpleNamespace(id=333),
        }

    async def get_entity(self, handle: str):
        return self.entities[handle]

    def add_event_handler(self, cb, event_filter=None):
        self.handlers.append((cb, event_filter))

    def remove_event_handler(self, cb):
        self.handlers = [(h, f) for h, f in self.handlers if h != cb]

    async def forward_messages(self, target, ids, from_peer=None, drop_author=True):
        self.archived.append(ids)
        if isinstance(ids, list):
            return [SimpleNamespace(id=self._archive_id()) for _ in ids]
        return SimpleNamespace(id=self._archive_id())

    async def send_file(self, target, file=None, caption="", formatting_entities=None):
        self.archived.append(caption)
        return SimpleNamespace(id=self._archive_id())

    def _archive_id(self) -> int:
        self._next_archive_id += 1
        return self._next_archive_id

    async def _emit(self, msg: MockMessage, is_edit: bool = False):
        ev = SimpleNamespace(message=msg)
        for cb, ef in list(self.handlers):
            ef_name = type(ef).__name__ if ef is not None else ""
            if is_edit and ef_name == "MessageEdited":
                await cb(ev)
            elif not is_edit and ef_name == "NewMessage":
                await cb(ev)

    async def send_message(self, chat_id: int, text: str):
        if self._flood_once:
            self._flood_once = False
            exc = FloodWaitError(request=None, capture=0)
            exc.seconds = 0
            raise exc

        self._next_id += 1
        cmd_id = self._next_id
        self._cmd_text[cmd_id] = text
        self.sent.append((chat_id, text))
        self.order.append(f"send:{text}")
        msg = MockMessage(self, cmd_id, chat_id, 999, text=text)
        asyncio.create_task(self._respond_to_command(chat_id, cmd_id, text))
        return msg

    async def _respond_to_command(self, chat_id: int, cmd_id: int, text: str):
        await asyncio.sleep(0.01)
        # Emit noise from an unrelated bot replying to the same command — must be ignored!
        noise = MockMessage(self, 9000 + cmd_id, chat_id, 777, text="No results found", reply_to_msg_id=cmd_id)
        await self._emit(noise)

        if text.startswith("/song "):
            self._next_id += 1
            menu = MockMessage(
                self, self._next_id, chat_id, 111, text="Choose a platform:",
                reply_to_msg_id=cmd_id,
                buttons=[["Tidal", "Amazon"], ["Apple", "Qobuz"], ["Cancel"]],
            )
            await self._emit(menu)
        elif text.startswith("/search "):
            self._next_id += 1
            res = MockMessage(
                self, self._next_id, chat_id, 222,
                text="#1 • Album Dracula - Single\nTame Impala\n#2 • Track Dracula\nTame Impala · 3:25",
                reply_to_msg_id=cmd_id,
                buttons=[["• Top Results •", "Tracks"], ["Download"], ["Download"]],
            )
            await self._emit(res)
        elif text.startswith("/rip "):
            self._next_id += 1
            doc = SimpleNamespace(mime_type="audio/flac", size=1000, attributes=[SimpleNamespace(file_name="x.flac")])
            audio = MockMessage(self, self._next_id, chat_id, 333, text="Quality: 24bit-48kHz FLAC", reply_to_msg_id=cmd_id, document=doc)
            await self._emit(audio)
            self.order.append("audio:lossless")
        elif text.startswith("/amdl "):
            self._next_id += 1
            doc = SimpleNamespace(mime_type="audio/mp4", size=1000, attributes=[SimpleNamespace(file_name="x.m4a")])
            audio = MockMessage(self, self._next_id, chat_id, 222, text="Quality: 24bit-96kHz ALAC", reply_to_msg_id=cmd_id, document=doc)
            await self._emit(audio)
            self.order.append("audio:alac_url")

    async def on_click(self, msg: MockMessage, label: str):
        await asyncio.sleep(0.01)
        if msg.sender_id == 111:
            if label == "Apple":
                msg._provider = "apple"
                msg.raw_text = "Select a result:"
                orig_cmd = self._cmd_text.get(msg.reply_to_msg_id or 0, "").lower()
                res_label = (
                    "1. Dracula — Tame Impala"
                    if "dracula" in orig_cmd
                    else "1. odoriko — Vaundy"
                )
                msg.buttons = [[MockButton(res_label)], [MockButton("Cancel")]]
                await self._emit(msg, is_edit=True)
            elif label == "Tidal":
                msg._provider = "tidal"
                msg.raw_text = "Select a result:"
                msg.buttons = [[MockButton("1. Dracula — Tame Impala")], [MockButton("Cancel")]]
                await self._emit(msg, is_edit=True)
            elif "odoriko" in label or "Dracula" in label:
                if self.scenario == "backup_lossy_fallback" and getattr(msg, "_provider", "apple") == "apple":
                    msg.raw_text = "Choose quality:"
                    msg.buttons = [[MockButton("AAC 256 kbps")], [MockButton("Cancel")]]
                elif getattr(msg, "_provider", "apple") == "tidal":
                    msg.raw_text = "Choose quality:"
                    msg.buttons = [
                        [MockButton("FLAC 16-bit / 44.1 kHz")],
                        [MockButton("FLAC 24-bit / 96 kHz")],
                        [MockButton("Cancel")],
                    ]
                else:
                    msg.raw_text = "Choose quality:"
                    msg.buttons = [
                        [MockButton("ALAC 16bit/44.1kHz")],
                        [MockButton("ALAC 24bit/48kHz")],
                        [MockButton("Cancel")],
                    ]
                await self._emit(msg, is_edit=True)
            elif "ALAC 24bit" in label:
                # Emit an .lrc lyrics doc first to confirm worker ignores non-audio docs!
                self._next_id += 1
                lrc = SimpleNamespace(mime_type="text/plain", size=200, attributes=[SimpleNamespace(file_name="odoriko.lrc")])
                await self._emit(
                    MockMessage(self, self._next_id, msg.chat_id, 111, text="LRC lyrics", reply_to_msg_id=msg.reply_to_msg_id, document=lrc)
                )
                self._next_id += 1
                doc = SimpleNamespace(mime_type="audio/mp4", size=1000, attributes=[SimpleNamespace(file_name="odoriko.m4a")])
                audio = MockMessage(self, self._next_id, msg.chat_id, 111, text="BITRATE ➺ ALAC 24bit/48kHz", reply_to_msg_id=msg.reply_to_msg_id, document=doc)
                await self._emit(audio)
                self.order.append("audio:backup")
            elif "FLAC 24-bit" in label:
                self._next_id += 1
                doc = SimpleNamespace(mime_type="audio/flac", size=2000, attributes=[SimpleNamespace(file_name="dracula.flac")])
                audio = MockMessage(self, self._next_id, msg.chat_id, 111, text="BITRATE ➺ FLAC 24-bit / 96 kHz", reply_to_msg_id=msg.reply_to_msg_id, document=doc)
                await self._emit(audio)
                self.order.append("audio:backup_tidal")
        elif msg.sender_id == 222:
            if label == "Tracks":
                msg.raw_text = "#1 • Track Dracula\nTame Impala · 3:25"
                msg.buttons = [[MockButton("Top Results"), MockButton("• Tracks •")], [MockButton("Download")]]
                await self._emit(msg, is_edit=True)
            elif label == "Download":
                self._next_id += 1
                mode = MockMessage(
                    self, self._next_id, msg.chat_id, 222,
                    text="Select an Upload Mode:",
                    reply_to_msg_id=msg.reply_to_msg_id,
                    buttons=[["TG (Zip + unZip)"], ["Telegram (unZip)"], ["Cancel"]],
                )
                await self._emit(mode)
            elif label == "Telegram (unZip)":
                self._next_id += 1
                doc = SimpleNamespace(mime_type="audio/mp4", size=1000, attributes=[SimpleNamespace(file_name="dracula.m4a")])
                audio = MockMessage(self, self._next_id, msg.chat_id, 222, text="Quality: 24bit-96kHz ALAC", reply_to_msg_id=msg.reply_to_msg_id, document=doc)
                await self._emit(audio)
                self.order.append("audio:alac")


async def _setup_worker(tmp_path: Path, scenario: str):
    cfg = ConfigManager(tmp_path)
    cfg.update(
        download_group_1_id=-1001,
        download_group_2_id=-1002,
        archive_channel_id=-1009,
        step_timeout=5,
        alac_mode_timeout=5,
        download_timeout=5,
        album_idle_timeout=1,
    )
    db = Database(cfg.db_path)
    await db.init()
    logs = LogBuffer()
    wake = asyncio.Event()
    client = MockTelegramClient(scenario)
    harvester = Harvester(cfg, db, logs, wake)
    harvester.client = client
    await harvester.resolve_bots()
    from url_resolver import TrackUrlResolver

    offline_resolver = TrackUrlResolver(
        cfg, logs, http_fetch=lambda *a, **kw: (200, {}, b'{"resultCount":0,"results":[]}')
    )
    harvester._archive_pace_interval = 0.0
    worker = BotWorker(cfg, db, harvester, logs, wake, resolver=offline_resolver)
    return db, client, worker


async def _run(worker, job, lane=None):
    """Process a job, then copy what the bots delivered."""
    await worker.process_job(job, primary_bot=lane)
    await worker.harvester.drain_copies()
    await asyncio.gather(*worker._finish_tasks)


@pytest.mark.asyncio
async def test_backup_happy_path_and_flood_retry(tmp_path: Path):
    db, client, worker = await _setup_worker(tmp_path, "flood")
    try:
        _, jid = await db.enqueue_job("song", "odoriko Vaundy", title="odoriko", artists="Vaundy", dedupe_key="song:1")
        job = await db.claim_next_job()
        await _run(worker, job, "backup")
        rows = await db.list_queue()
        assert rows[0]["status"] == "done" and rows[0]["bot_used"] == "@my_backup_bot"
        assert any("Apple" == label for _, label in client.clicks)
        assert any("ALAC 24bit/48kHz" == label for _, label in client.clicks)
        assert "audio:backup" in client.order
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_backup_apple_lossy_falls_back_to_tidal_api_lossless(tmp_path: Path):
    import json as _json
    from url_resolver import TrackUrlResolver

    db, client, worker = await _setup_worker(tmp_path, "backup_lossy_fallback")
    try:
        worker.config_mgr.update(tidal_client_id="cid_test", tidal_client_secret="csec_test")

        def _fake_tidal_http(method, url, headers, body, timeout):
            if "auth.tidal.com/v1/oauth2/token" in url:
                return 200, {}, b'{"access_token":"tok_1","expires_in":86400}'
            if "openapi.tidal.com/v2/searchResults" in url:
                payload = {
                    "data": [
                        {
                            "id": "s1",
                            "type": "searchResults",
                            "relationships": {"tracks": {"data": [{"id": "909090", "type": "tracks"}]}},
                        }
                    ],
                    "included": [
                        {"id": "a1", "type": "artists", "attributes": {"name": "Tame Impala"}},
                        {
                            "id": "909090",
                            "type": "tracks",
                            "attributes": {
                                "title": "Dracula",
                                "duration": "PT3M25S",
                                "mediaTags": ["HIRES_LOSSLESS"],
                            },
                            "relationships": {"artists": {"data": [{"id": "a1", "type": "artists"}]}},
                        },
                    ],
                }
                return 200, {}, _json.dumps(payload).encode()
            return 200, {}, b'{"resultCount":0,"results":[]}'

        worker.resolver = TrackUrlResolver(worker.config_mgr, worker.logs, http_fetch=_fake_tidal_http)

        await db.enqueue_job(
            "song",
            "Dracula Tame Impala",
            title="Dracula",
            artists="Tame Impala",
            duration=205,
            dedupe_key="song:2",
        )
        job = await db.claim_next_job()
        await _run(worker, job, "backup")
        rows = await db.list_queue()
        assert rows[0]["status"] == "done" and rows[0]["bot_used"] == "@my_lossless_bot"
        # Sent /song ONCE to Group 2 (Apple Music only), never retried Tidal on @my_backup_bot,
        # then resolved Tidal URL via Tidal API and ripped via @my_lossless_bot.
        assert client.sent == [
            (-1002, "/song Dracula Tame Impala"),
            (333, "/rip https://tidal.com/browse/track/909090 #tgu"),
        ]
        click_labels = [label for _, label in client.clicks]
        assert click_labels == [
            "Apple",
            "1. Dracula — Tame Impala",
            "Cancel",
        ]
        assert "Tidal" not in click_labels
        assert "audio:lossless" in client.order
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_direct_urls_and_strict_fifo_order(tmp_path: Path):
    db, client, worker = await _setup_worker(tmp_path, "happy")
    try:
        await db.enqueue_job("qobuz_url", "https://www.qobuz.com/track/1", dedupe_key="url:1")
        await db.enqueue_job("apple_url", "https://music.apple.com/us/album/a/1?i=2", dedupe_key="url:2")
        for _ in range(2):
            job = await db.claim_next_job()
            await _run(worker, job)
        assert client.sent == [
            (333, "/rip https://www.qobuz.com/track/1 #tgu"),
            (222, "/amdl https://music.apple.com/us/song/a/2 #tgu"),
        ]
        assert client.order == [
            "send:/rip https://www.qobuz.com/track/1 #tgu",
            "audio:lossless",
            "send:/amdl https://music.apple.com/us/song/a/2 #tgu",
            "audio:alac_url",
        ]
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_alac_album_prefix_rich_message_workflow(tmp_path: Path):
    from telethon.tl import types as tl_types

    db, client, worker = await _setup_worker(tmp_path, "alac_album")
    try:
        # Extend MockMessage.click dynamically for RichMessage callback data testing
        orig_click = MockMessage.click

        async def _click_with_data(self, row=None, col=None, *, data=None):
            if data is not None:
                self._client.clicks.append((self.id, f"data:{data.decode()}"))
                await self._client.on_click(self, f"data:{data.decode()}")
                return
            await orig_click(self, row, col)

        MockMessage.click = _click_with_data

        def _make_rich_search(active_albums: bool):
            tab_row = tl_types.PageBlockButtonRow(
                buttons=[
                    tl_types.PageButton(
                        text=tl_types.TextPlain("⭐ Top Results" if active_albums else "• ⭐ Top Results •"),
                        type=tl_types.InlineButtonTypeCallback(b"tab:top"),
                    ),
                    tl_types.PageButton(
                        text=tl_types.TextPlain("🎵 Tracks"),
                        type=tl_types.InlineButtonTypeCallback(b"tab:tracks"),
                    ),
                    tl_types.PageButton(
                        text=tl_types.TextPlain("• 💿 Albums •" if active_albums else "💿 Albums"),
                        type=tl_types.InlineButtonTypeCallback(b"tab:albums"),
                    ),
                ]
            )
            if not active_albums:
                rows = [
                    tl_types.PageTableRow(
                        cells=[
                            tl_types.PageTableCell(
                                text=tl_types.TextConcat(
                                    [
                                        tl_types.TextPlain("#1 · 🎵 Track Heroes and Villains\nThe Beach Boys · 3:38\n"),
                                        tl_types.TextButton(
                                            text=tl_types.TextPlain("⬇️ Download"),
                                            type=tl_types.InlineButtonTypeCallback(b"dl:track1"),
                                        ),
                                    ]
                                )
                            )
                        ]
                    ),
                    tl_types.PageTableRow(
                        cells=[
                            tl_types.PageTableCell(
                                text=tl_types.TextConcat(
                                    [
                                        tl_types.TextPlain("#2 · 💿 Album Smiley Smile\nThe Beach Boys · 11 tracks\n"),
                                        tl_types.TextButton(
                                            text=tl_types.TextPlain("⬇️ Download"),
                                            type=tl_types.InlineButtonTypeCallback(b"dl:smiley"),
                                        ),
                                    ]
                                )
                            )
                        ]
                    ),
                ]
            else:
                rows = [
                    tl_types.PageTableRow(
                        cells=[
                            tl_types.PageTableCell(
                                text=tl_types.TextConcat(
                                    [
                                        tl_types.TextPlain("#1 · 💿 Album Smiley Smile\nThe Beach Boys · 11 tracks\n"),
                                        tl_types.TextButton(
                                            text=tl_types.TextPlain("⬇️ Download"),
                                            type=tl_types.InlineButtonTypeCallback(b"dl:smiley"),
                                        ),
                                    ]
                                )
                            )
                        ]
                    ),
                    tl_types.PageTableRow(
                        cells=[
                            tl_types.PageTableCell(
                                text=tl_types.TextConcat(
                                    [
                                        tl_types.TextPlain(
                                            "#2 · 💿 Album HEROES & VILLAINS (Heroes Version) [E]\n"
                                            "Metro Boomin · 2022 · 30 tracks · Hi-Res Lossless\n"
                                        ),
                                        tl_types.TextButton(
                                            text=tl_types.TextPlain("⬇️ Download"),
                                            type=tl_types.InlineButtonTypeCallback(b"dl:hv_album"),
                                        ),
                                    ]
                                )
                            )
                        ]
                    ),
                ]
            return tl_types.RichMessage(
                blocks=[tab_row, tl_types.PageBlockTable(title=tl_types.TextPlain("Results"), rows=rows)],
                photos=[],
                documents=[],
            )

        orig_respond = client._respond_to_command
        orig_on_click = client.on_click

        async def _respond_album(chat_id: int, cmd_id: int, text: str):
            if text == "/search Heroes & Villans":
                await asyncio.sleep(0.01)
                client._next_id += 1
                msg = MockMessage(client, client._next_id, chat_id, 222, text="", reply_to_msg_id=cmd_id)
                msg.rich_message = _make_rich_search(active_albums=False)
                await client._emit(msg)
                return
            await orig_respond(chat_id, cmd_id, text)

        async def _on_click_album(msg: MockMessage, label: str):
            if label == "data:tab:albums":
                await asyncio.sleep(0.01)
                msg.rich_message = _make_rich_search(active_albums=True)
                await client._emit(msg, is_edit=True)
                return
            if label == "data:dl:hv_album":
                await asyncio.sleep(0.01)
                client._next_id += 1
                mode = MockMessage(
                    client,
                    client._next_id,
                    msg.chat_id,
                    222,
                    text="Select an Upload Mode:\nYou have 30 seconds to choose.",
                    reply_to_msg_id=msg.reply_to_msg_id,
                    buttons=[
                        ["Gofile (Zip)"],
                        ["Telegram (Zip)"],
                        ["Telegram (unZip)"],
                        ["TG (Zip + unZip)"],
                        ["Cancel ❌"],
                    ],
                )
                await client._emit(mode)
                return
            if label == "Telegram (unZip)" and client.scenario == "alac_album":
                await asyncio.sleep(0.01)
                client._next_id += 1
                await client._emit(
                    MockMessage(
                        client, client._next_id, msg.chat_id, 222,
                        text="Album: Heroes & Villains by Metro Boomin\nQuality: 24bit-48kHz ALAC",
                        reply_to_msg_id=msg.reply_to_msg_id,
                    )
                )
                for idx in range(1, 3):
                    client._next_id += 1
                    doc = SimpleNamespace(
                        mime_type="audio/mp4",
                        size=5_000_000,
                        attributes=[SimpleNamespace(file_name=f"{idx:02d}. Track {idx}.m4a")],
                    )
                    audio = MockMessage(
                        client,
                        client._next_id,
                        msg.chat_id,
                        222,
                        text="",
                        reply_to_msg_id=msg.reply_to_msg_id,
                        document=doc,
                    )
                    await client._emit(audio)
                client._next_id += 1
                done_msg = MockMessage(
                    client,
                    client._next_id,
                    msg.chat_id,
                    222,
                    text="✅ Finished",
                    reply_to_msg_id=msg.reply_to_msg_id,
                )
                await client._emit(done_msg)
                return
            await orig_on_click(msg, label)

        client._respond_to_command = _respond_album
        client.on_click = _on_click_album

        worker.harvester._register_handlers()

        # Process the exact channel request format requested by the user
        outcomes = await worker.harvester.process_request_text("Album-Heroes & Villans", source="telegram_channel")
        assert outcomes[0][0] == "queued"

        job = await db.claim_next_job()
        assert job["kind"] == "alac_album"
        await _run(worker, job)

        rows = await db.list_queue()
        assert rows[0]["status"] == "done"
        assert rows[0]["bot_used"] == "@my_apple_bot"
        assert client.sent == [(222, "/search Heroes & Villans")]
        click_labels = [label for _, label in client.clicks]
        assert click_labels == ["data:tab:albums", "data:dl:hv_album", "Telegram (unZip)"]
    finally:
        MockMessage.click = orig_click
        await db.close()


@pytest.mark.asyncio
async def test_backup_results_containing_apple_and_duplicates(tmp_path: Path):
    db, client, worker = await _setup_worker(tmp_path, "backup_apple_title")
    try:
        orig_on_click = client.on_click

        async def _on_click_box(msg: MockMessage, label: str):
            if msg.sender_id == 111 and label == "Apple":
                await asyncio.sleep(0.01)
                msg.raw_text = "Audio results on Apple Music for: The Box Roddy Ricch\nSelect a result:"
                msg.buttons = [
                    [MockButton("1. The Box — Roddy Ricch")],
                    [MockButton("2. ROCKSTAR (feat. Roddy Ricch) — DaBaby")],
                    [MockButton("6. The Box — Roddy Ricch")],
                    [MockButton("7. The Box (Apple Music Awards 20 — Roddy Ricc")],
                    [MockButton("8. The Box (Remix) [Mixed] — Roddy Ricch")],
                    [MockButton("❌ Cancel")],
                ]
                await client._emit(msg, is_edit=True)
                return
            if msg.sender_id == 111 and label == "1. The Box — Roddy Ricch":
                await asyncio.sleep(0.01)
                msg.raw_text = "Choose quality:"
                msg.buttons = [[MockButton("ALAC 24bit/48kHz")], [MockButton("❌ Cancel")]]
                await client._emit(msg, is_edit=True)
                return
            await orig_on_click(msg, label)

        client.on_click = _on_click_box

        await db.enqueue_job(
            "song",
            "The Box Roddy Ricch",
            title="The Box Roddy Ricch",
            artists="",
            dedupe_key="song:thebox",
        )
        job = await db.claim_next_job()
        await _run(worker, job, "backup")

        rows = await db.list_queue()
        assert rows[0]["status"] == "done"
        assert rows[0]["bot_used"] == "@my_backup_bot"
        click_labels = [label for _, label in client.clicks]
        assert click_labels == ["Apple", "1. The Box — Roddy Ricch", "ALAC 24bit/48kHz"]
    finally:
        await db.close()
