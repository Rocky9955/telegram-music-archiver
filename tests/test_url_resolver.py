from __future__ import annotations

import asyncio
import json
import urllib.parse
from pathlib import Path
from types import SimpleNamespace

import pytest

from bot_worker import BotWorker
from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer
from parser import pick_best_alac_result, pick_best_backup_result
from url_resolver import (
    TrackUrlResolver,
    clean_apple_track_url,
    extract_apple_artist_slug,
    parse_iso8601_duration,
    split_bilingual_title_variants,
)


def test_url_resolver_helpers_and_strict_artist_guard():
    assert parse_iso8601_duration("PT3M17S") == 197
    assert parse_iso8601_duration("PT1H2M3.4S") == 3723
    assert parse_iso8601_duration("") == 0

    assert (
        clean_apple_track_url(
            "https://music.apple.com/jp/album/overdose/1718499108?i=1718499388&l=en&uo=4"
        )
        == "https://music.apple.com/jp/song/overdose/1718499388"
    )
    assert (
        clean_apple_track_url(
            "https://music.apple.com/jp/album/%E3%82%A8%E3%83%90%E3%83%BC%E3%82%B0%E3%83%AA%E3%83%BC%E3%83%B3/6834199101?i=6834199103"
        )
        == "https://music.apple.com/jp/song/track/6834199103"
    )
    assert (
        extract_apple_artist_slug("https://music.apple.com/jp/artist/natori/1645965803?l=en&uo=4")
        == "natori"
    )
    assert split_bilingual_title_variants("革命道中 - On The Way") == [
        "革命道中 - On The Way",
        "革命道中",
        "On The Way",
    ]

    # Strict artist-mismatch guard prevents downloading YoungBoy Never Bro for "Overdose" by "なとり".
    wrong_buttons = [
        ["1. Overdose — YoungBoy Never Bro"],
        ["2. Overdose — Future"],
        ["3. Overdose — NAV"],
        ["❌ Cancel"],
    ]
    assert pick_best_backup_result(wrong_buttons, "Overdose", "なとり", duration=197) is None

    # Same strict guard in @my_apple_bot Layout A when artist doesn't match.
    alac_text = "#1 · Overdose\nArtist: YoungBoy Never Broke Again\nDuration: 02:50"
    alac_btns = [["Download"]]
    assert pick_best_alac_result(alac_text, alac_btns, "Overdose", "なとり", duration=197) is None


@pytest.mark.asyncio
async def test_tidal_oauth_caching_refresh_and_v2_search_parsing(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(tidal_client_id="cid_test", tidal_client_secret="csec_test", tidal_country="US")

    calls: list[tuple[str, str]] = []
    token_count = 0

    def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        nonlocal token_count
        calls.append((method, url))
        if "auth.tidal.com/v1/oauth2/token" in url:
            token_count += 1
            return (
                200,
                {},
                json.dumps({"access_token": f"tok_{token_count}", "expires_in": 86400}).encode(),
            )
        if "openapi.tidal.com/v2/searchResults" in url:
            # First call with tok_1 returns 401 to verify automatic token refresh.
            if headers.get("Authorization") == "Bearer tok_1":
                return 401, {}, b'{"errors":[{"status":"401"}]}'
            assert "filter%5Bquery%5D=" in url
            assert "countryCode=US" in url
            payload = {
                "data": [
                    {
                        "id": "search-1",
                        "type": "searchResults",
                        "relationships": {
                            "tracks": {
                                "data": [
                                    {"id": "111", "type": "tracks"},
                                    {"id": "222", "type": "tracks"},
                                ]
                            }
                        },
                    }
                ],
                "included": [
                    {"id": "a1", "type": "artists", "attributes": {"name": "Wrong Artist"}},
                    {"id": "a2", "type": "artists", "attributes": {"name": "Tame Impala"}},
                    {
                        "id": "111",
                        "type": "tracks",
                        "attributes": {
                            "title": "Dracula",
                            "duration": "PT3M25S",
                            "mediaTags": ["LOSSLESS"],
                        },
                        "relationships": {"artists": {"data": [{"id": "a1", "type": "artists"}]}},
                    },
                    {
                        "id": "222",
                        "type": "tracks",
                        "attributes": {
                            "title": "Dracula",
                            "duration": "PT3M25S",
                            "mediaTags": ["HIRES_LOSSLESS"],
                        },
                        "relationships": {"artists": {"data": [{"id": "a2", "type": "artists"}]}},
                    },
                ],
            }
            return 200, {}, json.dumps(payload).encode()
        return 404, {}, b""

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fake_http)
    hit = await resolver.resolve_tidal("Dracula", "Tame Impala", duration=205)
    assert hit is not None
    assert hit.platform == "tidal"
    assert hit.url == "https://tidal.com/browse/track/222"
    assert hit.artist == "Tame Impala"
    assert hit.duration == 205
    assert token_count == 2  # initial + 401 refresh

    # Second lookup hits in-memory cache with zero HTTP calls.
    calls_before = len(calls)
    hit2 = await resolver.resolve_tidal("Dracula", "Tame Impala", duration=205)
    assert hit2 == hit
    assert len(calls) == calls_before


@pytest.mark.asyncio
async def test_bot_worker_uses_tidal_url_first_then_itunes_jp_us_failover(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(
        download_group_1_id=-1001,
        download_group_2_id=-1002,
        archive_channel_id=-1009,
        tidal_client_id="cid",
        tidal_client_secret="csec",
        step_timeout=2,
        alac_mode_timeout=2,
        download_timeout=2,
    )
    db = Database(cfg.db_path)
    await db.init()

    sent_cmds: list[tuple[int, str]] = []
    handlers: list = []
    next_id = 50

    class FakeClient:
        def __init__(self):
            self._fwd_id = 4000

        async def get_entity(self, handle: str):
            return SimpleNamespace(
                id={"@my_backup_bot": 111, "@my_apple_bot": 222, "@my_lossless_bot": 333}[handle]
            )

        def add_event_handler(self, cb, ef=None):
            handlers.append((cb, ef))

        def remove_event_handler(self, cb):
            handlers[:] = [(h, f) for h, f in handlers if h != cb]

        async def forward_messages(self, peer, msg_id, from_peer=None, drop_author=True):
            self._fwd_id += 1
            return SimpleNamespace(id=self._fwd_id)

        async def send_message(self, chat_id: int, text: str):
            nonlocal next_id
            next_id += 1
            cid = next_id
            sent_cmds.append((chat_id, text))

            async def _reply():
                await asyncio.sleep(0.01)
                if text.startswith("/rip ") and "777001" in text:
                    # Tidal URL succeeds via @my_lossless_bot.
                    msg = SimpleNamespace(
                        id=cid + 1000,
                        chat_id=chat_id,
                        sender_id=333,
                        reply_to_msg_id=cid,
                        raw_text="Quality: 24-bit / 48 kHz FLAC",
                        message="Quality: 24-bit / 48 kHz FLAC",
                        document=SimpleNamespace(
                            mime_type="audio/flac",
                            size=40_000_000,
                            attributes=[
                                SimpleNamespace(file_name="TidalFirst.flac"),
                                SimpleNamespace(title="TidalFirst", performer="Artist X", duration=200),
                            ],
                        ),
                    )
                elif text.startswith("/rip ") and "777002" in text:
                    # Simulate @my_lossless_bot error so worker falls over to Apple Music iTunes URL!
                    msg = SimpleNamespace(
                        id=cid + 1000,
                        chat_id=chat_id,
                        sender_id=333,
                        reply_to_msg_id=cid,
                        raw_text="Error: track unavailable on Tidal",
                        message="Error: track unavailable on Tidal",
                        document=None,
                    )
                elif text.startswith("/amdl "):
                    msg = SimpleNamespace(
                        id=cid + 1000,
                        chat_id=chat_id,
                        sender_id=222,
                        reply_to_msg_id=cid,
                        raw_text="Quality: 16-bit / 44.1 kHz ALAC",
                        message="Quality: 16-bit / 44.1 kHz ALAC",
                        document=SimpleNamespace(
                            mime_type="audio/mp4",
                            size=30_000_000,
                            attributes=[
                                SimpleNamespace(file_name="FailOverSong.m4a"),
                                SimpleNamespace(title="FailOverSong", performer="Artist X", duration=200),
                            ],
                        ),
                    )
                else:
                    return
                ev = SimpleNamespace(message=msg)
                for cb, ef in list(handlers):
                    if type(ef).__name__ == "NewMessage":
                        await cb(ev)

            asyncio.create_task(_reply())
            return SimpleNamespace(id=cid)

    def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        if "auth.tidal.com/v1/oauth2/token" in url:
            return 200, {}, b'{"access_token":"tok_ok","expires_in":86400}'
        if "openapi.tidal.com/v2/searchResults" in url:
            q = urllib.parse.unquote(url)
            if "TidalFirst" in q:
                tid = "777001"
                title = "TidalFirst"
            elif "FailOverSong" in q:
                tid = "777002"
                title = "FailOverSong"
            else:
                return 200, {}, b'{"data":[],"included":[]}'
            payload = {
                "data": [{"id": "s", "type": "searchResults", "relationships": {"tracks": {"data": [{"id": tid, "type": "tracks"}]}}}],
                "included": [
                    {"id": "a1", "type": "artists", "attributes": {"name": "Artist X"}},
                    {"id": tid, "type": "tracks", "attributes": {"title": title, "duration": "PT3M20S", "mediaTags": ["LOSSLESS"]}, "relationships": {"artists": {"data": [{"id": "a1", "type": "artists"}]}}},
                ],
            }
            return 200, {}, json.dumps(payload).encode()
        if "itunes.apple.com/search" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            country = (qs.get("country") or [""])[0]
            term = (qs.get("term") or [""])[0]
            if "FailOverSong" in term and country == "US":
                return (
                    200,
                    {},
                    json.dumps(
                        {
                            "resultCount": 1,
                            "results": [
                                {
                                    "wrapperType": "track",
                                    "kind": "song",
                                    "trackId": 555666,
                                    "artistName": "Artist X",
                                    "trackName": "FailOverSong",
                                    "trackViewUrl": "https://music.apple.com/us/album/failover/555000?i=555666&uo=4",
                                    "trackTimeMillis": 200000,
                                }
                            ],
                        }
                    ).encode(),
                )
            return 200, {}, b'{"resultCount":0,"results":[]}'
        return 404, {}, b""

    harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
    await harvester.attach(FakeClient())
    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fake_http)
    worker = BotWorker(cfg, db, harvester, LogBuffer(), asyncio.Event(), resolver=resolver)

    try:
        # 1. Tidal URL resolves first and completes via @my_lossless_bot /rip
        _, jid1 = await db.enqueue_job(
            "song", "TidalFirst Artist X", "TidalFirst", "Artist X", duration=200, media_id="vidTidal0001"
        )
        job1 = await db.claim_next_job()
        await worker.process_job(job1, primary_bot="lossless_1")
        await harvester.drain_copies()
        assert sent_cmds[-1] == (333, "/rip https://tidal.com/browse/track/777001 #tgu")
        rows = await db.list_queue()
        assert next(r for r in rows if r["id"] == jid1)["status"] == "done"
        m1 = await db.get_media_mapping("vidTidal0001")
        assert m1 is not None and m1["msg_id"] == 4001

        # 2. When Tidal /rip fails, worker falls over cleanly to iTunes Apple Music URL (/amdl)
        sent_cmds.clear()
        _, jid2 = await db.enqueue_job(
            "song", "FailOverSong Artist X", "FailOverSong", "Artist X", duration=200, media_id="vidApple0002"
        )
        job2 = await db.claim_next_job()
        await worker.process_job(job2, primary_bot="lossless_1")
        await harvester.drain_copies()
        assert sent_cmds[0] == (333, "/rip https://tidal.com/browse/track/777002 #tgu")
        assert sent_cmds[1] == (222, "/amdl https://music.apple.com/us/song/failover/555666 #tgu")
        rows2 = await db.list_queue()
        assert next(r for r in rows2 if r["id"] == jid2)["status"] == "done"
        m2 = await db.get_media_mapping("vidApple0002")
        assert m2 is not None and m2["msg_id"] == 4002
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_backup_low_trust_score_fails_over_to_tidal_api_lossless_then_itunes(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(
        download_group_1_id=-1001,
        download_group_2_id=-1002,
        archive_channel_id=-1009,
        tidal_client_id="cid",
        tidal_client_secret="csec",
        step_timeout=2,
        alac_mode_timeout=2,
        download_timeout=2,
    )
    db = Database(cfg.db_path)
    await db.init()

    sent_cmds: list[tuple[int, str]] = []
    clicks: list[str] = []
    handlers: list = []
    next_id = 100

    class Btn:
        def __init__(self, text: str):
            self.text = text

    class Msg:
        def __init__(self, mid: int, chat_id: int, sender_id: int, text: str = "", reply_to_msg_id=None, buttons=None, document=None):
            self.id = mid
            self.chat_id = chat_id
            self.sender_id = sender_id
            self.raw_text = text
            self.message = text
            self.reply_to_msg_id = reply_to_msg_id
            self.buttons = [[Btn(t) for t in row] for row in (buttons or [])]
            self.document = document

        async def click(self, row: int, col: int):
            label = self.buttons[row][col].text
            clicks.append(label)
            if self.sender_id == 111 and label == "Apple":
                await asyncio.sleep(0.01)
                self.raw_text = "Select a result:"
                self.buttons = [
                    [Btn("1. Nightcall — Wrong Artist")],
                    [Btn("2. Nightcall (Remix) — Kavinsky")],
                    [Btn("❌ Cancel")],
                ]
                await _emit(self, is_edit=True)

    async def _emit(msg, is_edit: bool = False):
        ev = SimpleNamespace(message=msg)
        for cb, ef in list(handlers):
            ef_name = type(ef).__name__ if ef is not None else ""
            if is_edit and ef_name == "MessageEdited":
                await cb(ev)
            elif not is_edit and ef_name == "NewMessage":
                await cb(ev)

    class FakeClient:
        def __init__(self):
            self._fwd_id = 5000

        async def get_entity(self, handle: str):
            return SimpleNamespace(
                id={"@my_backup_bot": 111, "@my_apple_bot": 222, "@my_lossless_bot": 333}[handle]
            )

        def add_event_handler(self, cb, ef=None):
            handlers.append((cb, ef))

        def remove_event_handler(self, cb):
            handlers[:] = [(h, f) for h, f in handlers if h != cb]

        async def forward_messages(self, peer, msg_id, from_peer=None, drop_author=True):
            self._fwd_id += 1
            return SimpleNamespace(id=self._fwd_id)

        async def send_message(self, chat_id: int, text: str):
            nonlocal next_id
            next_id += 1
            cid = next_id
            sent_cmds.append((chat_id, text))

            async def _reply():
                await asyncio.sleep(0.01)
                if text.startswith("/song "):
                    menu = Msg(
                        cid + 100,
                        chat_id,
                        111,
                        text="Choose a platform:",
                        reply_to_msg_id=cid,
                        buttons=[["Tidal", "Apple"], ["❌ Cancel"]],
                    )
                    await _emit(menu)
                elif text.startswith("/rip ") and "888111" in text:
                    audio = Msg(
                        cid + 100,
                        chat_id,
                        333,
                        text="Quality: 24-bit / 48 kHz FLAC",
                        reply_to_msg_id=cid,
                        document=SimpleNamespace(
                            mime_type="audio/flac",
                            size=35_000_000,
                            attributes=[
                                SimpleNamespace(file_name="Nightcall.flac"),
                                SimpleNamespace(title="Nightcall", performer="Kavinsky", duration=258),
                            ],
                        ),
                    )
                    await _emit(audio)
                elif text.startswith("/amdl ") and "1718499399" in text:
                    audio = Msg(
                        cid + 100,
                        chat_id,
                        222,
                        text="Quality: 16-bit / 44.1 kHz ALAC",
                        reply_to_msg_id=cid,
                        document=SimpleNamespace(
                            mime_type="audio/mp4",
                            size=28_000_000,
                            attributes=[
                                SimpleNamespace(file_name="Koi.m4a"),
                                SimpleNamespace(title="Koi", performer="星野源", duration=251),
                            ],
                        ),
                    )
                    await _emit(audio)

            asyncio.create_task(_reply())
            return SimpleNamespace(id=cid)

    def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        if "auth.tidal.com/v1/oauth2/token" in url:
            return 200, {}, b'{"access_token":"tok_ok","expires_in":86400}'
        if "openapi.tidal.com/v2/searchResults" in url:
            q = urllib.parse.unquote(url)
            if "Nightcall" in q:
                payload = {
                    "data": [{"id": "s1", "type": "searchResults", "relationships": {"tracks": {"data": [{"id": "888111", "type": "tracks"}]}}}],
                    "included": [
                        {"id": "a1", "type": "artists", "attributes": {"name": "Kavinsky"}},
                        {"id": "888111", "type": "tracks", "attributes": {"title": "Nightcall", "duration": "PT4M18S", "mediaTags": ["HIRES_LOSSLESS"]}, "relationships": {"artists": {"data": [{"id": "a1", "type": "artists"}]}}},
                    ],
                }
                return 200, {}, json.dumps(payload).encode()
            if "Koi" in q:
                payload = {
                    "data": [{"id": "s2", "type": "searchResults", "relationships": {"tracks": {"data": [{"id": "888222", "type": "tracks"}]}}}],
                    "included": [
                        {"id": "a2", "type": "artists", "attributes": {"name": "星野源"}},
                        {"id": "888222", "type": "tracks", "attributes": {"title": "Koi", "version": "Remix", "duration": "PT4M11S", "mediaTags": ["LOSSLESS"]}, "relationships": {"artists": {"data": [{"id": "a2", "type": "artists"}]}}},
                    ],
                }
                return 200, {}, json.dumps(payload).encode()
            return 200, {}, b'{"data":[],"included":[]}'
        if "itunes.apple.com/search" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            country = (qs.get("country") or [""])[0]
            term = (qs.get("term") or [""])[0]
            if "Koi" in term and country == "US":
                return (
                    200,
                    {},
                    json.dumps(
                        {
                            "resultCount": 1,
                            "results": [
                                {
                                    "wrapperType": "track",
                                    "kind": "song",
                                    "trackId": 1718499399,
                                    "artistName": "星野源",
                                    "trackName": "Koi",
                                    "artistViewUrl": "https://music.apple.com/jp/artist/gen-hoshino/399999?l=en&uo=4",
                                    "trackViewUrl": "https://music.apple.com/us/album/koi/1718499000?i=1718499399&l=en&uo=4",
                                    "trackTimeMillis": 251000,
                                }
                            ],
                        }
                    ).encode(),
                )
            return 200, {}, b'{"resultCount":0,"results":[]}'
        return 404, {}, b""

    harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
    await harvester.attach(FakeClient())
    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fake_http)
    worker = BotWorker(cfg, db, harvester, LogBuffer(), asyncio.Event(), resolver=resolver)
    worker.BACKUP_POST_SEND_DELAY_SECONDS = 0.0

    try:
        # Case 1 (non-CJK): Backup Apple Music returns < 83% trust candidates -> Cancel,
        # resolve Tidal URL via Tidal API -> rip via @my_lossless_bot!
        _, jid1 = await db.enqueue_job(
            "song", "Nightcall Kavinsky", "Nightcall", "Kavinsky", duration=258, media_id="vidNightcall1"
        )
        j1 = await db.claim_next_job()
        await worker.process_job(j1, primary_bot="backup")
        await harvester.drain_copies()
        assert sent_cmds == [
            (-1002, "/song Nightcall Kavinsky"),
            (333, "/rip https://tidal.com/browse/track/888111 #tgu"),
        ]
        assert clicks == ["Apple", "❌ Cancel"]
        assert "Tidal" not in clicks
        rows1 = await db.list_queue()
        row1 = next(r for r in rows1 if r["id"] == jid1)
        assert row1["status"] == "done" and row1["bot_used"] == "@my_lossless_bot"

        # Case 2 (CJK): Bypasses Backup completely -> Tidal API (only <83% Remix rejected)
        # -> Apple Music US -> @my_apple_bot /amdl!
        sent_cmds.clear()
        clicks.clear()
        _, jid2 = await db.enqueue_job(
            "song", "Koi 星野源", "Koi", "星野源", duration=251, media_id="vidKoi000002"
        )
        j2 = await db.claim_next_job()
        await worker.process_job(j2, primary_bot="backup")
        await harvester.drain_copies()
        assert sent_cmds == [
            (222, "/amdl https://music.apple.com/us/song/koi/1718499399 #tgu"),
        ]
        assert clicks == []
        rows2 = await db.list_queue()
        row2 = next(r for r in rows2 if r["id"] == jid2)
        assert row2["status"] == "done" and row2["bot_used"] == "@my_apple_bot"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_album_queue_cancels_and_blocks_duplicate_song_jobs(tmp_path: Path):
    db = Database(tmp_path / "test.db")
    await db.init()
    try:
        st1, sid1 = await db.enqueue_job(
            kind="song",
            query='Panchi (From "Student of the Year - After Dark") Ninja',
            title='Panchi (From "Student of the Year - After Dark")',
            artists="Ninja, Kamz Inkzone",
            album="Student of the Year - After Dark",
            dedupe_key="song:panchi",
            source="webhook_queue",
        )
        st2, sid2 = await db.enqueue_job(
            kind="song",
            query='Burn The Place Down (From "Student of the Year - After Dark") Night Song',
            title='Burn The Place Down (From "Student of the Year - After Dark")',
            artists="Night Song & Pratika",
            album="",
            dedupe_key="song:burn",
            source="webhook_queue",
        )
        st_other, sid_other = await db.enqueue_job(
            kind="song",
            query="Nightcall Kavinsky",
            title="Nightcall",
            artists="Kavinsky",
            album="OutRun",
            dedupe_key="song:nightcall",
            source="webhook_queue",
        )
        assert (st1, st2, st_other) == ("queued", "queued", "queued")

        st_alb, alb_id = await db.enqueue_job(
            kind="album",
            query="Student of the Year - After Dark (Original Series Soundtrack) Achint",
            title="Student of the Year - After Dark (Original Series Soundtrack)",
            artists="Achint, Ninja & Shirish",
            album="Student of the Year - After Dark (Original Series Soundtrack)",
            dedupe_key="album:soty-after-dark",
            source="webhook_album",
        )
        assert st_alb == "queued"

        jobs = {int(r["id"]): r for r in await db.list_queue(limit=20)}
        assert jobs[sid1]["status"] == "waiting"
        assert jobs[sid2]["status"] == "waiting"
        assert jobs[sid_other]["status"] == "pending"
        assert jobs[alb_id]["status"] == "pending"

        st3, ref3 = await db.enqueue_job(
            kind="song",
            query='Lukk Chhup (From "Student of the Year - After Dark") Chaar Diwaari',
            title='Lukk Chhup (From "Student of the Year - After Dark")',
            artists="Chaar Diwaari",
            album="Student of the Year - After Dark",
            dedupe_key="song:lukk-chhup",
            source="webhook_queue",
        )
        assert st3 == "already_queued"
        assert ref3 == alb_id
    finally:
        await db.close()
