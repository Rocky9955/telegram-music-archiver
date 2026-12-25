from __future__ import annotations

import asyncio
import json
import urllib.parse
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from bot_worker import BotWorker
from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer
from main import build_app
from parser import ParsedTrack, classify_url, make_album_dedupe_key, normalize_artist, normalize_title
from playlist_importer import PlaylistImporter, classify_playlist_url
from url_resolver import TrackUrlResolver


@pytest.mark.asyncio
async def test_album_webhook_tidal_first_apple_fallback_and_dedupe_skip(tmp_path: Path):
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
        album_idle_timeout=1,
    )
    db = Database(cfg.db_path)
    await db.init()

    sent_cmds: list[tuple[int, str]] = []
    http_calls: list[str] = []
    handlers: list = []
    next_id = 100

    class FakeClient:
        async def get_entity(self, handle: str):
            return SimpleNamespace(
                id={"@my_backup_bot": 111, "@my_apple_bot": 222, "@my_lossless_bot": 333}[handle]
            )

        def add_event_handler(self, cb, ef=None):
            handlers.append((cb, ef))

        def remove_event_handler(self, cb):
            handlers[:] = [(h, f) for h, f in handlers if h != cb]

        async def forward_messages(self, peer, ids, from_peer=None, drop_author=True):
            nonlocal next_id
            many = ids if isinstance(ids, list) else [ids]
            out = []
            for _ in many:
                next_id += 1
                out.append(SimpleNamespace(id=5000 + next_id))
            return out if isinstance(ids, list) else out[0]

        async def send_message(self, chat_id: int, text: str):
            nonlocal next_id
            next_id += 1
            cid = next_id
            sent_cmds.append((chat_id, text))

            async def _reply():
                await asyncio.sleep(0.01)
                if text.startswith("/rip "):
                    doc = SimpleNamespace(
                        mime_type="audio/flac",
                        size=30_000_000,
                        attributes=[SimpleNamespace(file_name="01. Sailor Song.flac")],
                    )
                    audio = SimpleNamespace(
                        id=cid + 100,
                        chat_id=chat_id,
                        sender_id=333,
                        reply_to_msg_id=cid,
                        raw_text="Quality: 24-bit / 48 kHz FLAC",
                        message="Quality: 24-bit / 48 kHz FLAC",
                        document=doc,
                        buttons=[],
                    )
                    done = SimpleNamespace(
                        id=cid + 101,
                        chat_id=chat_id,
                        sender_id=333,
                        reply_to_msg_id=cid,
                        raw_text="✅ Finished",
                        message="✅ Finished",
                        document=None,
                        buttons=[],
                    )
                    second = SimpleNamespace(**{**vars(audio), "id": cid + 99, "document": SimpleNamespace(
                        mime_type=doc.mime_type, size=1, attributes=[SimpleNamespace(file_name="02. Other." + doc.attributes[0].file_name.rsplit(".", 1)[1])],
                    )})
                    for m in (second, audio, done):
                        ev = SimpleNamespace(message=m)
                        for cb, ef in list(handlers):
                            if type(ef).__name__ == "NewMessage":
                                await cb(ev)
                elif text.startswith("/amdl "):
                    doc = SimpleNamespace(
                        mime_type="audio/mp4",
                        size=25_000_000,
                        attributes=[SimpleNamespace(file_name="01. Track.m4a")],
                    )
                    audio = SimpleNamespace(
                        id=cid + 100,
                        chat_id=chat_id,
                        sender_id=222,
                        reply_to_msg_id=cid,
                        raw_text="Quality: 24-bit / 96 kHz ALAC",
                        message="Quality: 24-bit / 96 kHz ALAC",
                        document=doc,
                        buttons=[],
                    )
                    done = SimpleNamespace(
                        id=cid + 101,
                        chat_id=chat_id,
                        sender_id=222,
                        reply_to_msg_id=cid,
                        raw_text="✅ Finished",
                        message="✅ Finished",
                        document=None,
                        buttons=[],
                    )
                    second = SimpleNamespace(**{**vars(audio), "id": cid + 99, "document": SimpleNamespace(
                        mime_type=doc.mime_type, size=1, attributes=[SimpleNamespace(file_name="02. Other." + doc.attributes[0].file_name.rsplit(".", 1)[1])],
                    )})
                    for m in (second, audio, done):
                        ev = SimpleNamespace(message=m)
                        for cb, ef in list(handlers):
                            if type(ef).__name__ == "NewMessage":
                                await cb(ev)

            asyncio.create_task(_reply())
            return SimpleNamespace(id=cid)

    def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        http_calls.append(url)
        if "auth.tidal.com/v1/oauth2/token" in url:
            return 200, {}, b'{"access_token":"tok_alb","expires_in":86400}'
        if "openapi.tidal.com/v2/searchResults" in url:
            q = urllib.parse.unquote_plus(url)
            if "At The Beach" in q:
                payload = {
                    "data": [
                        {
                            "id": "s1",
                            "type": "searchResults",
                            "relationships": {"albums": {"data": [{"id": "444111", "type": "albums"}]}},
                        }
                    ],
                    "included": [
                        {"id": "a1", "type": "artists", "attributes": {"name": "Gigi Perez"}},
                        {
                            "id": "444111",
                            "type": "albums",
                            "attributes": {
                                "title": "At The Beach, In Every Life",
                                "numberOfItems": 2,
                                "mediaTags": ["HIRES_LOSSLESS"],
                            },
                            "relationships": {"artists": {"data": [{"id": "a1", "type": "artists"}]}},
                        },
                    ],
                }
                return 200, {}, json.dumps(payload).encode()
            if "LowScoreAlbum" in q:
                # Only a Karaoke version on Tidal -> score < 83% -> must fall back to Apple Music!
                payload = {
                    "data": [
                        {
                            "id": "s2",
                            "type": "searchResults",
                            "relationships": {"albums": {"data": [{"id": "444999", "type": "albums"}]}},
                        }
                    ],
                    "included": [
                        {"id": "a2", "type": "artists", "attributes": {"name": "Artist Y"}},
                        {
                            "id": "444999",
                            "type": "albums",
                            "attributes": {
                                "title": "LowScoreAlbum (Karaoke Version)",
                                "numberOfItems": 10,
                                "mediaTags": ["LOSSLESS"],
                            },
                            "relationships": {"artists": {"data": [{"id": "a2", "type": "artists"}]}},
                        },
                    ],
                }
                return 200, {}, json.dumps(payload).encode()
            return 200, {}, b'{"data":[],"included":[]}'
        if "itunes.apple.com/search" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            country = (qs.get("country") or [""])[0]
            term = (qs.get("term") or [""])[0]
            if "LowScoreAlbum" in term and country == "US":
                return (
                    200,
                    {},
                    json.dumps(
                        {
                            "resultCount": 1,
                            "results": [
                                {
                                    "wrapperType": "collection",
                                    "collectionType": "Album",
                                    "collectionName": "LowScoreAlbum",
                                    "artistName": "Artist Y",
                                    "trackCount": 2,
                                    "collectionViewUrl": "https://music.apple.com/us/album/lowscorealbum/999111?uo=4",
                                }
                            ],
                        }
                    ).encode(),
                )
            return 200, {}, b'{"resultCount":0,"results":[]}'
        return 404, {}, b""

    harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
    harvester.client = FakeClient()
    await harvester.resolve_bots()
    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fake_http)
    worker = BotWorker(cfg, db, harvester, LogBuffer(), asyncio.Event(), resolver=resolver)

    try:
        # 1. Tidal album match (>= 83%) -> downloaded by @my_lossless_bot /rip
        dk1 = make_album_dedupe_key("At The Beach, In Every Life", "Gigi Perez")
        st1, jid1 = await db.enqueue_job(
            kind="album",
            query="At The Beach, In Every Life Gigi Perez",
            title="At The Beach, In Every Life",
            artists="Gigi Perez",
            album="At The Beach, In Every Life",
            dedupe_key=dk1,
            source="webhook_album",
        )
        assert st1 == "queued"
        job1 = await db.claim_next_job()
        await worker.process_job(job1)
        await harvester.drain_copies()
        await asyncio.gather(*worker._finish_tasks)
        assert sent_cmds == [(333, "/rip https://tidal.com/browse/album/444111 #tgu")]
        rows = await db.list_queue()
        assert next(r for r in rows if r["id"] == jid1)["bot_used"] == "@my_lossless_bot"

        # 2. Copying the SAME album again (even with Deluxe suffix) skips lookup & queue!
        calls_before = len(http_calls)
        st_dup, _ = await db.enqueue_job(
            kind="album",
            query="At The Beach, In Every Life (Deluxe) Gigi Perez",
            title="At The Beach, In Every Life (Deluxe)",
            artists="Gigi Perez",
            album="At The Beach, In Every Life (Deluxe)",
            dedupe_key=make_album_dedupe_key("At The Beach, In Every Life (Deluxe)", "Gigi Perez"),
            source="webhook_album",
        )
        assert st_dup == "already_archived"
        assert len(http_calls) == calls_before

        # 3. Low Tidal score (< 83%) -> falls back to Apple Music (/amdl full album URL using US storefront)
        sent_cmds.clear()
        st2, jid2 = await db.enqueue_job(
            kind="album",
            query="LowScoreAlbum Artist Y",
            title="LowScoreAlbum",
            artists="Artist Y",
            album="LowScoreAlbum",
            dedupe_key=make_album_dedupe_key("LowScoreAlbum", "Artist Y"),
            source="webhook_album",
        )
        assert st2 == "queued"
        job2 = await db.claim_next_job()
        await worker.process_job(job2)
        await harvester.drain_copies()
        await asyncio.gather(*worker._finish_tasks)
        assert sent_cmds == [(222, "/amdl https://music.apple.com/us/album/lowscorealbum/999111 #tgu")]
        rows2 = await db.list_queue()
        assert next(r for r in rows2 if r["id"] == jid2)["bot_used"] == "@my_apple_bot"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_playlist_extractors_spotify_apple_ytm_and_archive_filtering(tmp_path: Path):
    assert classify_playlist_url("https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M?si=abc") == "spotify"
    assert classify_playlist_url("https://music.apple.com/us/playlist/chill/pl.u-12345") == "apple"
    assert classify_playlist_url("https://music.youtube.com/playlist?list=PLabc123") == "youtube_music"
    assert classify_url("https://music.apple.com/us/playlist/chill/pl.u-12345") == ("playlist_url", False)
    assert classify_url("https://music.apple.com/us/album/overdose/1718499108") == ("apple_url", True)

    def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        if "open.spotify.com/embed/playlist/sp123" in url:
            nd = {
                "props": {
                    "pageProps": {
                        "state": {
                            "data": {
                                "entity": {
                                    "name": "Road Trip",
                                    "trackList": [
                                        {"title": "Sailor Song", "subtitle": "Gigi\u00a0Perez", "duration": 212000},
                                        {"title": "Sleeping", "subtitle": "Gigi Perez", "duration": 233000},
                                    ],
                                }
                            }
                        }
                    }
                }
            }
            html = f'<html><script id="__NEXT_DATA__" type="application/json">{json.dumps(nd)}</script></html>'
            return 200, {}, html.encode()

        if "music.apple.com/us/playlist/my-list/pl.abc" in url:
            ssr = [
                {
                    "id": "playlist-detail-header",
                    "title": "Apple Chill",
                },
                {
                    "id": "track-lockup-1",
                    "title": "Sugar Water",
                    "artistName": "Gigi Perez",
                    "duration": 304000,
                },
            ]
            html = f'<html><script type="application/json" id="serialized-server-data">{json.dumps(ssr)}</script></html>'
            return 200, {}, html.encode()

        if "music.youtube.com/youtubei/v1/browse" in url:
            req = json.loads((body or b"{}").decode())
            if req.get("continuation") == "CONT_PAGE_2":
                payload = {
                    "continuationContents": {
                        "musicPlaylistShelfContinuation": {
                            "contents": [
                                {
                                    "musicResponsiveListItemRenderer": {
                                        "flexColumns": [
                                            {"musicResponsiveListItemFlexColumnRenderer": {"text": {"runs": [{"text": "Normalcy"}]}}},
                                            {"musicResponsiveListItemFlexColumnRenderer": {"text": {"runs": [{"text": "Gigi Perez"}]}}},
                                        ],
                                        "fixedColumns": [
                                            {"musicResponsiveListItemFixedColumnRenderer": {"text": {"runs": [{"text": "5:29"}]}}}
                                        ],
                                    }
                                }
                            ]
                        }
                    }
                }
                return 200, {}, json.dumps(payload).encode()
            payload = {
                "header": {
                    "musicDetailHeaderRenderer": {
                        "title": {"runs": [{"text": "YTM Favorites"}]}
                    }
                },
                "contents": {
                    "singleColumnBrowseResultsRenderer": {
                        "tabs": [
                            {
                                "tabRenderer": {
                                    "content": {
                                        "sectionListRenderer": {
                                            "contents": [
                                                {
                                                    "musicPlaylistShelfRenderer": {
                                                        "contents": [
                                                            {
                                                                "musicResponsiveListItemRenderer": {
                                                                    "flexColumns": [
                                                                        {"musicResponsiveListItemFlexColumnRenderer": {"text": {"runs": [{"text": "Sailor Song"}]}}},
                                                                        {"musicResponsiveListItemFlexColumnRenderer": {"text": {"runs": [{"text": "Gigi Perez - Topic"}, {"text": " • "}, {"text": "149M plays"}]}}},
                                                                    ],
                                                                    "fixedColumns": [
                                                                        {"musicResponsiveListItemFixedColumnRenderer": {"text": {"runs": [{"text": "3:32"}]}}}
                                                                    ],
                                                                }
                                                            }
                                                        ],
                                                        "continuations": [
                                                            {"nextContinuationData": {"continuation": "CONT_PAGE_2"}}
                                                        ],
                                                    }
                                                }
                                            ]
                                        }
                                    }
                                }
                            }
                        ]
                    }
                },
            }
            return 200, {}, json.dumps(payload).encode()
        return 404, {}, b""

    cfg = ConfigManager(tmp_path)
    db = Database(cfg.db_path)
    await db.init()
    logs = LogBuffer()
    wake = asyncio.Event()
    importer = PlaylistImporter(logs=logs, http_fetch=fake_http)
    harvester = Harvester(cfg, db, logs, wake, playlist_importer=importer)

    try:
        # Pre-seed "Sailor Song" by "Gigi Perez" as ALREADY in the Archive Channel.
        await db.upsert_track(
            1001,
            ParsedTrack(
                title="Sailor Song",
                artist="Gigi Perez",
                album="At The Beach, In Every Life",
                norm_title=normalize_title("Sailor Song"),
                norm_artist=normalize_artist("Gigi Perez"),
                version_tag="",
                duration=212,
                format="flac",
                bit_depth=24,
                sample_rate=48.0,
                file_size=30_000_000,
                file_name="Sailor Song.flac",
                source_bot="backup",
                caption="",
            ),
        )

        # 1. Spotify playlist: skips "Sailor Song" (archived), queues ONLY "Sleeping Gigi Perez"!
        sp = await harvester.import_playlist_url(
            "https://open.spotify.com/playlist/sp123", source="playlist_webui"
        )
        assert sp["platform"] == "spotify" and sp["name"] == "Road Trip"
        assert sp["queued"] == 1 and sp["already_archived"] == 1

        # 2. Apple Music playlist SSR fallback: queues "Sugar Water Gigi Perez"!
        ap = await harvester.import_playlist_url(
            "https://music.apple.com/us/playlist/my-list/pl.abc", source="playlist_webui"
        )
        assert ap["platform"] == "apple" and ap["name"] == "Apple Chill"
        assert ap["queued"] == 1

        # 3. YouTube Music playlist pasted in Telegram Requests Channel (with continuation paging!):
        # skips "Sailor Song" (archived), queues "Normalcy Gigi Perez" as Song + Artist (no URL)!
        from parser import parse_request_text
        for sample_url in (
            "https://open.spotify.com/playlist/sp123?si=abc",
            "https://music.apple.com/us/playlist/my-list/pl.abc",
            "https://music.youtube.com/playlist?list=PLtest99",
        ):
            parsed = parse_request_text(sample_url)
            assert len(parsed) == 1 and parsed[0].kind == "playlist_url"

        outcomes = await harvester.process_request_text(
            "https://music.youtube.com/playlist?list=PLtest99", source="telegram_channel"
        )
        assert [s for s, _ in outcomes] == ["already_archived", "queued"]

        rows = await db.list_queue()
        queued_queries = {r["query"] for r in rows}
        assert queued_queries == {
            "Sleeping Gigi Perez",
            "Sugar Water Gigi Perez",
            "Normalcy Gigi Perez",
        }
        assert all(r["kind"] == "song" for r in rows)
    finally:
        await db.close()


def test_web_album_webhook_and_playlist_import_endpoints(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        rt = app.state.runtime
        tok = rt.config_mgr.config.webhook_token

        # Set up admin auth for WebUI playlist endpoint.
        r_setup = client.post("/api/auth/setup-password", json={"password": "password123"})
        assert r_setup.status_code == 200

        # 1. POST /missing/album requires auth and queues album job
        assert client.post("/missing/album", json={"album": "Test"}).status_code == 401
        r1 = client.post(
            "/missing/album",
            headers={"X-Webhook-Token": tok},
            json={"album": "At The Beach, In Every Life", "artists": "Gigi Perez"},
        )
        assert r1.status_code == 202
        assert r1.json()["status"] == "queued"

        # Duplicate pending returns 200 already_queued
        r2 = client.post(
            "/missing/album",
            headers={"X-Webhook-Token": tok},
            json={"album": "At The Beach, In Every Life", "artists": "Gigi Perez"},
        )
        assert r2.status_code == 200
        assert r2.json()["status"] == "already_queued"

        # 2. POST /api/playlist/import with fake Spotify embed
        def _fake_http(method, url, headers, body, timeout):
            nd = {
                "props": {
                    "pageProps": {
                        "state": {
                            "data": {
                                "entity": {
                                    "name": "WebUI Mix",
                                    "trackList": [
                                        {"title": "Track One", "subtitle": "Singer A", "duration": 180000}
                                    ],
                                }
                            }
                        }
                    }
                }
            }
            return 200, {}, f'<script id="__NEXT_DATA__">{json.dumps(nd)}</script>'.encode()

        rt.harvester._playlist_importer = PlaylistImporter(logs=rt.logs, http_fetch=_fake_http)
        rp = client.post(
            "/api/playlist/import",
            json={"url": "https://open.spotify.com/playlist/xyz999"},
        )
        assert rp.status_code == 200
        data = rp.json()
        assert data["name"] == "WebUI Mix"
        assert data["queued"] == 1 and data["already_archived"] == 0
