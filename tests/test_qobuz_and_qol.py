from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from parser import make_dedupe_key
from config import ConfigManager
from harvester import LogBuffer
from main import build_app
from parser import classify_url, limit_artists_for_query
from qobuz_auth import QobuzClient
from url_resolver import TrackUrlResolver, is_cjk_query, local_name_stores


def test_deezer_removed_and_two_artist_query_cap():
    # Deezer must NOT be classified as a supported URL anymore (max 16-bit).
    assert classify_url("https://www.deezer.com/track/12345") == (None, False)
    assert classify_url("https://open.qobuz.com/track/999") == ("qobuz_url", False)
    assert classify_url("https://tidal.com/browse/track/888") == ("tidal_url", False)

    # Max 2 artist names in search queries across commas, &, feat., x.
    assert limit_artists_for_query("Metro Boomin, Future, The Weeknd, 21 Savage") == "Metro Boomin, Future"
    assert limit_artists_for_query("Arijit Singh & Pritam feat. Amitabh Bhattacharya") == "Arijit Singh, Pritam"
    assert limit_artists_for_query("Solo Artist") == "Solo Artist"

    # Songs always come from the US store; other stores only supply original-script names.
    assert is_cjk_query("Overdose", "なとり") is True
    assert is_cjk_query("Nightcall", "Kavinsky") is False
    assert local_name_stores("Nightcall", "Kavinsky") == ()
    assert local_name_stores("Overdose", "なとり") == ("JP",)
    assert local_name_stores("밤편지", "아이유") == ("KR",)
    assert local_name_stores("青花瓷", "周杰倫") == ("JP", "TW")


@pytest.mark.asyncio
async def test_qobuz_auto_scrape_app_id_and_400_refresh(tmp_path: Path):
    cm = ConfigManager(data_dir=tmp_path)
    cm.update(qobuz_user_auth_token="q_tok_live")
    logs = LogBuffer()
    bundle_hits = {"n": 0}

    def fake_fetch(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        if url == "https://play.qobuz.com/login":
            return 200, {}, b'<script src="/resources/7.0/bundle.js"></script>'
        if url == "https://play.qobuz.com/resources/7.0/bundle.js":
            bundle_hits["n"] += 1
            aid = "111111111" if bundle_hits["n"] == 1 else "222222222"
            return 200, {}, f'production:{{api:{{appId:"{aid}",appSecret:"x"}}}}'.encode()
        if "qobuz.com/api.json/0.2/catalog/search" in url:
            assert headers.get("X-User-Auth-Token") == "q_tok_live"
            if headers.get("X-App-Id") == "111111111":
                # Simulate rotated app_id -> HTTP 400 triggers one automatic re-scrape!
                return 400, {}, b'{"message":"Invalid app_id"}'
            assert headers.get("X-App-Id") == "222222222"
            payload = {
                "tracks": {
                    "items": [
                        {
                            "id": 555777,
                            "title": "Overdose",
                            "duration": 195,
                            "maximum_bit_depth": 24,
                            "maximum_sampling_rate": 96.0,
                            "hires": True,
                            "streamable": True,
                            "performer": {"name": "なとり"},
                        }
                    ]
                }
            }
            return 200, {}, json.dumps(payload).encode()
        return 404, {}, b""

    qc = QobuzClient(cm, logs=logs, http_fetch=fake_fetch)
    resolver = TrackUrlResolver(cm, logs=logs, http_fetch=fake_fetch, qobuz_client=qc)

    hit = await resolver.resolve_qobuz("Overdose", "なとり", duration=195, min_bit_depth=24)
    assert hit is not None
    assert hit.platform == "qobuz"
    assert hit.url == "https://open.qobuz.com/track/555777"
    assert hit.bit_depth == 24
    assert hit.sample_rate == 96000
    assert hit.is_hires is True
    assert bundle_hits["n"] == 2  # initial scrape + 1 auto-refresh after 400


def test_web_qol_bulk_queue_failed_panel_quota_and_qobuz_auth(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        rt = app.state.runtime
        assert client.post("/api/auth/setup-password", json={"password": "password123"}).status_code == 200

        # 1. Pause & Resume Queue
        assert client.post("/api/queue/pause").json()["worker_paused"] is True
        assert client.get("/api/status").json()["worker_paused"] is True
        assert client.post("/api/queue/resume").json()["worker_paused"] is False

        # 3. Failed Songs & Albums Panel: filter, search, inline edit & retry, manual URL, delete, clear
        _, j1 = asyncio.run(rt.db.enqueue_job("song", "Bad Song Art", "Bad Song", "Art", dedupe_key="s1"))
        _, j2 = asyncio.run(rt.db.enqueue_job("album", "Bad Alb Art", "Bad Alb", "Art", album="Bad Alb", dedupe_key="a1"))
        asyncio.run(rt.db.complete_job(j1, "failed", bot_used="@my_lossless_bot", error="timeout"))
        asyncio.run(rt.db.complete_job(j2, "failed", bot_used="@my_apple_bot", error="score < 80%"))

        assert client.get("/api/queue/failed").json()["count"] == 2
        assert client.get("/api/queue/failed?kind=songs").json()["count"] == 1
        assert client.get("/api/queue/failed?kind=albums").json()["count"] == 1
        assert client.get("/api/queue/failed?q=80%").json()["count"] == 1

        # Editing the song and artist is all it takes: everything the search uses follows
        fixed = client.post(f"/api/queue/{j1}/edit-retry", json={"title": "Good Song", "artists": "Band"}).json()["job"]
        assert (fixed["query"], fixed["title"], fixed["artists"]) == ("Good Song Band", "Good Song", "Band")
        assert asyncio.run(rt.db.enqueue_job("song", "x", "Good Song", "Band", dedupe_key=make_dedupe_key("Good Song", "Band"))) == ("already_queued", j1)
        asyncio.run(rt.db.complete_job(j1, "failed", error="timeout"))
        # An emptied artist stays empty, and a title is needed
        cleared = client.post(f"/api/queue/{j1}/edit-retry", json={"title": "Good Song", "artists": ""}).json()["job"]
        assert (cleared["query"], cleared["artists"]) == ("Good Song", "")
        asyncio.run(rt.db.complete_job(j1, "failed", error="timeout"))
        assert client.post(f"/api/queue/{j1}/edit-retry", json={"title": " "}).status_code == 400
        # A failed link becomes a search for the new name
        _, j3 = asyncio.run(rt.db.enqueue_job("tidal_url", "https://tidal.com/browse/album/5", dedupe_key="l1"))
        asyncio.run(rt.db.complete_job(j3, "failed", error="not found"))
        linked = client.post(f"/api/queue/{j3}/edit-retry", json={"title": "Alb", "artists": "Band"}).json()["job"]
        assert (linked["kind"], linked["album"], linked["query"]) == ("album", "Alb", "Alb Band")
        assert client.delete(f"/api/queue/{j3}").status_code == 200

        # Inline edit + manual Qobuz URL retry
        r_url = client.post(
            f"/api/queue/{j1}/edit-retry",
            json={"manual_url": "https://open.qobuz.com/track/123456"},
        )
        assert r_url.status_code == 200
        assert r_url.json()["job"]["kind"] == "qobuz_url"
        assert r_url.json()["job"]["status"] == "pending"

        # Deezer URL rejected on manual paste
        r_bad = client.post(
            f"/api/queue/{j2}/edit-retry",
            json={"manual_url": "https://www.deezer.com/track/123"},
        )
        assert r_bad.status_code == 400

        # Retry all failed + Cancel all pending + Delete
        assert client.post("/api/queue/retry-all-failed").json()["retried"] == 1
        assert client.post("/api/queue/cancel-all-pending").json()["cancelled"] == 2
        assert client.delete(f"/api/queue/{j1}").status_code == 200

        # 4. Qobuz Auth endpoints
        def fake_qobuz(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
            if url == "https://play.qobuz.com/login":
                return 200, {}, b'<script src="/bundle.js"></script>'
            if url == "https://play.qobuz.com/bundle.js":
                return 200, {}, b'appId:"555666777"'
            if "qobuz.com/api.json/0.2/user/get" in url:
                return 200, {}, json.dumps({"display_name": "Sample", "login": "sample@qobuz"}).encode()
            return 404, {}, b""

        rt.qobuz_client._http_fetch = fake_qobuz
        r_qt = client.post("/api/setup/qobuz/test", json={"qobuz_user_auth_token": "tok_abc"})
        assert r_qt.status_code == 200
        assert r_qt.json()["app_id"] == "555666777"
        assert ConfigManager(data_dir=tmp_path).config.qobuz_user_auth_token == "tok_abc"

        r_qd = client.post("/api/setup/qobuz/disconnect")
        assert r_qd.status_code == 200
        assert ConfigManager(data_dir=tmp_path).config.qobuz_user_auth_token == ""
