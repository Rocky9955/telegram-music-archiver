from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from main import build_app
from parser import ParsedTrack


def test_webhook_auth_dedupe_and_admin_flows(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        runtime = app.state.runtime
        token = runtime.config_mgr.config.webhook_token

        # Health endpoint is public
        assert client.get("/health").json()["ok"] is True

        # Webhook rejects missing/bad token
        assert client.post("/missing", json={"title": "Song"}).status_code == 401
        assert (
            client.post("/missing", headers={"X-Webhook-Token": "wrong"}, json={"title": "Song"}).status_code == 401
        )

        # Webhook test probe returns 200 without enqueueing
        r_test = client.post(
            "/missing",
            headers={"X-Webhook-Token": token, "X-Webhook-Test": "1"},
            json={"test": True},
        )
        assert r_test.status_code == 200 and r_test.json()["status"] == "ok"

        # Valid webhook via X-Webhook-Token enqueues (202)
        r1 = client.post(
            "/missing",
            headers={"X-Webhook-Token": token},
            json={"title": "Dracula", "artists": "Tame Impala", "duration": 205, "album": "Dracula - Single"},
        )
        assert r1.status_code == 202 and r1.json()["status"] == "queued"

        # Duplicate via Bearer returns 200 already_queued
        r2 = client.post(
            "/missing",
            headers={"Authorization": f"Bearer {token}"},
            json={"title": "Dracula", "artists": "Tame Impala", "duration": 205},
        )
        assert r2.status_code == 200 and r2.json()["status"] == "already_queued"

        # The song's YouTube link is enough to know its video ID
        for path, body in (
            ("/missing", {"title": "A", "youtube_url": "https://music.youtube.com/watch?v=SX_ViT4Ra7k"}),
            ("/missing/batch", {"tracks": [{"title": "B", "youtube_url": "https://youtu.be/dxxBbwCtR_s?si=x"}]}),
            ("/missing", {"title": "C", "media_id": "own", "youtube_url": "https://youtu.be/ITRT9zXCc0k"}),
            ("/missing", {"title": "D", "youtube_url": "https://example.com/watch?v=SX_ViT4Ra7k"}),
        ):
            assert client.post(path, headers={"X-Webhook-Token": token}, json=body).status_code == 202
        # Admin routes protected before auth
        assert client.get("/api/status").status_code == 401

        # First-run password setup & login cookie
        assert client.post("/api/auth/setup-password", json={"password": "secret-password"}).status_code == 200
        assert client.get("/api/status").status_code == 200

        jobs = {j["title"]: j["media_id"] for j in client.get("/api/queue?limit=50").json()["items"]}
        assert [jobs[t] for t in "ABCD"] == ["SX_ViT4Ra7k", "dxxBbwCtR_s", "own", ""]

        # Cannot re-run setup-password without auth after logout
        client.post("/api/auth/logout")
        assert client.get("/api/status").status_code == 401
        assert client.post("/api/auth/setup-password", json={"password": "other-password"}).status_code == 401

        # Wrong password rejected, correct password accepted
        assert client.post("/api/auth/login", json={"password": "bad"}).status_code == 401
        assert client.post("/api/auth/login", json={"password": "secret-password"}).status_code == 200

        # Manual enqueue + setup save
        rm = client.post("/api/queue/manual", json={"text": "https://tidal.com/browse/track/999"})
        assert rm.status_code == 200 and rm.json()["results"][0]["status"] == "queued"

        rs = client.post("/api/setup/save", json={"download_group_1_id": -1001, "archive_channel_id": -1009})
        assert rs.status_code == 200 and rs.json()["config"]["download_group_1_id"] == -1001

        # Webhook rejects already-archived track
        import asyncio
        track = ParsedTrack(
            title="Odoriko", artist="Vaundy", album="replica",
            norm_title="odoriko", norm_artist="vaundy", version_tag="",
            duration=229, format="flac", bit_depth=24, sample_rate=48.0,
            file_size=1000, file_name="odoriko.flac", source_bot="backup", caption="",
        )
        client.portal.call(runtime.db.upsert_track, 777, track)
        ra = client.post(
            "/missing",
            headers={"X-Webhook-Token": token},
            json={"title": "Odoriko", "artists": "Vaundy", "duration": 230},
        )
        assert ra.status_code == 200 and ra.json()["status"] == "already_archived"


def test_session_persistence_api_hash_and_no_cache_headers(tmp_path: Path):
    from config import ConfigManager

    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        runtime = app.state.runtime
        runtime.config_mgr.update(
            telegram_api_id=123456,
            telegram_api_hash="abcdef0123456789abcdef0123456789",
            telegram_phone="+15551234567",
            telegram_session_string="1BVtsOHoBu_fake_persisted_session_string",
        )
        assert client.post("/api/auth/setup-password", json={"password": "secret-password"}).status_code == 200

        st = client.get("/api/status")
        assert st.status_code == 200
        assert "no-store" in st.headers.get("cache-control", "")

        setup = client.get("/api/setup/status")
        assert setup.status_code == 200
        assert "no-store" in setup.headers.get("cache-control", "")
        cfg_pub = setup.json()["config"]
        assert cfg_pub["telegram_api_id"] == 123456
        assert cfg_pub["telegram_api_hash"] == "abcdef0123456789abcdef0123456789"
        assert cfg_pub["telegram_phone"] == "+15551234567"
        assert cfg_pub["telegram_session_saved"] is True
        assert "telegram_session_string" not in cfg_pub

    # Simulate fresh process restart: credentials + StringSession survive intact in config.json
    reloaded = ConfigManager(data_dir=tmp_path)
    assert reloaded.config.telegram_api_id == 123456
    assert reloaded.config.telegram_api_hash == "abcdef0123456789abcdef0123456789"
    assert reloaded.config.telegram_session_string == "1BVtsOHoBu_fake_persisted_session_string"


def test_missing_batch_endpoint_filters_archived_and_preserves_order(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        runtime = app.state.runtime
        token = runtime.config_mgr.config.webhook_token

        # Pre-seed 1 archived track
        archived_track = ParsedTrack(
            title="Odoriko", artist="Vaundy", album="replica",
            norm_title="odoriko", norm_artist="vaundy", version_tag="",
            duration=229, format="flac", bit_depth=24, sample_rate=48.0,
            file_size=1000, file_name="odoriko.flac", source_bot="backup", caption="",
        )
        client.portal.call(runtime.db.upsert_track, 888, archived_track)

        # Reject unauthorized
        assert client.post("/missing/batch", json={"tracks": []}).status_code == 401

        # Send batch of 4 upcoming tracks (1 archived, 2 new, 1 duplicate of new)
        resp = client.post(
            "/missing/batch",
            headers={"X-Webhook-Token": token},
            json={
                "tracks": [
                    {"title": "Odoriko", "artists": "Vaundy", "duration": 229},
                    {"title": "The Box", "artists": "Roddy Ricch", "duration": 196},
                    {"title": "Dracula", "artists": "Tame Impala", "duration": 0},
                    {"title": "The Box", "artists": "Roddy Ricch", "duration": 196},
                ]
            },
        )
        assert resp.status_code == 202
        body = resp.json()
        assert body["queued"] == 2
        assert body["already_archived"] == 1
        assert body["already_queued"] == 1

        # Verify exact FIFO order matches upcoming queue order
        assert client.post("/api/auth/setup-password", json={"password": "secret-password"}).status_code == 200
        q_items = client.get("/api/queue").json()["items"]
        queued_queries = [item["query"] for item in sorted(q_items, key=lambda x: x["id"])]
        assert queued_queries == ["The Box Roddy Ricch", "Dracula Tame Impala"]


def test_media_mappings_and_sse_events_api(tmp_path: Path):
    import json

    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        runtime = app.state.runtime
        token = runtime.config_mgr.config.webhook_token
        runtime.config_mgr.update(archive_channel_id=-100999888)

        archived_track = ParsedTrack(
            title="Racing Into The Night",
            artist="YOASOBI",
            album="THE BOOK",
            norm_title="racing into the night",
            norm_artist="yoasobi",
            version_tag="",
            duration=261,
            format="alac",
            bit_depth=24,
            sample_rate=48.0,
            file_size=50_000_000,
            file_name="01. Racing Into The Night.m4a",
            source_bot="backup",
            caption="",
        )
        client.portal.call(runtime.db.upsert_track, 512, archived_track)

        # Auth required on /mappings and /events
        assert client.get("/mappings").status_code == 401
        assert client.get("/events").status_code == 401

        # POST /missing with media_id on already-archived track persists & returns mapping
        r = client.post(
            "/missing",
            headers={"X-Webhook-Token": token},
            json={
                "title": "Racing Into The Night",
                "artists": "YOASOBI",
                "duration": 261,
                "media_id": "x8VYWazR5mE",
            },
        )
        assert r.status_code == 200
        body = r.json()
        assert body["status"] == "already_archived"
        assert body["mapping"]["media_id"] == "x8VYWazR5mE"
        assert body["mapping"]["chat_id"] == -100999888
        assert body["mapping"]["msg_id"] == 512
        assert body["mapping"]["tdlib_msg_id"] == (512 << 20)

        # POST /missing/batch returns mappings list for already-archived items
        rb = client.post(
            "/missing/batch",
            headers={"X-Webhook-Token": token},
            json={
                "tracks": [
                    {
                        "title": "Racing Into The Night",
                        "artists": "YOASOBI",
                        "duration": 261,
                        "media_id": "altMediaId11",
                    },
                    {
                        "title": "Brand New Song",
                        "artists": "Some Artist",
                        "duration": 180,
                        "media_id": "newMediaId22",
                    },
                ]
            },
        )
        assert rb.status_code == 202
        bbody = rb.json()
        assert bbody["already_archived"] == 1 and bbody["queued"] == 1
        assert len(bbody["mappings"]) == 1
        assert bbody["mappings"][0]["media_id"] == "altMediaId11"
        assert bbody["mappings"][0]["tdlib_msg_id"] == (512 << 20)

        # GET /mappings lists both persisted mappings
        rm = client.get("/mappings", headers={"X-Webhook-Token": token})
        assert rm.status_code == 200
        mids = {m["media_id"]: m for m in rm.json()["mappings"]}
        assert "x8VYWazR5mE" in mids and "altMediaId11" in mids
        assert mids["x8VYWazR5mE"]["tdlib_msg_id"] == (512 << 20)

        # Publish two events and verify SSE replay from since_seq=1 delivers event #2
        ev1 = runtime.archive_events.publish(
            "archived",
            chat_id=-100999888,
            msg_id=513,
            media_id="firstId1111",
            title="First",
            artists="A",
            duration=200,
        )
        ev2 = runtime.archive_events.publish(
            "archived",
            chat_id=-100999888,
            msg_id=514,
            media_id="secondId222",
            title="Second",
            artists="B",
            duration=210,
        )
        assert ev1["seq"] == 1 and ev2["seq"] == 2
        with client.stream(
            "GET",
            "/events?since_seq=1",
            headers={"X-Webhook-Token": token},
        ) as stream_resp:
            assert stream_resp.status_code == 200
            seen_data = None
            for line in stream_resp.iter_lines():
                if line.startswith("data: "):
                    seen_data = json.loads(line[6:])
                    break
            assert seen_data is not None
            assert seen_data["seq"] == 2
            assert seen_data["media_id"] == "secondId222"
            assert seen_data["tdlib_msg_id"] == (514 << 20)



def test_dashboard_lists_are_compressed_and_counted(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        client.post("/api/auth/setup-password", json={"password": "sample-pass"})
        client.post("/api/queue/pause", json={})
        client.post("/api/queue/manual", json={"text": "\n".join(f"Song {i} - Artist {i}" for i in range(9))})
        zipped = client.get("/api/queue?view=active", headers={"Accept-Encoding": "gzip"})
        plain = client.get("/api/queue?view=active", headers={"Accept-Encoding": "identity"})
        assert zipped.headers["content-encoding"] == "gzip" and "content-encoding" not in plain.headers
        assert zipped.json() == plain.json() and len(plain.json()["items"]) == 9

        db = app.state.runtime.db
        for i in range(1, 8):
            track = ParsedTrack(f"Tune {i}", "Band", "LP", f"tune {i}", "band", "", 100, "flac", 16, 44.1, 0, "", "", "")
            client.portal.call(db.upsert_track, i, track)
        for offset, limit, rows in ((0, 5, 5), (5, 5, 2), (0, 7, 7), (0, 50, 7), (20, 5, 0)):
            r = client.get(f"/api/library?limit={limit}&offset={offset}").json()
            assert (len(r["items"]), r["total"]) == (rows, 7)
        assert client.get("/api/library?q=nothing").json() == {"items": [], "total": 0}
