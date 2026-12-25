from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer
from main import build_app
from parser import parse_request_text
from url_resolver import (
    DiscographyAlbum,
    TrackUrlResolver,
    filter_discography_albums,
)


def test_filter_discography_removes_bloat_and_picks_best_edition():
    raw = [
        DiscographyAlbum("1", "After Hours", "The Weeknd", "https://tidal.com/browse/album/1", "ALBUM", 14, "2020-03-20", explicit=False, is_hires=False, is_lossless=True),
        DiscographyAlbum("2", "After Hours (Deluxe)", "The Weeknd", "https://tidal.com/browse/album/2", "ALBUM", 17, "2020-03-23", explicit=True, is_hires=True, is_lossless=True, version="Deluxe"),
        DiscographyAlbum("3", "After Hours (Live at SoFi)", "The Weeknd", "https://tidal.com/browse/album/3", "ALBUM", 14, "2023-03-03", explicit=True, is_hires=True, is_lossless=True),
        DiscographyAlbum("4", "After Hours (Instrumental)", "The Weeknd", "https://tidal.com/browse/album/4", "ALBUM", 14, "2020-04-01", explicit=False, is_hires=False, is_lossless=True),
        DiscographyAlbum("5", "After Hours (Remixes)", "The Weeknd", "https://tidal.com/browse/album/5", "EP", 5, "2020-04-03", explicit=True, is_hires=False, is_lossless=True),
        DiscographyAlbum("6", "My Dear Melancholy,", "The Weeknd", "https://tidal.com/browse/album/6", "EP", 6, "2018-03-30", explicit=True, is_hires=False, is_lossless=True),
        DiscographyAlbum("7", "Blinding Lights", "The Weeknd", "https://tidal.com/browse/album/7", "SINGLE", 1, "2019-11-29", explicit=False, is_hires=True, is_lossless=True),
    ]

    # Default: studio albums + EPs, no singles, no bloat, best edition per album.
    clean = filter_discography_albums(raw, include_eps=True, include_singles=False)
    assert [a.album_id for a in clean] == ["2", "6"]
    assert clean[0].title == "After Hours (Deluxe)" and clean[0].is_hires and clean[0].explicit

    # Albums only (exclude EPs).
    albums_only = filter_discography_albums(raw, include_eps=False, include_singles=False)
    assert [a.album_id for a in albums_only] == ["2"]

    # With singles included.
    with_singles = filter_discography_albums(raw, include_eps=True, include_singles=True)
    assert [a.album_id for a in with_singles] == ["2", "7", "6"]


def test_parse_discography_requests():
    r1 = parse_request_text("https://tidal.com/browse/artist/3528326")
    assert len(r1) == 1 and r1[0].kind == "discography"

    r2 = parse_request_text("Artist-Metro Boomin")
    assert len(r2) == 1 and r2[0].kind == "discography" and r2[0].query == "Metro Boomin"

    r3 = parse_request_text("Discography: なとり")
    assert len(r3) == 1 and r3[0].kind == "discography" and r3[0].query == "なとり"


@pytest.mark.asyncio
async def test_tidal_discography_pagination_skips_downloaded_and_primes_cache(tmp_path: Path):
    cfg = ConfigManager(data_dir=tmp_path)
    cfg.update(tidal_client_id="cid", tidal_client_secret="csec", tidal_country="US")
    db = Database(cfg.db_path)
    await db.init()
    logs = LogBuffer()
    wake = asyncio.Event()

    # Pre-record one album as already downloaded so Smart Discography skips it!
    await db.record_downloaded_album(
        "Dawn FM", "The Weeknd", platform="tidal", url="https://tidal.com/browse/album/101"
    )

    def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        if "auth.tidal.com/v1/oauth2/token" in url:
            return 200, {}, b'{"access_token":"tok1","expires_in":3600}'
        if "openapi.tidal.com/v2/searchResults" in url and "include=artists" in url:
            return 200, {}, json.dumps(
                {
                    "data": [{"id": "s1", "type": "searchResults", "relationships": {"artists": {"data": [{"id": "9001", "type": "artists"}]}}}],
                    "included": [{"id": "9001", "type": "artists", "attributes": {"name": "The Weeknd"}}],
                }
            ).encode()
        if "/v2/artists/9001/relationships/albums" in url and "page%5Bcursor%5D=p2" not in url and "cursor=p2" not in url:
            return 200, {}, json.dumps(
                {
                    "data": [{"id": "101", "type": "albums"}, {"id": "102", "type": "albums"}, {"id": "103", "type": "albums"}],
                    "included": [
                        {"id": "101", "type": "albums", "attributes": {"title": "Dawn FM", "type": "ALBUM", "numberOfItems": 16, "releaseDate": "2022-01-07", "explicit": True, "mediaTags": ["HIRES_LOSSLESS"]}},
                        {"id": "102", "type": "albums", "attributes": {"title": "Dawn FM (Live)", "type": "ALBUM", "numberOfItems": 16, "releaseDate": "2022-02-01", "explicit": True, "mediaTags": ["LOSSLESS"]}},
                        {"id": "103", "type": "albums", "attributes": {"title": "Starboy", "type": "ALBUM", "numberOfItems": 18, "releaseDate": "2016-11-25", "explicit": True, "mediaTags": ["LOSSLESS"]}},
                    ],
                    "links": {"next": "/v2/artists/9001/relationships/albums?cursor=p2"},
                }
            ).encode()
        if "/v2/artists/9001/relationships/albums" in url and "cursor=p2" in url:
            return 200, {}, json.dumps(
                {
                    "data": [{"id": "104", "type": "albums"}, {"id": "105", "type": "albums"}],
                    "included": [
                        {"id": "104", "type": "albums", "attributes": {"title": "My Dear Melancholy,", "type": "EP", "numberOfItems": 6, "releaseDate": "2018-03-30", "explicit": True, "mediaTags": ["LOSSLESS"]}},
                        {"id": "105", "type": "albums", "attributes": {"title": "Save Your Tears", "type": "SINGLE", "numberOfItems": 1, "releaseDate": "2020-08-09", "explicit": False, "mediaTags": ["LOSSLESS"]}},
                    ],
                    "links": {},
                }
            ).encode()
        return 404, {}, b""

    resolver = TrackUrlResolver(cfg, logs=logs, http_fetch=fake_http)
    harvester = Harvester(cfg, db, logs, wake, resolver=resolver)

    try:
        # 1. Dry-run preview does NOT queue anything.
        prev = await harvester.import_discography("The Weeknd", dry_run=True)
        assert prev["artist_name"] == "The Weeknd"
        assert prev["total_raw"] == 5
        assert prev["filtered_out"] == 2  # Live + Single filtered out!
        assert prev["clean_albums"] == 3
        assert prev["already_downloaded"] == 1  # Dawn FM skipped!
        assert prev["missing"] == 2
        assert await db.list_queue() == []

        # 2. Telegram Requests Channel 'Artist-The Weeknd' queues ONLY missing albums!
        outcomes = await harvester.process_request_text("Artist-The Weeknd", source="telegram_channel")
        assert [s for s, _ in outcomes] == ["already_archived", "queued", "queued"]

        rows = await db.list_queue()
        assert len(rows) == 2
        assert {r["album"] for r in rows} == {"My Dear Melancholy,", "Starboy"}
        assert all(r["kind"] == "album" for r in rows)

        # 3. Verify Tidal album cache was pre-warmed (resolve_tidal_album hits cache with zero extra HTTP calls!).
        resolver._http_fetch = lambda *a, **kw: (500, {}, b"should not be called")
        cached = await resolver.resolve_tidal_album("Starboy", "The Weeknd")
        assert cached is not None and cached.url == "https://tidal.com/browse/album/103"
    finally:
        await db.close()


def test_web_discography_import_endpoint(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        rt = app.state.runtime
        rt.config_mgr.update(tidal_client_id="cid", tidal_client_secret="csec")
        assert client.post("/api/auth/setup-password", json={"password": "password123"}).status_code == 200

        def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
            if "auth.tidal.com/v1/oauth2/token" in url:
                return 200, {}, b'{"access_token":"tok1","expires_in":3600}'
            if "/v2/artists/7777?" in url:
                return 200, {}, json.dumps({"data": {"id": "7777", "type": "artists", "attributes": {"name": "Natori"}}}).encode()
            if "/v2/artists/7777/relationships/albums" in url:
                return 200, {}, json.dumps(
                    {
                        "data": [{"id": "501", "type": "albums"}],
                        "included": [
                            {"id": "501", "type": "albums", "attributes": {"title": "Theater", "type": "ALBUM", "numberOfItems": 13, "releaseDate": "2023-12-20", "explicit": False, "mediaTags": ["HIRES_LOSSLESS"]}}
                        ],
                        "links": {},
                    }
                ).encode()
            return 404, {}, b""

        rt.resolver._http_fetch = fake_http

        r_prev = client.post(
            "/api/discography/import",
            json={"artist": "https://tidal.com/browse/artist/7777", "dry_run": True},
        )
        assert r_prev.status_code == 200
        assert r_prev.json()["artist_name"] == "Natori"
        assert r_prev.json()["missing"] == 1 and r_prev.json()["queued"] == 0

        r_q = client.post(
            "/api/discography/import",
            json={"artist": "https://tidal.com/browse/artist/7777", "dry_run": False},
        )
        assert r_q.status_code == 200
        assert r_q.json()["queued"] == 1
        assert r_q.json()["albums"][0]["title"] == "Theater"


def test_choose_albums_and_stores(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        rt = app.state.runtime
        rt.config_mgr.update(
            tidal_client_id="cid", tidal_client_secret="csec", qobuz_user_auth_token="t", qobuz_app_id="1"
        )
        assert client.post("/api/auth/setup-password", json={"password": "password123"}).status_code == 200
        asked = []

        def fake_http(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
            asked.append(url)
            if "oauth2/token" in url:
                return 200, {}, b'{"access_token":"tok1","expires_in":3600}'
            if "/v2/artists/7777?" in url:
                page = {"data": {"id": "7777", "type": "artists", "attributes": {"name": "Natori"}}}
            elif "/relationships/albums" in url:
                page = {
                    "data": [],
                    "included": [
                        {"id": i, "type": "albums", "attributes": {"title": t, "type": "ALBUM", "numberOfItems": 12}}
                        for i, t in (("501", "Theater"), ("502", "Night"))
                    ],
                }
            elif "catalog/search" in url:
                page = {"artists": {"items": [{"id": 1, "name": "Natori Band"}, {"id": 9, "name": "Natori"}]}}
            elif "artist/get" in url:
                assert "artist_id=9" in url
                item = {"tracks_count": 11, "artist": {"name": "Natori"}, "maximum_bit_depth": 24}
                page = {"albums": {"items": [{**item, "id": "q1", "title": "Theater"}, {**item, "id": "q2", "title": "Rare"}]}}
            elif "itunes.apple.com" in url:
                page = {"results": [{
                    "wrapperType": "collection", "collectionType": "Album", "artistName": "Natori", "collectionId": 3,
                    "collectionName": "Only Apple", "collectionViewUrl": "https://music.apple.com/us/album/x/3", "trackCount": 10,
                }]}
            else:
                return 404, {}, b""
            return 200, {}, json.dumps(page).encode()

        rt.resolver._http_fetch = fake_http
        rt.resolver.qobuz_client._http_fetch = fake_http

        def ask(**body):
            r = client.post("/api/discography/import", json={"artist": "https://tidal.com/browse/artist/7777", **body})
            assert r.status_code == 200, r.text
            return r.json()

        def titles(answer):
            return sorted(a["title"] for a in answer["albums"])

        assert titles(ask(dry_run=True, use_apple=False)) == ["Night", "Theater"]
        assert not any("itunes" in u or "qobuz" in u for u in asked)
        assert titles(ask(dry_run=True, use_apple=False, use_qobuz=True)) == ["Night", "Rare", "Theater"]
        everything = ask(dry_run=True, use_qobuz=True)
        assert titles(everything) == ["Night", "Only Apple", "Rare", "Theater"]
        url = {a["title"]: a["url"] for a in everything["albums"]}
        assert url["Rare"] == "https://open.qobuz.com/album/q2"

        # Only what was ticked is queued, and the list isn't fetched again for it.
        before = len(asked)
        picked = ask(use_qobuz=True, urls=[url["Rare"], url["Night"]])
        assert (picked["queued"], titles(picked), len(asked)) == (2, ["Night", "Rare"], before)
        jobs = client.get("/api/queue?view=active").json()["items"]
        assert sorted(j["title"] for j in jobs) == ["Night", "Rare"]
        assert client.get("/api/queue?view=finished").json()["items"] == []
        assert ask(use_qobuz=True, urls=[])["queued"] == 0
        assert client.post("/api/discography/import", json={"artist": "x", "urls": "all"}).status_code == 400
        # An album only Qobuz has goes straight there.
        assert asyncio.run(rt.resolver.resolve_tidal_album("Rare", "Natori")) is None
        assert asyncio.run(rt.resolver.resolve_qobuz_album("Rare", "Natori")).url == url["Rare"]
        assert len(asked) == before


@pytest.mark.asyncio
async def test_all_tidal_pages_and_the_artist_entry_with_albums(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(tidal_client_id="c", tidal_client_secret="s")
    asked = []

    def album(i, title, tracks=12):
        return {"id": str(i), "type": "albums", "attributes": {"title": title, "type": "ALBUM", "numberOfItems": tracks}}

    def fetch(method, url, headers, body, timeout):
        asked.append(url)
        if "oauth2/token" in url:
            return 200, {}, b'{"access_token":"x","expires_in":86400}'
        if "/v2/searchResults" in url:
            page = {"data": [], "included": [
                {"id": "1", "type": "artists", "attributes": {"name": "Cheer Chen"}},
                {"id": "2", "type": "artists", "attributes": {"name": "陳綺貞 (Cheer Chen)"}},
                {"id": "3", "type": "artists", "attributes": {"name": "Somebody Else"}},
            ]}
        elif "/v2/artists/1/" in url:
            page = {"included": [album(10, "Guest single", 1)]}
        elif "/v2/artists/2/" in url and "cursor" not in url:
            # Tidal's own link to the next page has no '/v2' in it.
            page = {"included": [album(20, "華麗的冒險"), album(21, "花的姿態演唱會經典實錄")],
                    "links": {"next": "/artists/2/relationships/albums?page%5Bcursor%5D=abc"}}
        elif "/v2/artists/2/" in url:
            page = {"included": [album(22, "太陽")]}
        else:
            return 404, {}, b""
        return 200, {}, json.dumps(page).encode()

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fetch)
    resolver._TIDAL_GAP = 0
    result = await resolver.resolve_tidal_discography("Cheer Chen", merge_apple=False)
    assert result.artist_id == "2"
    assert sorted(a.title for a in result.albums) == ["太陽", "華麗的冒險"]
    assert not any("/artists/3/" in u for u in asked)
