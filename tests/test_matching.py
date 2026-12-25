"""Songs are found under any of their names, and never confused with another song or version."""
from __future__ import annotations

import json
import urllib.parse
from pathlib import Path

import pytest

import url_resolver
from config import ConfigManager
from harvester import LogBuffer
from parser import (
    is_bot_error_text,
    normalize_title,
    parse_link_lookup,
    split_bilingual_title_variants,
    split_uploader_title,
    strip_title_clutter,
)
from url_resolver import SearchPacer, SearchUnavailable, TrackUrlResolver, current_job, score_api_track_candidate


@pytest.mark.parametrize(
    "title",
    [
        "Perfect (Official Music Video)", "Perfect | Official Audio", "Perfect - Official Music Video",
        "Perfect Official Video", "Perfect [4K Remaster]", "Perfect (Visualiser)", "Perfect MV", "Perfect 【MV】",
        "Perfect (Color Coded Lyrics Han/Rom/Eng)", "Perfect (Lyrics / Letra)", "Perfect (With Lyrics)",
    ],
)
def test_upload_wording_is_removed(title):
    assert strip_title_clutter(title) == "Perfect"
    assert normalize_title(title) == "perfect"


@pytest.mark.parametrize(
    "title", ["Video", "Music Video", "Video Killed the Radio Star", "Perfect (slowed + reverb)", "Song (Live)", "Love Song (Full Moon)"]
)
def test_real_titles_and_versions_are_kept(title):
    assert strip_title_clutter(title) == title


def test_bilingual_titles_are_split_but_versions_are_not():
    assert split_bilingual_title_variants("썸 (Some)")[1:] == ["썸", "Some"]
    assert split_bilingual_title_variants("革命道中 - On The Way")[1:] == ["革命道中", "On The Way"]
    for whole in ("怪獣の花唄 - replica -", "ライラック (feat. Kasane Teto)", "アイドル (English Ver.)", "Beyoncé - Halo"):
        assert split_bilingual_title_variants(whole) == [whole]


def test_uploader_titles():
    assert split_uploader_title("Ed Sheeran - Perfect (Lyrics)", "LatinHype") == ("Perfect", "Ed Sheeran")
    assert split_uploader_title("革命道中 - On The Way", "Aina The End") is None
    assert split_uploader_title("Spider-Man", "x") is None


def test_real_bot_errors_are_recognised_and_status_messages_are_not():
    for text in (
        "❌ Downloader Error: Error detected, exiting...",
        "❌ Downloader Error: Queue 1 of 1: Song->Failed to get song response.",
        "❌ Not available in the configured account region",
        "❌ Error: Not available in any of configured [NZ, ES, GB, HK, FR & DE] regions.",
        "❌ Error: Expecting value: line 1 column 1 (char 0)",
        "⏳ You have reached your concurrent request limit of 5. Please wait.",
    ):
        assert is_bot_error_text(text), text
    for text in (
        "✅ Request received. Processing...",
        "✅ Added to queue (1 link · Telegram unZip · ALAC).",
        "🎶 Status Board\n╭ Status: Queued\n├ Progress: Waiting\n❌ Cancel: /cancel_86524ce1",
        "🔍 Resolving music links and scanning platforms...",
    ):
        assert not is_bot_error_text(text), text


def test_link_lookup_answer():
    info = parse_link_lookup("🎵 Track: Lemon\n👤 Artist: Kenshi Yonezu\n⏱️ Duration: 4m:35s\n🔗 Platforms: Qobuz")
    assert info == {"title": "Lemon", "artist": "Kenshi Yonezu", "duration": 275}


def test_version_word_in_any_name_counts():
    names = (("光年之外 (Live)", "鄧紫棋"),)
    assert score_api_track_candidate("Beyond Light Years", "G.E.M.", 0, "光年之外", "鄧紫棋", other_names=names) < 83
    names = (("光年之外", "鄧紫棋"),)
    assert score_api_track_candidate("Light Years Away", "G.E.M.", 0, "光年之外", "鄧紫棋", other_names=names) >= 83
    assert score_api_track_candidate("Light Years Away", "G.E.M.", 0, "光年之外", "周杰倫", other_names=names) < 83


def song(tid, title, artist, store="us", ms=200000):
    return {
        "wrapperType": "track", "kind": "song", "trackId": tid, "trackName": title, "artistName": artist,
        "trackViewUrl": f"https://music.apple.com/{store}/album/x/1?i={tid}", "trackTimeMillis": ms,
    }


def itunes(tmp_path: Path, search, lookup=None, status=200):
    calls = []

    def fetch(method, url, headers, body, timeout):
        parts = urllib.parse.urlsplit(url)
        qs = {k: v[0] for k, v in urllib.parse.parse_qs(parts.query).items()}
        calls.append((parts.path, qs))
        if status != 200:
            return status, {}, b""
        results = search(qs) if parts.path == "/search" else (lookup or (lambda q: []))(qs)
        return 200, {}, json.dumps({"results": results}).encode()

    return TrackUrlResolver(ConfigManager(tmp_path), LogBuffer(), http_fetch=fetch), calls


@pytest.mark.asyncio
async def test_original_script_title_is_found_in_the_us_store(tmp_path: Path):
    home = [
        song(1, "別の曲", "稲葉曇", "jp"),
        song(2, "スポットレイト", "稲葉曇", "jp"),
        song(3, "スポットレイト", "カバー & 稲葉曇", "jp"),
    ]
    resolver, calls = itunes(
        tmp_path,
        lambda q: home if q["country"] == "JP" else [],
        lambda q: [song(3, "Spot Late", "Cover & INABAKUMORI"), song(2, "Spot Late", "INABAKUMORI")],
    )
    hit = await resolver.resolve_itunes("スポットレイト", "稲葉曇")
    assert hit.url == "https://music.apple.com/us/song/x/2"  # the download link is always US
    assert hit.names == (("スポットレイト", "稲葉曇"),)
    assert [(path, q["country"]) for path, q in calls] == [("/search", "JP"), ("/lookup", "US")]


@pytest.mark.asyncio
async def test_song_only_sold_at_home_is_not_replaced_by_a_cover(tmp_path: Path):
    home = [song(1, "都会", "大貫妙子", "jp"), song(2, "都会", "槇原敬之 & 大貫妙子", "jp")]
    resolver, _ = itunes(
        tmp_path,
        lambda q: home if q["country"] == "JP" else [],
        lambda q: [song(2, "Tokai", "Noriyuki Makihara & Taeko Onuki")] if q["country"] == "US" else [],
    )
    assert await resolver.resolve_itunes("都会", "大貫妙子") is None


@pytest.mark.asyncio
async def test_artist_spelled_differently_at_home(tmp_path: Path):
    def search(q):
        if q["entity"] == "musicArtist":
            return [{"artistId": 77}]
        return [{**song(4, "อยากร้องดังดัง", "Palmy", "th"), "artistId": 77}] if q["country"] == "TH" else []

    resolver, _ = itunes(tmp_path, search, lambda q: [song(4, "อยากร้องดังดัง", "Palmy")])
    assert (await resolver.resolve_itunes("อยากร้องดังดัง", "ปาล์มมี่")).url.endswith("/4")


@pytest.mark.asyncio
async def test_concert_albums_on_qobuz_and_apple(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(qobuz_user_auth_token="t", qobuz_app_id="1")

    def fetch(method, url, headers, body, timeout):
        if "qobuz.com" in url:
            items = [
                {"id": i, "title": "Song", "duration": d, "performer": {"name": "Artist"}, "album": {"title": a}}
                for i, d, a in ((1, 300, "Live at Leeds"), (2, 200, "Studio"))
            ]
            return 200, {}, json.dumps({"tracks": {"items": items}}).encode()
        results = [
            {**song(1, "Song", "Artist", ms=300000), "collectionName": "武道館ライブ"},
            {**song(2, "Song", "Artist"), "collectionName": "Studio"},
        ]
        return 200, {}, json.dumps({"results": results}).encode()

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fetch)
    assert (await resolver.resolve_qobuz("Song", "Artist")).url.endswith("/2")
    assert (await resolver.resolve_itunes("Song", "Artist")).url.endswith("/2")
    # With a length, the recording that fits is the right one, wherever it was made.
    assert (await resolver.resolve_qobuz("Song", "Artist", 300)).url.endswith("/1")
    assert (await resolver.resolve_itunes("Song", "Artist", 300)).url.endswith("/1")


@pytest.mark.asyncio
async def test_track_details_from_each_store(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(qobuz_user_auth_token="t", qobuz_app_id="1", tidal_client_id="c", tidal_client_secret="s")

    def fetch(method, url, headers, body, timeout):
        if "oauth2/token" in url:
            return 200, {}, b'{"access_token":"x","expires_in":86400}'
        if "track/get" in url:
            assert "track_id=7" in url
            page = {"title": "Song", "version": "Home Demo", "duration": 311, "performer": {"name": "Artist"}}
        elif "tidal" in url:
            page = {"data": {"attributes": {"title": "Song", "version": "Live", "duration": "PT5M13S"}}}
        else:
            page = {"results": [song(7, "Song", "Artist", ms=312832)] if "id=7" in url else []}
        return 200, {}, json.dumps(page).encode()

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fetch)
    found = [await resolver.track_details(p, "7") for p in ("qobuz", "tidal", "apple")]
    assert [(t.title, t.duration) for t in found] == [("Song (Home Demo)", 311), ("Song (Live)", 313), ("Song", 313)]
    assert await resolver.track_details("apple", "8") is None


def test_concert_album_titles():
    for album in (
        "花的姿態演唱會經典實錄", "A piece of summer II夏季練習曲世界巡迴現場錄音", "1975LIVE", "Songs of Transience (live)",
        "MTV Unplugged in New York", "武道館ライブ", "Live at Leeds",
    ):
        assert url_resolver._LIVE_ALBUM_RE.search(album), album
    for album in ("華麗的冒險", "Alive", "Band Wagon", "Группа крови", "Deliverance", "our hope"):
        assert not url_resolver._LIVE_ALBUM_RE.search(album), album


def test_part_of_an_artist_name_is_not_enough():
    assert score_api_track_candidate("Группа крови", "Кино Фильм", 149, "Группа крови", "Кино") < 83
    assert score_api_track_candidate("Группа крови", "Кино", 286, "Группа крови", "Кино") >= 83
    assert score_api_track_candidate("Blinding Lights", "The Weeknd", 0, "Blinding Lights", "Weeknd") >= 83
    assert score_api_track_candidate("Drop", "JENNIE", 0, "Drop", "JENNIE (BLACKPINK)") >= 83


def test_rehearsal_take_is_not_a_translation():
    name = "砂の女 (May 15, 1975, Kyoto rehearsal)"
    assert score_api_track_candidate(name, "鈴木茂", 0, "砂の女", "鈴木茂") < 83


def test_matching_stays_cheap():
    """Matching runs on the event loop of a very small server, so it must not hog the CPU."""
    import time

    start = time.process_time()
    for q in range(10):
        for i in range(400):
            score_api_track_candidate(
                f"別の曲名 {i} - Another Song Title {i} (feat. だれか)", f"アーティスト{i} Name", 200,
                f"曲名テスト{q} - Song Title Number {q}", f"歌手{q}",
            )
    assert time.process_time() - start < 4.0


@pytest.mark.asyncio
async def test_bilingual_search_tries_the_full_title_then_english(tmp_path: Path):
    resolver, calls = itunes(
        tmp_path, lambda q: [song(5, "Moon Light", "Tokyo Manaka")] if q["term"].startswith("Moon Light") else []
    )
    hit = await resolver.resolve_itunes("ムーンライト - Moon Light", "Tokyo Manaka, neG")
    assert hit.title == "Moon Light"
    assert [q["term"] for _, q in calls] == [
        "ムーンライト - Moon Light Tokyo Manaka, neG", "Moon Light Tokyo Manaka, neG",
    ]


@pytest.mark.asyncio
async def test_refused_search_is_not_remembered_as_missing(tmp_path: Path):
    resolver, calls = itunes(tmp_path, lambda q: [], status=403)
    assert await resolver.resolve_itunes("Song", "Artist") is None
    assert resolver.pause_remaining() > 50 and len(calls) == 1
    assert await resolver.resolve_itunes("Song", "Artist") is None
    assert len(calls) == 1  # paused, so Apple isn't asked again

    resolver.pacer._paused_until = 0.0
    resolver._http_fetch = lambda *a: (200, {}, json.dumps({"results": [song(3, "Song", "Artist")]}).encode())
    assert (await resolver.resolve_itunes("Song", "Artist")).url.endswith("/3")


@pytest.mark.asyncio
async def test_live_search_uses_the_reserved_turns(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(url_resolver.time, "monotonic", lambda: clock[0])

    async def sleep(seconds):
        clock[0] += seconds

    monkeypatch.setattr(url_resolver.asyncio, "sleep", sleep)
    pacer = SearchPacer()
    current_job.set({"priority": 3})
    start = clock[0]
    for _ in range(5):
        await pacer.wait_turn()
    assert clock[0] == start  # burst
    await pacer.wait_turn()
    waited = clock[0]
    assert waited > start  # bulk work slows down before the reserve is used
    current_job.set({"priority": 0})
    for _ in range(3):
        await pacer.wait_turn()
    assert clock[0] == waited
    pacer.refused()
    with pytest.raises(SearchUnavailable):
        await pacer.wait_turn()


@pytest.mark.asyncio
async def test_short_tidal_pause_is_waited_out(tmp_path: Path, monkeypatch):
    cfg = ConfigManager(tmp_path)
    cfg.update(tidal_client_id="c", tidal_client_secret="s")
    waits, answers = [], [429, 429, 200]
    real_sleep = url_resolver.asyncio.sleep

    async def sleep(seconds):
        waits.append(seconds)
        resolver._tidal_cooldown_until = 0.0
        await real_sleep(0)

    monkeypatch.setattr(url_resolver.asyncio, "sleep", sleep)

    def fetch(method, url, headers, body, timeout):
        if "oauth2/token" in url:
            return 200, {}, b'{"access_token":"x","expires_in":86400}'
        status = answers.pop(0)
        page = {
            "data": [],
            "included": [
                {"id": "a", "type": "artists", "attributes": {"name": "Artist"}},
                {
                    "id": "1", "type": "tracks", "attributes": {"title": "Song", "mediaTags": ["LOSSLESS"]},
                    "relationships": {"artists": {"data": [{"id": "a"}]}},
                },
            ],
        }
        return status, {"retry-after": "5"}, json.dumps(page if status == 200 else {}).encode()

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fetch)
    assert (await resolver.resolve_tidal("Song", "Artist")).url.endswith("/1")
    assert sum(w > 4 for w in waits) == 2

    resolver._tidal_cooldown_until = url_resolver.time.monotonic() + 60
    assert await resolver.resolve_tidal("Another", "Artist") is None  # too long to hold a lane for


@pytest.mark.asyncio
@pytest.mark.parametrize("asked, expected", [("旅行的意義", "2"), ("旅行的意義 (Live)", "1")])
async def test_concert_album_is_not_taken_for_the_studio_song(tmp_path: Path, asked, expected):
    cfg = ConfigManager(tmp_path)
    cfg.update(tidal_client_id="c", tidal_client_secret="s")
    live_title = "旅行的意義 (Live)" if "Live" in asked else "旅行的意義"

    def fetch(method, url, headers, body, timeout):
        if "oauth2/token" in url:
            return 200, {}, b'{"access_token":"x","expires_in":86400}'
        if "/tracks/" in url:
            album = "花的姿態演唱會經典實錄" if "/tracks/1?" in url else "華麗的冒險"
            page = {"included": [{"id": "9", "type": "albums", "attributes": {"title": album}}]}
            return 200, {}, json.dumps(page).encode()
        tracks = [
            {
                "id": i, "type": "tracks", "attributes": {"title": t, "mediaTags": ["LOSSLESS"]},
                "relationships": {"artists": {"data": [{"id": "a"}]}},
            }
            for i, t in (("1", live_title), ("2", "旅行的意義"))
        ]
        artist = {"id": "a", "type": "artists", "attributes": {"name": "陳綺貞"}}
        return 200, {}, json.dumps({"data": [], "included": [artist, *tracks]}).encode()

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fetch)
    resolver._TIDAL_GAP = 0
    assert (await resolver.resolve_tidal(asked, "陳綺貞")).url.endswith("/" + expected)


@pytest.mark.asyncio
async def test_album_track_lists(tmp_path: Path):
    cfg = ConfigManager(tmp_path)
    cfg.update(tidal_client_id="c", tidal_client_secret="s", qobuz_user_auth_token="t", qobuz_app_id="1")

    def fetch(method, url, headers, body, timeout):
        if "oauth2/token" in url:
            return 200, {}, b'{"access_token":"x","expires_in":86400}'
        if "/relationships/items" in url:
            n = 2 if "cursor" in url else 1
            page = {
                "included": [
                    {"id": "a", "type": "artists", "attributes": {"name": "Artist"}},
                    {
                        "id": str(n), "type": "tracks",
                        "attributes": {"title": f"T{n}", "duration": "PT3M20S", "version": "Live" if n == 2 else None},
                        "relationships": {"artists": {"data": [{"id": "a"}]}},
                    },
                ],
                "links": {} if n == 2 else {"next": "/albums/7/relationships/items?page%5Bcursor%5D=z"},
            }
            return 200, {}, json.dumps(page).encode()
        if "album/get" in url:
            items = [{"title": "Q1", "duration": 100, "performer": {"name": "P"}}]
            return 200, {}, json.dumps({"tracks": {"items": items}}).encode()
        return 200, {}, json.dumps({"results": [{"wrapperType": "collection"}, song(1, "A1", "Ar")]}).encode()

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=fetch)
    tidal = await resolver.album_tracks("tidal", "https://tidal.com/browse/album/7")
    assert [(t.title, t.artist, t.duration) for t in tidal] == [("T1", "Artist", 200), ("T2 (Live)", "Artist", 200)]
    assert (await resolver.album_tracks("qobuz", "https://open.qobuz.com/album/abc"))[0].title == "Q1"
    assert (await resolver.album_tracks("apple", "https://music.apple.com/us/album/x/9"))[0].title == "A1"
