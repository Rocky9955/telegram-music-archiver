"""Songs that no other store has come from Apple's Japanese store, which only the Apple Music bot can use."""
from __future__ import annotations

import asyncio
import json
import urllib.parse
from pathlib import Path
from types import SimpleNamespace

import pytest

from config import ConfigManager
from harvester import LogBuffer
from test_reliability import ALAC, AlbumTrack, Catalog, Client, Rig, track, upload
from url_resolver import ResolvedTrack, TrackUrlResolver

pytestmark = pytest.mark.asyncio

ARTIST, US, JAPAN, VIDEO = "Yo Yo Honey Singh", "https://music.apple.com/us/song/x/1", "https://music.apple.com/jp/song/x/2", "O3-6zB3kg8M"


class Stores(Catalog):
    def __init__(self, japan=None, **stores):
        super().__init__(**stores)
        self.japan = japan or {}

    async def resolve_itunes_japan(self, title, artists="", duration=0):
        self.asked.append(("japan", title, artists))
        return self.japan.get(title)


def hit(title="Brown Rang", seconds=211):
    return ResolvedTrack("apple", JAPAN, title, ARTIST, seconds, "JP")


def bots(fail=(), link=""):
    async def script(client, chat, cmd, text):
        if text.startswith("/altlinks"):
            await client.emit(SimpleNamespace(
                id=cmd + 1, chat_id=chat, sender_id=chat, reply_to_msg_id=None, document=None, media=None, message="", buttons=None,
                raw_text=f"Track: Brown Rang\nArtist: {ARTIST}\nDuration: 3m:32s\nPlatforms: Apple Music",
                entities=[SimpleNamespace(url=link)] if link else [],
            ))
        elif any(f in text for f in fail):
            await client.emit(SimpleNamespace(
                id=cmd + 1, chat_id=chat, sender_id=chat, reply_to_msg_id=cmd, document=None, media=None, message="", buttons=None,
                raw_text="❌ Downloader Error: Queue 1 of 1: Song->Failed to get song response.", entities=None,
            ))
        elif text.startswith(("/amdl", "/rip")):
            seconds = 179 if text.split()[1].endswith("/1") else 211
            quality = "Quality: 16bit-44.1kHz " + ("ALAC" if chat == ALAC else "FLAC")
            await client.emit(upload(cmd + 1, "Brown Rang", ARTIST, seconds, chat, cmd, quality))

    return Client(script)


async def want(rig, **kw):
    return await rig.ask("Brown Rang", ARTIST, duration=211, **kw)


@pytest.mark.parametrize("lane", ["lossless_1", "apple_1", "backup"])
async def test_song_that_only_japan_has(tmp_path: Path, lane):
    client = bots()
    async with Rig(tmp_path, client, Stores({"Brown Rang": hit()})) as rig:
        rig.w._try_backup = lambda song: _no()
        await want(rig)
        job = await rig.run_next(lane)
        assert (job["status"], client.sent) == ("done", [f"/amdl {JAPAN} #tgu"]), job["error"]


async def _no():
    return False


async def test_japan_comes_after_the_other_stores(tmp_path: Path):
    client = bots()
    stores = Stores({"Brown Rang": hit()}, tidal={"Brown Rang": track("Brown Rang", ARTIST, 7, duration=211)})
    async with Rig(tmp_path, client, stores) as rig:
        await want(rig)
        assert (await rig.run_next())["status"] == "done"
        assert client.sent == ["/rip https://tidal.com/browse/track/7 #tgu"]
        assert "japan" not in [platform for platform, *_ in stores.asked]


async def test_right_length_from_japan_beats_another_length_elsewhere(tmp_path: Path):
    client = bots()
    stores = Stores({"Brown Rang": hit()}, apple={"Brown Rang": track("Brown Rang", ARTIST, 1, "apple", 179)})
    async with Rig(tmp_path, client, stores) as rig:
        await want(rig)
        assert (await rig.run_next())["status"] == "done"
        assert client.sent == [f"/amdl {JAPAN} #tgu"]


async def test_japanese_link_never_goes_to_the_backup_bot(tmp_path: Path):
    client = bots(fail=["/jp/"])
    async with Rig(tmp_path, client, Stores({"Brown Rang": hit()})) as rig:
        await want(rig)
        assert (await rig.run_next())["status"] == "failed"
        await rig.db.enqueue_job("apple_url", JAPAN, source="web_ui")
        await rig.run_next("apple_1")
        assert not [t for t in client.sent if t.startswith("/song") and "/jp/" in t]


async def test_japanese_link_gets_more_time(tmp_path: Path):
    answer = bots().script

    async def slow(client, chat, cmd, text):
        await asyncio.sleep(0.6)
        await answer(client, chat, cmd, text)

    async with Rig(tmp_path, Client(slow), Stores({"Brown Rang": hit()})) as rig:
        rig.w.ALAC_SONG_TIMEOUT = 0.2
        await want(rig)
        job = await rig.run_next()
        assert (job["status"], len(rig.client.sent)) == ("done", 1), job["error"]


@pytest.mark.parametrize("store, sent", [("JP", "https://music.apple.com/jp/song/track/1717457569"), ("US", "https://music.apple.com/us/song/track/1717457569"), ("", "")])
async def test_apple_link_of_a_lookup_gets_the_store_that_sells_it(tmp_path: Path, store, sent):
    client = bots(link="https://music.apple.com/nl/album/_/1717457568?i=1717457569&mt=1&ls=1")
    stores = Stores()
    if store:
        stores.details["apple"] = AlbumTrack("Brown Rang", ARTIST, 211, store)
    async with Rig(tmp_path, client, stores) as rig:
        rig.w._backup_available = lambda: False
        await want(rig, media_id=VIDEO)
        job = await rig.run_next()
        assert [t for t in client.sent if t.startswith("/amdl")] == ([f"/amdl {sent} #tgu"] if sent else [])
        assert job["status"] == ("done" if sent else "failed")
        assert bool(sent) or "isn't sold in the US or Japan" in job["error"]


async def test_reading_the_japanese_store(tmp_path: Path):
    asked = []
    song = {
        "wrapperType": "track", "kind": "song", "trackId": 1410963520, "artistName": ARTIST, "trackName": "Brown Rang", "trackTimeMillis": 211394,
        "trackViewUrl": "https://music.apple.com/jp/album/brown-rang/1410957940?i=1410963520&uo=4",
    }

    def http(method, url, headers, body, timeout):
        query = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        asked.append(query["country"])
        return 200, {}, json.dumps({"results": [song] if query["country"] == "JP" else []}).encode()

    resolver = TrackUrlResolver(ConfigManager(tmp_path), LogBuffer(), http_fetch=http)
    found = await resolver.resolve_itunes_japan("Brown Rang", ARTIST, 211)
    assert (found.url, found.storefront, found.duration) == ("https://music.apple.com/jp/song/brown-rang/1410963520", "JP", 211)
    assert await resolver.resolve_itunes_japan("Brown Rang", ARTIST, 211) is found and asked == ["JP"]
    assert await resolver.resolve_itunes_japan("Brown Rang", "Somebody Else", 211) is None
    asked.clear()
    assert await resolver.track_details("apple", "1410963520") == AlbumTrack("Brown Rang", ARTIST, 211, "JP")
    assert asked == ["US", "JP"]
