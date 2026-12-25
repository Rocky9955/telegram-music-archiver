"""Albums are downloaded by @my_lossless_bot and @my_apple_bot at the same time."""
from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

import pytest

from db import Database
from test_reliability import ALAC, LOSSLESS, Catalog, Client, Rig, track, upload
from url_resolver import ResolvedAlbum, TrackUrlResolver

pytestmark = pytest.mark.asyncio


class Albums(Catalog):
    """Albums named T1 are on Tidal only, B1 on both stores, A1 on Apple Music only."""

    def find(self, platform, album):
        if album[0] not in {"tidal": "TB", "apple": "AB"}[platform]:
            return None
        url = {"tidal": "https://tidal.com/browse/album/", "apple": "https://music.apple.com/us/album/x/"}[platform]
        return ResolvedAlbum(platform, f"{url}{'TAB'.index(album[0]) + 1}{album[1:]}", album, "Artist", track_count=1)

    async def resolve_tidal_album(self, album, artists=""):
        return self.find("tidal", album)

    async def resolve_itunes_album(self, album, artists="", *, store="US"):
        return self.find("apple", album) if store == "US" else None


class Bots:
    def __init__(self, seconds=0.15, broken=False):
        self.seconds, self.broken = seconds, broken
        self.now, self.most, self.by_bot = {ALAC: 0, LOSSLESS: 0}, {ALAC: 0, LOSSLESS: 0}, {ALAC: [], LOSSLESS: []}
        self.together = False
        self.client = Client(self.answer)

    async def answer(self, client, chat, cmd, text):
        if not text.startswith(("/rip", "/amdl")):
            return
        number = text.split("/")[-1].split()[0]
        self.by_bot[chat].append(number)
        self.now[chat] += 1
        self.most[chat] = max(self.most[chat], self.now[chat])
        self.together |= min(self.now.values()) > 0
        await asyncio.sleep(self.seconds)
        self.now[chat] -= 1
        if self.broken and chat == ALAC:
            return
        caption = "Quality: 24bit-48kHz FLAC" if chat == LOSSLESS else "𝘽𝙄𝙏𝙍𝘼𝙏𝙀 ➺ ALAC 24bit/44.1kHz\n𝙋𝙇𝘼𝙏𝙁𝙊𝙍𝙈 ➺ #Apple"
        await client.emit(upload(cmd + 1, f"Song {number}", chat=chat, reply=cmd, text=caption))


async def work(rig, until=8.0):
    rig.h.start_background()
    rig.w.start()
    end = time.monotonic() + until
    while time.monotonic() < end:
        jobs = await rig.db.list_queue(limit=200)
        if all(j["status"] in ("done", "failed", "skipped", "partial") for j in jobs):
            break
        await asyncio.sleep(0.02)
    return {j["title"]: j for j in await rig.db.list_queue(limit=200)}


async def album(rig, name, source="discography_webui"):
    return await rig.db.enqueue_job(
        "album", f"{name} Artist", name, "Artist", name, 0, f"album:{name}", source, store="apple" if name[0] == "A" else ""
    )


async def test_an_artists_albums_use_both_bots_at_once(tmp_path: Path):
    bots = Bots()
    async with Rig(tmp_path, bots.client, Albums()) as rig:
        # The order they were listed in: everything from Tidal, then what only Apple Music has.
        for name in [f"T{i}" for i in range(8)] + [f"A{i}" for i in range(6)]:
            await album(rig, name)
        jobs = await work(rig)
        assert {j["status"] for j in jobs.values()} == {"done"}
        assert bots.together and bots.most == {ALAC: 3, LOSSLESS: 4}
        assert len(bots.by_bot[ALAC]) == 6 and len(bots.by_bot[LOSSLESS]) == 8


async def test_apple_music_helps_out_when_every_tidal_lane_is_busy(tmp_path: Path):
    bots = Bots()
    async with Rig(tmp_path, bots.client, Albums()) as rig:
        for i in range(12):
            await album(rig, f"B{i}")
        jobs = await work(rig)
        assert {j["status"] for j in jobs.values()} == {"done"}
        assert bots.most == {ALAC: 3, LOSSLESS: 4}
        numbers = bots.by_bot[ALAC] + bots.by_bot[LOSSLESS]
        assert len(numbers) == len(set(numbers)) == 12  # each album once


async def test_an_album_apple_music_lacks_goes_back_for_the_other_bot(tmp_path: Path):
    bots = Bots()
    async with Rig(tmp_path, bots.client, Albums()) as rig:
        for i in range(10):
            await album(rig, f"T{i}")
        jobs = await work(rig)
        assert {j["status"] for j in jobs.values()} == {"done"}
        assert bots.by_bot[ALAC] == [] and len(bots.by_bot[LOSSLESS]) == 10
        assert {j["attempts"] for j in jobs.values()} == {1}


async def test_an_album_the_apple_bot_cannot_deliver_still_arrives(tmp_path: Path):
    bots = Bots(broken=True)
    async with Rig(tmp_path, bots.client, Albums()) as rig:
        rig.w.REACTION_SECONDS = 0.3
        for i in range(6):
            await album(rig, f"B{i}")
        jobs = await work(rig, until=20)
        assert {j["status"] for j in jobs.values()} == {"done"}
        assert len(bots.by_bot[LOSSLESS]) == 6


async def test_songs_still_find_a_lane_while_albums_download(tmp_path: Path):
    bots = Bots(seconds=0.8)
    catalog = Albums(tidal={"Live": track("Live", n=901), "Next": track("Next", n=902)}, apple={"Next": track("Next", n=903, platform="apple")})
    async with Rig(tmp_path, bots.client, catalog) as rig:
        for i in range(12):
            await album(rig, f"B{i}")
        rig.h.start_background()
        rig.w.start()
        await asyncio.sleep(0.4)
        assert len(rig.w.active_jobs) == 7
        await rig.ask("Live", source="webhook")
        await rig.ask("Next", source="webhook_queue")
        rig.wake.set()
        await asyncio.sleep(0.3)
        assert {j["title"] for j in rig.w.active_jobs.values()} >= {"Live", "Next"}
        assert {j["status"] for j in (await work(rig)).values()} == {"done"}


@pytest.mark.parametrize("gone", ["alac", "lossless"])
async def test_one_bot_does_everything_when_the_other_is_missing(tmp_path: Path, gone):
    bots = Bots()
    async with Rig(tmp_path, bots.client, Albums()) as rig:
        del rig.h.bot_id_by_kind[gone]
        for i in range(5):
            await album(rig, f"B{i}")
        jobs = await work(rig)
        assert {j["status"] for j in jobs.values()} == {"done"}


def store_answer(*albums):
    results = [
        {
            "wrapperType": "collection", "collectionType": "Album", "collectionName": name, "artistName": "Karan Aujla",
            "trackCount": songs, "collectionId": i, "collectionViewUrl": f"https://music.apple.com/us/album/x/{i}",
        }
        for i, (name, songs) in enumerate(albums, 1)
    ]
    return lambda *_: (200, {}, json.dumps({"results": results}).encode())


async def test_apple_music_singles_are_found_when_a_single_is_wanted(tmp_path: Path):
    """Seen live: 'Mexico' was on Apple Music as 'Mexico - Single', but was taken for a wrong album."""
    async with Rig(tmp_path, Client()) as rig:
        both = store_answer(("Mexico (Slowed + Reverb) - Single", 1), ("Mexico", 12), ("Mexico - Single", 1))

        async def find(answer, **size):
            found = await TrackUrlResolver(rig.cfg, http_fetch=answer).resolve_itunes_album("Mexico", "Karan Aujla", **size)
            return found and (found.title, found.track_count)

        assert await find(both, track_count=1) == ("Mexico - Single", 1)
        assert await find(both, track_count=12) == ("Mexico", 12)
        assert await find(both) == ("Mexico", 12)  # nothing known: an album is wanted
        only_single = store_answer(("Mexico - Single", 1))
        assert await find(only_single) is None
        assert await find(only_single, track_count=12) is None  # songs would be missing


async def test_a_queued_release_keeps_its_link_after_a_restart(tmp_path: Path):
    from url_resolver import DiscographyAlbum, DiscographyResult

    async with Rig(tmp_path, Client()) as rig:
        single = DiscographyAlbum("7", "Mexico", "Karan Aujla", url="https://tidal.com/browse/album/7", release_type="SINGLE", track_count=1)

        async def listing(*_, **__):
            return DiscographyResult("1", "Karan Aujla", "", [single], 1, 0)

        rig.h.resolver.resolve_tidal_discography = listing
        assert (await rig.h.import_discography("Karan Aujla"))["queued"] == 1

    bots = Bots()
    async with Rig(tmp_path, bots.client) as rig:
        def unreachable(*_):
            raise OSError("no search should be needed")

        rig.w.resolver = TrackUrlResolver(rig.cfg, http_fetch=unreachable)
        rig.cfg.update(tidal_client_id="x", tidal_client_secret="y")
        jobs = await work(rig)
        assert jobs["Mexico"]["status"] == "done" and bots.by_bot[LOSSLESS] == ["7"]


async def test_links_of_a_long_album_list_do_not_expire(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        resolver = TrackUrlResolver(rig.cfg)
        for i in range(400):
            resolver.prime_apple_album_cache(f"Album {i}", "Artist", ResolvedAlbum("apple", f"u{i}", f"Album {i}", "Artist"))
        resolver._CACHE_TTL = 0.0
        assert resolver.get_primed_apple_primary_album("Album 0", "Artist").url == "u0"


async def test_an_older_database_gets_the_new_column(tmp_path: Path):
    db = Database(tmp_path / "old.db")
    await db.init()
    await db.conn.execute("ALTER TABLE queue_jobs DROP COLUMN store")
    await db.close()
    db = Database(tmp_path / "old.db")
    await db.init()
    assert (await db.enqueue_job("album", "New", "New", "Artist", "New", 0, "album:new", "discography_webui", store="apple"))[0] == "queued"
    assert (await db.claim_next_job(("album",), album_stores=("",))) is None
    assert (await db.claim_next_job(("album",), album_stores=("apple",)))["title"] == "New"
    await db.close()
