"""Whole albums nobody asked for: all day long, up to each bot's daily number, and never one album twice."""
from __future__ import annotations

import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import albums
import discovery
from albums import AlbumPicks
from bot_worker import BotWorker
from config import ConfigManager
from discovery import Discovery
from parser import names_artist
from test_discovery import india, listen
from test_reliability import ALAC, LOSSLESS, Client, Catalog, Rig, upload
from url_resolver import AlbumTrack, DiscographyAlbum, DiscographyResult, ResolvedAlbum, TrackUrlResolver, filter_discography_albums

pytestmark = pytest.mark.asyncio
BASE = {"tidal": "https://tidal.com/browse/album/", "qobuz": "https://open.qobuz.com/album/", "apple": "https://music.apple.com/us/album/x/"}


class Shops(Catalog):
    """``music``: artist -> album -> (stores that have it, its songs). The number in a link is the album's."""

    names_failed = 0

    def __init__(self, music, known_as=None):
        super().__init__()
        self.music, self.known_as, self.asked_for, self.paused, self.unlisted = music, known_as or {}, [], 0.0, set()
        self.credits = {}  # store -> whom it names for the songs
        self.list = [(artist, title) for artist, found in music.items() for title in found]

    def qobuz_configured(self):
        return True

    def names_paused(self):
        return True

    def pause_remaining(self):
        return self.paused

    def songs(self, url):
        artist, title = self.list[int(url.split("/")[-1])]
        return artist, title, self.music[artist][title][1]

    def _hit(self, platform, title, artists):
        stores, songs = self.music.get(artists, {}).get(title, ((), ()))
        if platform not in stores:
            return None
        return ResolvedAlbum(platform, BASE[platform] + str(self.list.index((artists, title))), title, artists, track_count=len(songs))

    async def resolve_tidal_album(self, album, artists=""):
        return self._hit("tidal", album, artists)

    async def resolve_qobuz_album(self, album, artists="", exclude_urls=None):
        return self._hit("qobuz", album, artists)

    async def resolve_itunes_album(self, album, artists="", *, store="US", track_count=0):
        return self._hit("apple", album, artists)

    async def album_tracks(self, platform, url):
        artist, title, songs = self.songs(url)
        artist = self.credits.get(url.split("/")[2], artist)
        return [] if title in self.unlisted else [AlbumTrack(s, artist, 200) for s in songs]

    async def resolve_tidal_discography(self, name, *, include_singles=False, merge_apple=True, merge_qobuz=False, include_eps=True):
        self.asked_for.append(name)
        if name not in self.music:
            raise RuntimeError(f"No Tidal artist found matching '{name}'.")
        found = []
        for title, (stores, songs) in self.music[name].items():
            if stores == ("qobuz",) and not merge_qobuz:
                continue
            platform = next(p for p in ("tidal", "qobuz", "apple") if p in stores)
            if len(songs) > 2 or include_singles:
                found.append(DiscographyAlbum("", title, name, BASE[platform] + str(self.list.index((name, title))), "ALBUM", len(songs), platform=platform))
        return DiscographyResult("1", self.known_as.get(name, name), "", found, len(found), 0)


def bots(shops, skip=(), says=None):
    async def answer(client, chat, cmd, text):
        if says:
            return await client.emit(SimpleNamespace(
                id=cmd + 1, chat_id=chat, sender_id=chat, reply_to_msg_id=cmd, raw_text=says, message=says,
                document=None, media=None, buttons=None, entities=None))
        artist, title, songs = shops.songs(text.split()[1])
        caption = "Quality: 24bit-48kHz FLAC" if chat == LOSSLESS else "𝘽𝙄𝙏𝙍𝘼𝙏𝙀 ➺ ALAC 24bit/44.1kHz\n𝙋𝙇𝘼𝙏𝙁𝙊𝙍𝙈 ➺ #Apple"
        for n, song in enumerate(songs, 1):
            if song not in skip:
                await client.emit(upload(cmd * 1000 + n, song, artist, chat=chat, reply=cmd, text=caption))
    return Client(answer)


async def start(rig, monkeypatch, listens, per_day=90, at=(1, 14)):
    async def now(func, *args):
        return func(*args)

    monkeypatch.setattr(discovery.netutil, "run_blocking", now)
    monkeypatch.setattr(discovery.netutil, "fetch", lambda *a: (200, {}, json.dumps({"payload": {"listens": listens}}).encode()))
    rig.cfg.update(discovery_enabled=True, discovery_user="someone", discovery_albums_per_day=per_day)
    rig.w.running = True
    rig.w.pick_bots = lambda: ["lossless", "alac"]
    d = Discovery(rig.cfg, rig.db, rig.w, rig.catalog, rig.logs, rig.wake)
    d._now = lambda: india(*at)
    d.albums.ARTIST_GAP = 0.0
    return d


async def run(rig, d, rounds=6):
    for _ in range(rounds):
        d.albums._next.clear()
        await d.step()
        while (job := await rig.db.claim_next_job()) is not None:
            await rig.w.process_job(job, primary_bot="apple_1" if job["store"] == "apple" else "lossless_1")
            await rig.settle()
    await d.step()


def many(n, stores=("tidal", "apple"), songs=4, start=0):
    return {f"Album {i}": (stores, [f"Song {i}-{k}" for k in range(songs)]) for i in range(start, start + n)}


async def states(rig):
    return {r["title"]: r["state"] for r in await rig.db.conn.fetch("SELECT * FROM discovery_albums ORDER BY place")}


async def test_albums_come_by_day_from_both_bots_and_none_comes_twice(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": {
        "On Qobuz": (("tidal", "qobuz", "apple"), ["Q1", "Q2", "Q3"]), "On Tidal": (("tidal",), ["T1", "T2", "T3"]),
        "On Apple": (("apple",), ["A1", "A2", "A3"]), "Single": (("tidal",), ["S1"]),
    }})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("Q1", "Played")])
        assert d.is_on() and d.turns() == []
        await run(rig, d)
        assert d.status()["state"] == "albums" and d.status()["songs"] is False
        assert await rig.titles() == ["A1", "A2", "A3", "Q1", "Q2", "Q3", "T1", "T2", "T3"]
        assert len(rig.client.sent) == 3
        links = {c.split()[0] + " " + c.split()[1].split("/")[2] for c in rig.client.sent}
        assert links == {"/rip open.qobuz.com", "/rip tidal.com", "/amdl music.apple.com"}
        assert d.status()["albums"] == {"today": 3, "per_day": 180, "new": 0, "saved": 3, "have": 0, "missing": 0}
        assert [j["status"] for j in await rig.db.list_queue()] == ["done"] * 3


async def test_each_bot_gets_its_number_spread_over_the_day(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": many(400)})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        d.albums.PER_VISIT = 400
        await d._read_history()
        clock = [time.monotonic(), india(2, 0)]
        monkeypatch.setattr(albums.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(AlbumPicks, "settle", lambda self: nothing())
        monkeypatch.setattr(BotWorker, "spare_bots", lambda self: ["lossless", "alac"])
        d._now = lambda: int(clock[1])
        hours = {}
        for _ in range(1440 * 2 + 60):  # two days and an hour, in minutes
            await d.albums.step()
            hours[(clock[1] - india(2, 0)) // 3600] = dict(d.albums._asked)
            clock[0] += 60.0; clock[1] += 60
        assert hours[23] == hours[47] == {"lossless": 90, "alac": 90}
        assert 40 <= hours[11]["lossless"] <= 50 and 1 <= hours[48]["alac"] <= 5
        # It goes on where it was after a restart.
        again = Discovery(rig.cfg, rig.db, rig.w, rig.catalog, rig.logs, rig.wake)
        again._now = d._now
        await again.albums._count()
        assert again.albums._asked == d.albums._asked


async def nothing():
    return set()


async def test_stop_is_for_albums_too_and_zero_turns_them_off(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": many(3)})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        await d.step(); d.albums._next.clear(); await d.step()
        assert sorted(j["store"] for j in await rig.db.list_queue()) == ["apple", "lossless"]
        d.stop_now()
        assert not d.is_on() and d.status()["state"] == "off"
        await d.rest()
        assert await rig.db.list_queue() == [] and set((await states(rig)).values()) == {"new"}
        d.start_now()  # the schedule goes on: albums, but no single songs by day
        assert d.is_on() and d.turns() == [] and d.status()["state"] == "albums"
        d.start_now(songs=True)
        assert len(d.turns()) == 3
        d.stop_now()
        d._now = lambda: india(2, 0, 1)
        assert d.is_on()
        rig.cfg.update(discovery_albums_per_day=0)
        assert d.is_on() and d.turns() == ["backup"]
        d._now = lambda: india(2, 12)
        assert not d.is_on()


async def test_songs_an_album_lacks_are_fetched_alone_and_right_away(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": {"Known": (("tidal", "apple"), [f"K{i}" for i in range(12)]), "Whole": (("tidal",), ["K0", "K1", "K2"])}})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        for i in range(7):
            await rig.client.emit(upload(i + 1, f"K{i}", "Played"))
        await rig.settle()
        d = await start(rig, monkeypatch, [listen("K1", "Played")])
        rig.w.pick_bots = lambda: ["lossless", "alac", "backup"]
        for _ in range(4):
            d.albums._next.clear(); d._next_song.clear()
            await d.step()
        assert rig.client.sent == [] and await states(rig) == {"Known": "have", "Whole": "have"}
        lacking = await rig.db.conn.fetch("SELECT * FROM discovery_songs WHERE video_id=''")
        assert sorted(r["title"] for r in lacking) == ["K10", "K11", "K7", "K8", "K9"]
        assert {r["read"] for r in lacking} == {1}  # without a YouTube ID they can't lead to others
        # They are asked for by day, a few at a time, although no other single song is.
        await rig.db.conn.execute("INSERT INTO discovery_songs(key, video_id, title, artists) VALUES('k', 'v', 'Radio', 'X')")
        jobs = await rig.db.list_queue()
        assert {j["title"] for j in jobs} < {"K10", "K11", "K7", "K8", "K9"} and {j["store"] for j in jobs} == {"backup"} and d.status()["state"] == "albums"
        # A stop takes them back, and they go on after it.
        d.stop_now()
        await d.rest()
        assert await rig.db.list_queue() == []
        d.start_now()
        for _ in range(12):
            d._next_song.clear()
            await d.step()
            while (job := await rig.db.claim_next_job()) is not None:
                await rig.db.complete_job(job["id"], "done")
        songs = {r["title"]: r["state"] for r in await rig.db.conn.fetch("SELECT * FROM discovery_songs")}
        assert songs == {**dict.fromkeys(["K10", "K11", "K7", "K8", "K9"], "saved"), "Radio": "new"}


@pytest.mark.parametrize("songs, archived, fetched", [(12, 6, True), (12, 7, False), (30, 22, True), (30, 23, False), (3, 1, True)])
async def test_an_album_must_bring_enough_new_songs(tmp_path: Path, monkeypatch, songs, archived, fetched):
    shops = Shops({"Played": {"Album": (("tidal",), [f"K{i}" for i in range(songs)])}})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        for i in range(archived):
            await rig.client.emit(upload(i + 1, f"K{i}", "Played"))
        await rig.settle()
        d = await start(rig, monkeypatch, [listen("K1", "Played")])
        await run(rig, d, rounds=3)
        assert len(rig.client.sent) == fetched
        waiting = await rig.db.conn.fetch("SELECT * FROM discovery_songs WHERE soon=1")
        assert len(waiting) == (0 if fetched else songs - archived)


async def test_what_did_not_arrive_is_asked_for_alone(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": {"Album": (("tidal",), ["One", "Two", "Atmos", "Four"])}})
    async with Rig(tmp_path, bots(shops, skip={"Atmos"}), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        await run(rig, d)
        assert await rig.titles() == ["Four", "One", "Two"] and await states(rig) == {"Album": "saved"}
        assert [r["title"] for r in await rig.db.conn.fetch("SELECT title FROM discovery_songs WHERE soon=1")] == ["Atmos"]
        # No store has it alone, so it is given up without a place among the songs that need attention.
        assert await rig.db.count_jobs("failed") == 0


async def test_an_album_one_bot_cannot_get_goes_to_the_other(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": {"Album": (("tidal", "apple"), ["One", "Two", "Three"])}})

    async def answer(client, chat, cmd, text):
        if chat == LOSSLESS:
            said = "This album is unavailable"
            return await client.emit(SimpleNamespace(
                id=cmd + 1, chat_id=chat, sender_id=chat, reply_to_msg_id=cmd, raw_text=said, message=said,
                document=None, media=None, buttons=None, entities=None))
        await bots(shops).script(client, chat, cmd, text)

    async with Rig(tmp_path, Client(answer), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        rig.cfg.update(download_timeout=1)
        await run(rig, d)
        assert [c.split()[0] for c in rig.client.sent] == ["/rip", "/amdl"]
        assert await states(rig) == {"Album": "saved"} and len(await rig.titles()) == 3


@pytest.mark.parametrize("says", [
    "You have reached your daily album limit (100). Try again tomorrow.", "Rate limit: 100 albums. Try again in 5 hours",
])
async def test_a_bots_daily_limit_stops_only_its_albums(tmp_path: Path, monkeypatch, says):
    shops = Shops({"Played": many(3, stores=("tidal",))})
    async with Rig(tmp_path, bots(shops, says=says), shops) as rig:
        rig.cfg.update(download_timeout=1)
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        await run(rig, d)
        assert len(rig.client.sent) == 1 and set((await states(rig)).values()) == {"new"}
        assert rig.w.album_limit_reached("lossless") and rig.w.cooldown_remaining("lossless") == 0.0
        assert not rig.w._resting("lossless")


async def test_nobody_waits_for_an_album_that_was_not_asked_for(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": {"Album": (("tidal",), ["One", "Two", "Three"])}})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        await d.step(); d.albums._next.clear(); await d.step()
        assert [j["kind"] for j in await rig.db.list_queue()] == ["album"]
        status, _ = await rig.ask("One", "Played", source="webhook", album="Album")
        assert status == "queued" and (await rig.db.claim_next_job())["title"] == "One"


async def test_artists_the_owner_plays_come_first_and_get_a_few_albums_each(tmp_path: Path, monkeypatch):
    rank = AlbumPicks._rank
    played = [("Often, Guest", 5), ("Once", 1), ("Various Artists", 9)]
    similar = [("Like & Other", 80.0), ("Often", 10.0), ("Less", 2.0)]
    assert rank(played, similar, {}, 0) == ["Often", "Once", "Like", "Less"]
    seen = {"often": (1, 3, 9), "once": (1, 0, 9), "like": (1, 5, 9)}
    assert rank(played, similar, seen, 5) == ["Often", "Less", "Like"]  # 'Once' has nothing new
    assert "Once" in rank(played, similar, seen, 10)  # until it has been a while
    shops = Shops({"Played": many(20), "Similar": many(20, start=50)})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        await rig.db.conn.execute("INSERT INTO discovery_songs(key, video_id, title, artists, state) VALUES('k', 'v', 'S', 'Similar', 'saved')")
        await d._read_history()
        await d.albums._visit(); await d.albums._visit()
        assert len(await states(rig)) == 16 and shops.asked_for == ["Played", "Similar"]


async def test_another_artist_of_the_same_name_is_left_alone(tmp_path: Path, monkeypatch):
    shops = Shops({"King": many(5)})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        for i in range(3):
            await rig.client.emit(upload(i + 1, f"Hit {i}", "King", text=f"Album: Ours\nTrack: Hit {i}\nQuality: 24bit-48kHz FLAC"))
        await rig.settle()
        d = await start(rig, monkeypatch, [listen("Hit 1", "King")])
        await d.step(); await d.step()
        assert await states(rig) == {} and rig.client.sent == []
        # One release we have a song from is proof enough, even if it is a single.
        shops.music["King"]["Hit 1"] = (("tidal",), ["Hit 1"])
        shops.list.append(("King", "Hit 1"))
        d.albums._artists = ["King"]
        await d.albums._visit()
        assert len(await states(rig)) == 5
    other = Shops({"Queen": many(3)}, known_as={"Queen": "Somebody Else"})
    async with Rig(tmp_path / "2", bots(other), other) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Queen")])
        await d.step(); await d.step()
        assert await states(rig) == {}


async def test_large_compilations_are_wanted(tmp_path: Path, monkeypatch):
    songs = [f"Hit {i}" for i in range(120)]
    shops = Shops({"Various Artists": {"Party 2020": (("qobuz",), songs)}})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        await rig.client.emit(upload(1, "Hit 7", "Someone", text="Album: Party 2020 [2020] by Various Artists\nTrack: Hit 7\nQuality: 24bit-48kHz FLAC"))
        await rig.settle()
        d = await start(rig, monkeypatch, [])
        d.albums.MAX_COPIES_WAITING = 1000
        await run(rig, d, rounds=2)
        assert await states(rig) == {"Party 2020": "saved"} and len(await rig.titles()) >= 120


async def test_waits_for_stores_and_for_other_work(tmp_path: Path, monkeypatch):
    shops = Shops({"Played": {"Apple": (("apple",), ["1", "2", "3"]), "Odd": (("tidal",), ["4", "5", "6"])}})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Played")])
        await d._read_history(); await d.albums._count(); await d.albums._visit()
        await rig.ask("Wanted", source="playlist_webui")
        await d.albums.step()
        assert len(await rig.db.list_queue()) == 1  # what somebody asked for goes first
        await rig.db.cancel_all_pending()
        shops.unlisted = {"Odd"}
        for _ in range(AlbumPicks.MAX_FAILED):
            d.albums._next.clear()
            await d.albums._ask("lossless")
        assert (await states(rig))["Odd"] == "new"  # @my_apple_bot may still know it
        shops.paused = 60.0
        d.albums._next.clear()
        await d.albums._ask("alac")
        assert (await states(rig)) == {"Apple": "asked", "Odd": "new"}


async def test_albums_named_by_a_sign_are_told_apart(tmp_path: Path, monkeypatch):
    names = ["+", "× (Deluxe Edition)", "÷ (Deluxe)", "=", "-"]
    assert len({albums.make_album_dedupe_key(n, "Ed Sheeran") for n in names}) == 5
    assert albums.make_album_dedupe_key("÷", "Ed Sheeran") == albums.make_album_dedupe_key("÷ (Deluxe)", "Ed Sheeran")
    listed = [DiscographyAlbum("", n, "Ed Sheeran", f"https://tidal.com/browse/album/{i}", "ALBUM", 12) for i, n in enumerate(names)]
    assert len(filter_discography_albums(listed)) == 5
    shops = Shops({"Ed Sheeran": {n: (("tidal",), [f"Song {k}{i}" for i in "abcd"]) for k, n in enumerate(names)}})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "Ed Sheeran")])
        await run(rig, d, rounds=8)
        assert set((await states(rig)).values()) == {"saved"} and len(await states(rig)) == 5


async def test_songs_already_waiting_for_the_night_are_taken_along(tmp_path: Path):
    async with Rig(tmp_path, Client(), Shops({})) as rig:
        await rig.db.conn.execute("INSERT INTO discovery_songs(key, video_id, title) VALUES('a', '', 'Lacking'), ('b', 'v', 'Radio')")
        await rig.db.conn.execute("DROP INDEX idx_discovery_songs_soon")
        await rig.db.conn.execute("ALTER TABLE discovery_songs DROP COLUMN soon")
        await rig.db.commit()
    async with Rig(tmp_path, Client(), Shops({})) as rig:
        assert {r["title"]: r["soon"] for r in await rig.db.conn.fetch("SELECT * FROM discovery_songs")} == {"Lacking": 1, "Radio": 0}


async def test_an_album_by_a_similar_name_is_not_fetched(tmp_path: Path, monkeypatch):
    shops = Shops({"The Neighbourhood": {
        "Community Protected": (("apple",), ["A", "B", "C"]), "Wiped Out!": (("tidal", "qobuz", "apple"), ["D", "E", "F"]),
    }})
    shops.credits = {"music.apple.com": "The Neighbourhood Watch", "open.qobuz.com": "Neighbourhood Kids"}
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "The Neighbourhood")])
        await run(rig, d)
        assert await states(rig) == {"Community Protected": "missing", "Wiped Out!": "saved"}
        assert [c.split()[1] for c in rig.client.sent] == ["https://tidal.com/browse/album/1"]  # from the artist's own list


@pytest.mark.parametrize("credit, artist, same", [
    ("The Neighbourhood Watch", "The Neighbourhood", False), ("Queen Naija", "Queen", False), ("Weeknd", "The Weeknd", True),
    ("Seedhe Maut & Raga", "Seedhe Maut", True), ("陳綺貞 (Cheer Chen)", "Cheer Chen", True), ("Tiësto", "Tiesto", True),
    ("Florence And The Machine", "Florence + The Machine", True), ("Mohit Chauhan, A.R. Rahman", "A. R. Rahman", True),
    ("Vishal & Shekhar", "Vishal-Shekhar", True), ("", "X", False),
])
async def test_which_credits_name_an_artist(credit, artist, same):
    assert names_artist(credit, artist) == same


async def test_apple_music_lists_only_the_artists_own_albums(tmp_path: Path):
    found = [
        {"wrapperType": "collection", "collectionType": "Album", "artistName": name, "collectionName": title, "collectionId": i, "artistId": i,
         "collectionViewUrl": f"https://music.apple.com/us/album/x/{i}", "trackCount": 10}
        for i, (name, title) in enumerate([("The Neighbourhood", "I Love You."), ("The Neighbourhood Watch", "Community Protected")], 1)
    ]
    resolver = TrackUrlResolver(ConfigManager(tmp_path))

    async def request(kind, params):
        return found if params["country"] == "US" else []

    resolver._itunes_request = request
    albums_found = await resolver._fetch_itunes_artist_discography("The Neighbourhood")
    assert [a.title for a in albums_found] == ["I Love You."]


async def test_of_two_artists_with_one_name_only_the_right_one_counts(tmp_path: Path):
    def apple(title, page):
        return DiscographyAlbum("", title, "One Direction", f"https://music.apple.com/us/album/x/{title}", "ALBUM", 10, platform="apple", page=page)

    tidal = [DiscographyAlbum("", "FOUR", "One Direction", "https://tidal.com/browse/album/1", "ALBUM", 12)]
    resolver = TrackUrlResolver(ConfigManager(tmp_path))
    resolver.tidal_configured = lambda: True

    async def artists(*_):
        return [("1", "One Direction")]

    async def on_tidal(*_):
        return tidal

    async def on_apple(*_, **__):
        return [apple("Four (Deluxe)", "7"), apple("Only On Apple", "7"), apple("The Light", "8")]

    resolver._resolve_tidal_artists, resolver._fetch_tidal_artist_albums = artists, on_tidal
    resolver._fetch_itunes_artist_discography = on_apple
    found = await resolver.resolve_tidal_discography("One Direction")
    assert sorted(a.title for a in found.albums) == ["FOUR", "Only On Apple"]
    tidal.clear()  # nothing to compare with
    found = await resolver.resolve_tidal_discography("One Direction", max_albums=99)
    assert len(found.albums) == 3


async def test_albums_only_qobuz_lists_are_left_out(tmp_path: Path, monkeypatch):
    shops = Shops({"One Direction": {"Stickman": (("qobuz",), ["A", "B", "C"]), "FOUR": (("tidal", "qobuz"), ["D", "E", "F"])}})
    async with Rig(tmp_path, bots(shops), shops) as rig:
        d = await start(rig, monkeypatch, [listen("x", "One Direction")])
        await run(rig, d)
        assert await states(rig) == {"FOUR": "saved"} and rig.client.sent == ["/rip https://open.qobuz.com/album/1 #tgu"]


async def test_the_list_from_before_is_cleaned_once(tmp_path: Path):
    async with Rig(tmp_path, Client(), Shops({})) as rig:
        await rig.db.conn.execute(
            "INSERT INTO discovery_albums(key, title, link, state) VALUES('a', 'Q', '{\"platform\": \"qobuz\"}', 'new'), "
            "('b', 'T', '{\"platform\": \"tidal\"}', 'new'), ('c', 'S', '{\"platform\": \"apple\"}', 'saved')")
        await rig.db.conn.execute("DELETE FROM meta WHERE key='albums_by_namesakes_removed'")
        await rig.db.commit()
    for _ in range(2):
        async with Rig(tmp_path, Client(), Shops({})) as rig:
            assert sorted(await states(rig)) == ["S", "T"]


async def test_without_the_backup_bot_the_other_two_take_turns_with_them(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, bots(Shops({})), Shops({})) as rig:
        d = await start(rig, monkeypatch, [], per_day=1)
        del rig.w.pick_bots
        await d._read_history()
        rig.cfg.update(discovery_per_hour=360)
        await rig.db.add_discovery_songs([(f"Lacking {i}", "X", 200) for i in range(400)])
        await rig.db.conn.execute("INSERT INTO discovery_songs(key, video_id, title, artists) VALUES('k', 'v', 'Radio', 'X')")
        d.MAX_ACTIVE = d.MAX_ASKED = 10_000
        clock = [time.monotonic()]
        monkeypatch.setattr(discovery.time, "monotonic", lambda: clock[0])

        async def five_minutes(hour):
            before = await rig.db.list_queue(limit=500)
            d._now = lambda: india(2, hour)
            for _ in range(61):
                await d.step()
                clock[0] += 5.0
            new = (await rig.db.list_queue(limit=500))
            assert "Radio" not in [j["title"] for j in new]
            stores = [j["store"] for j in new if j["id"] not in {b["id"] for b in before}]
            return {b: stores.count(b) for b in ("backup", "lossless", "alac")}

        got = await five_minutes(14)
        assert 9 <= got["backup"] <= 11 and got["lossless"] == got["alac"] == 0  # at once, by day
        rig.w.use_backup(False)
        for hour in (14, 1):  # by day and before four in the morning
            got = await five_minutes(hour)
            assert got["backup"] == 0 and 9 <= got["lossless"] + got["alac"] <= 11 and abs(got["lossless"] - got["alac"]) <= 1
        got = await five_minutes(5)  # their own hours: two a minute each, and what albums lack goes first
        assert 9 <= got["lossless"] <= 11 and 9 <= got["alac"] <= 11
        rig.w.use_backup(True)
        rig.w._resting_until["backup"] = clock[0] + 1e6  # down, although it is switched on
        for hour in (14, 1):
            got = await five_minutes(hour)
            assert got["backup"] == 0 and 9 <= got["lossless"] + got["alac"] <= 11
