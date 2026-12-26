"""BitChord refuses a file with another length, so the server has to find the version with the right one.

'Mann Mera' lasts 3:20 in the film and 3:48 as the original, and only the film version was Archived.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from config import ConfigManager
from harvester import LogBuffer
from parser import names_another_song, same_length
from test_reliability import ALAC, AlbumTrack, Catalog, Client, Rig, track, upload
from url_resolver import TrackUrlResolver

ARTIST, FILM, ORIGINAL, VIDEO = "Gajendra Verma", 200, 228, "s_GR_TDK07I"
SONGS = {"Mann Mera": FILM, "Mann Mera (Original Version)": ORIGINAL, "Mann Mera (Instrumental)": 229}


def test_same_length():
    assert same_length(228, 218) and same_length(228, 238) and not same_length(228, 217)
    assert same_length(0, 228) and same_length(228, 0)


# ── Choosing in one store ─────────────────────────────────────────────────────


def store(tmp_path: Path, songs: dict[str, int]) -> TrackUrlResolver:
    """A resolver whose three stores all sell ``songs``, in this order."""
    cfg = ConfigManager(tmp_path)
    cfg.update(tidal_client_id="cid", tidal_client_secret="csec", tidal_country="US")
    numbered = list(enumerate(songs.items(), 1))

    def http(method, url, headers, body, timeout):
        if "oauth2/token" in url:
            return 200, {}, b'{"access_token":"tok","expires_in":86400}'
        if "searchResults" in url:
            refs = [{"id": str(n), "type": "tracks"} for n, _ in numbered]
            found = [{"id": "a", "type": "artists", "attributes": {"name": ARTIST}}]
            for n, (title, seconds) in numbered:
                found.append({
                    "id": str(n), "type": "tracks",
                    "attributes": {"title": title, "duration": f"PT{seconds // 60}M{seconds % 60}S", "mediaTags": ["LOSSLESS"]},
                    "relationships": {"artists": {"data": [{"id": "a", "type": "artists"}]}},
                })
            data = [{"id": "s", "type": "searchResults", "relationships": {"tracks": {"data": refs}}}]
            return 200, {}, json.dumps({"data": data, "included": found}).encode()
        if "itunes.apple.com/search" in url:
            results = [
                {
                    "wrapperType": "track", "kind": "song", "trackId": n, "artistName": ARTIST, "trackName": title,
                    "trackViewUrl": f"https://music.apple.com/us/album/x/9?i={n}", "trackTimeMillis": seconds * 1000,
                }
                for n, (title, seconds) in numbered
            ]
            return 200, {}, json.dumps({"resultCount": len(results), "results": results}).encode()
        return 404, {}, b""

    resolver = TrackUrlResolver(cfg, LogBuffer(), http_fetch=http)

    async def catalog_search(query, kind="tracks", limit=10):
        return {"tracks": {"items": [
            {"id": n, "title": t, "duration": s, "maximum_bit_depth": 16, "performer": {"name": ARTIST}} for n, (t, s) in numbered
        ]}}

    resolver.qobuz_client = SimpleNamespace(catalog_search=catalog_search)
    resolver.qobuz_configured = lambda: True
    return resolver


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["tidal", "qobuz", "itunes"])
@pytest.mark.parametrize("songs, wanted, found", [
    (SONGS, ORIGINAL, "Mann Mera (Original Version)"),  # not the exact title with the wrong length
    (SONGS, FILM, "Mann Mera"),
    (SONGS, FILM + 9, "Mann Mera"),
    (SONGS, 0, "Mann Mera"),  # nothing to compare: the exact title
    ({"Mann Mera": FILM}, ORIGINAL, "Mann Mera"),  # still found, so that nothing is lost
    ({"Mann Mera (Instrumental)": ORIGINAL, "Mann Mera": FILM}, ORIGINAL, "Mann Mera"),  # the right length alone isn't enough
])
async def test_store_prefers_the_right_length(tmp_path: Path, platform, songs, wanted, found):
    hit = await getattr(store(tmp_path, songs), f"resolve_{platform}")("Mann Mera", ARTIST, wanted)
    assert (hit.title, hit.duration) == (found, songs[found])


# ── Choosing between the stores ───────────────────────────────────────────────


def film(platform="tidal"):
    return track("Mann Mera", ARTIST, 1, platform, FILM)


def original(platform="apple"):
    return track("Mann Mera (Original Version)", ARTIST, 2, platform, ORIGINAL)


def links(*urls):
    return SimpleNamespace(
        reply_to_msg_id=None, document=None, media=None, message="", buttons=None,
        raw_text=f"Track: Mann Mera\nArtist: {ARTIST}\nDuration: 3m:48s\nPlatforms: Tidal",
        entities=[SimpleNamespace(url=u) for u in urls],
    )


def bots(*urls):
    """Bots that deliver what the link stands for: number 1 is the film version, number 2 the original."""

    async def script(client, chat, cmd, text):
        if text.startswith("/altlinks"):
            await client.emit(SimpleNamespace(**vars(links(*urls)), id=cmd + 1, chat_id=chat, sender_id=chat))
        elif text.startswith(("/rip", "/amdl")):
            title, seconds = ("Mann Mera", FILM) if "/1 " in text else ("Mann Mera (Original Version)", ORIGINAL)
            quality = "Quality: 16bit-44.1kHz " + ("ALAC" if chat == ALAC else "FLAC")
            await client.emit(upload(cmd + 1, title, ARTIST, seconds, chat, cmd, quality))

    return Client(script)


async def archive_film(rig):
    await rig.client.emit(upload(50, "Mann Mera", ARTIST, FILM))
    await rig.settle()


async def want(rig, media_id=VIDEO):
    return await rig.ask("Mann Mera", ARTIST, media_id=media_id, duration=ORIGINAL)


async def linked_length(rig, media_id=VIDEO):
    mapped = await rig.db.get_media_mapping(media_id)
    return (await rig.db.find_track_by_id(mapped["track_id"]))["duration"]


@pytest.mark.asyncio
async def test_another_store_has_the_right_version(tmp_path: Path):
    client = bots()
    async with Rig(tmp_path, client, Catalog(tidal={"Mann Mera": film()}, apple={"Mann Mera": original()})) as rig:
        await archive_film(rig)
        assert (await want(rig))[0] == "queued"
        job = await rig.run_next()
        assert job["status"] == "done", job["error"]
        assert client.sent == ["/amdl https://music.apple.com/us/song/x/2 #tgu"]
        assert await linked_length(rig) == ORIGINAL
        assert (await want(rig))[0] == "already_archived"


@pytest.mark.asyncio
async def test_song_linked_to_the_wrong_version_is_searched_again(tmp_path: Path):
    async with Rig(tmp_path, bots(), Catalog(tidal={"Mann Mera": film()}, apple={"Mann Mera": original()})) as rig:
        await archive_film(rig)
        wrong = await rig.db.find_archived("Mann Mera", ARTIST, FILM)
        await rig.h.map_request({"media_id": VIDEO, "title": "Mann Mera", "artists": ARTIST, "duration": ORIGINAL}, wrong)
        assert await linked_length(rig) == FILM
        assert (await want(rig))[0] == "queued"
        assert (await rig.run_next())["status"] == "done"
        assert await linked_length(rig) == ORIGINAL


@pytest.mark.asyncio
async def test_youtube_link_knows_the_right_version(tmp_path: Path):
    client = bots("https://open.qobuz.com/track/2", "https://listen.tidal.com/track/1")
    catalog = Catalog(tidal={"Mann Mera": film()})
    catalog.details = {
        "tidal": AlbumTrack("Mann Mera", ARTIST, FILM), "qobuz": AlbumTrack("Mann Mera (Original Version)", ARTIST, ORIGINAL),
    }
    async with Rig(tmp_path, client, catalog) as rig:
        await archive_film(rig)
        await want(rig)
        assert (await rig.run_next())["status"] == "done"
        assert client.sent[-1] == "/rip https://open.qobuz.com/track/2 #tgu"
        assert await linked_length(rig) == ORIGINAL


@pytest.mark.parametrize("known, title, another", [
    # Two links that a lookup really gave, each with the right length
    (["Mann mera ( original version ) Gajendraverma lyrics love story video song rajeev khandelwal 4k HD"], "Show Me Love (Radio Version)", True),
    (["Beautiful"], "Tootak", True),
    (["Beautiful"], "Beautiful (feat. Malkit Singh)", False),
    (["Mann Mera"], "Mann Mera (Original Version)", False),
    (["Ed Sheeran - Perfect (Lyrics)"], "Perfect", False),
    (["革命道中"], "革命道中 - On The Way", False),
    (["On The Way"], "革命道中 - On The Way", False),
    (["砂の女", "Suna No Onna"], "Suna no Onna", False),
    (["砂の女"], "Woman of Sand", False),  # two scripts can't be compared
    (["砂の女"], "革命道中", True),
    (["Beautiful"], "", False),
    ([""], "Tootak", False),
])
def test_titles_of_another_song(known, title, another):
    assert names_another_song(title, known) is another


@pytest.mark.asyncio
@pytest.mark.parametrize("artist", ["Robyn", ARTIST])  # the same artist has other songs of that length too
async def test_link_to_a_different_song_of_the_same_length_is_refused(tmp_path: Path, artist):
    client = bots("https://open.qobuz.com/track/208899")
    catalog = Catalog()
    catalog.details = {"qobuz": AlbumTrack("Show Me Love (Radio Version)", artist, ORIGINAL)}
    async with Rig(tmp_path, client, catalog) as rig:
        rig.w._backup_available = rig.w._alac_available = lambda: False
        await want(rig)
        job = await rig.run_next()
        assert job["status"] == "failed" and "another song (Show Me Love" in job["error"]
        assert [t.split()[0] for t in client.sent] == ["/altlinks"]


@pytest.mark.asyncio
async def test_nobody_has_the_right_version(tmp_path: Path):
    client = bots()
    async with Rig(tmp_path, client, Catalog(tidal={"Mann Mera": film()})) as rig:
        await archive_film(rig)
        await want(rig)
        job = await rig.run_next()
        assert (job["status"], job["error"]) == ("skipped", "only another version is archived (3:20 instead of 3:48)")
        # No search menus: they show the same Apple Music. And no new search each time the song is played.
        assert [t.split()[0] for t in client.sent] == ["/altlinks"]
        assert (await want(rig))[0] == "already_archived"
        assert (await want(rig, "anotherVid1"))[0] == "queued"


@pytest.mark.asyncio
async def test_only_version_is_still_downloaded(tmp_path: Path):
    client = bots()
    async with Rig(tmp_path, client, Catalog(tidal={"Mann Mera": film()})) as rig:
        await want(rig)
        assert (await rig.run_next())["status"] == "done"
        assert client.sent[-1] == "/rip https://tidal.com/browse/track/1 #tgu"
        assert await rig.titles() == ["Mann Mera"]


@pytest.mark.asyncio
async def test_busy_store_is_asked_again_before_another_version_is_taken(tmp_path: Path):
    catalog = Catalog(tidal={"Mann Mera": film()})
    catalog.pause_remaining = lambda: 60.0
    async with Rig(tmp_path, bots(), catalog) as rig:
        await want(rig)
        assert (await rig.run_next())["status"] == "pending"
        assert await rig.titles() == []
        catalog.pause_remaining = lambda: 0.0
        catalog.hits["apple"] = {"Mann Mera": original()}
        await rig.db.conn.execute("UPDATE queue_jobs SET next_try_at=''")
        assert (await rig.run_next())["status"] == "done"
        assert await rig.titles() == ["Mann Mera (Original Version)"]


@pytest.mark.asyncio
async def test_right_version_that_cannot_be_downloaded_is_tried_again_next_time(tmp_path: Path):
    async def script(client, chat, cmd, text):
        answer = vars(links())
        if chat == ALAC:
            answer |= {"raw_text": "❌ Not available in the configured account region", "reply_to_msg_id": cmd}
        await client.emit(SimpleNamespace(**answer, id=cmd + 1, chat_id=chat, sender_id=chat))

    async with Rig(tmp_path, Client(script), Catalog(tidal={"Mann Mera": film()}, apple={"Mann Mera": original()})) as rig:
        rig.w._backup_available = lambda: False
        await archive_film(rig)
        await want(rig)
        assert (await rig.run_next())["status"] == "skipped"
        assert (await want(rig))[0] == "queued"


# ── What BitChord is told ─────────────────────────────────────────────────────


def test_bitchord_gets_the_right_version_and_not_the_old_link(tmp_path: Path):
    from fastapi.testclient import TestClient

    from main import build_app
    from parser import ParsedTrack

    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        runtime = app.state.runtime
        runtime.config_mgr.update(archive_channel_id=-1009)
        for message, seconds in ((11, FILM), (12, ORIGINAL)):
            client.portal.call(runtime.db.upsert_track, message, ParsedTrack(
                title="Mann Mera", artist=ARTIST, album="", norm_title="mann mera", norm_artist="gajendra verma",
                version_tag="", duration=seconds, format="alac", bit_depth=24, sample_rate=48.0, file_size=1,
                file_name="x.m4a", source_bot="alac", caption="",
            ))
        wrong = client.portal.call(runtime.db.find_archived, "Mann Mera", ARTIST, FILM)
        client.portal.call(runtime.db.upsert_media_mapping, VIDEO, -1009, 11, "Mann Mera", ARTIST, ORIGINAL, wrong["id"])
        song = {"title": "Mann Mera", "artists": ARTIST, "duration": ORIGINAL, "media_id": VIDEO}
        headers = {"X-Webhook-Token": runtime.config_mgr.config.webhook_token}
        answer = client.post("/missing", headers=headers, json=song).json()
        assert (answer["status"], answer["mapping"]["msg_id"]) == ("already_archived", 12)
        batch = client.post("/missing/batch", headers=headers, json={"tracks": [song]}).json()
        assert [m["msg_id"] for m in batch["mappings"]] == [12]
