"""Today's playlist: at least 100 songs that are archived, unplayed, varied, and new every morning."""
from __future__ import annotations

import json
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from main import build_app
from parser import make_dedupe_key
from picks import INDIA, Picks
from song_names import SongName, parse_radio
from test_reliability import ARCHIVE, Client, Rig
from url_resolver import SearchUnavailable

pytestmark = pytest.mark.asyncio


class Covers:
    def __init__(self):
        self.down, self.gone, self.asked = False, set(), []

    async def songs_by_id(self, ids):
        self.asked.append(ids)
        if self.down:
            raise SearchUnavailable("HTTP 429")
        return [SongName("t", "a", 1, i, "Album", cover=f"https://img/{i}=w544-h544") for i in ids if i not in self.gone]


async def saved(rig, count, first=0, *, artist=lambda i: f"Artist {i}", state="saved", votes=lambda i: 1, distance=1, heard=0, mapped=True):
    for i in range(first, first + count):
        title, name = f"Song {i}", artist(i)
        await rig.db.conn.execute(
            "INSERT INTO discovery_songs(key, video_id, title, artists, duration, distance, votes, heard_at, state) VALUES(?, ?, ?, ?, 200, ?, ?, ?, ?)",
            (make_dedupe_key(title, name), f"v{i}", title, name, distance, votes(i), heard, state),
        )
        if mapped:
            await rig.db.upsert_media_mapping(f"v{i}", ARCHIVE, 5000 + i, title, name, 200)
    await rig.db.commit()


def picker(rig, *, day=5, hour=9):
    rig.cfg.update(discovery_user="someone")
    p = Picks(rig.cfg, rig.db, Covers(), rig.logs)
    p.clock = datetime(2027, 1, day, hour, tzinfo=INDIA)
    p._now = lambda: p.clock
    return p


async def ids(p):
    return [s["media_id"] for s in (await p.today())["songs"]]


async def test_what_bitchord_gets(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await saved(rig, 300)
        p = picker(rig)
        assert await p.today() == {"status": "ok", "title": "Picked for you", "day": ""}
        await p.make()
        answer = await p.today()
        assert len(answer["songs"]) == 120 and answer["day"] == "2027-01-05"
        song = answer["songs"][0]
        n = int(song["media_id"][1:])
        assert (song["title"], song["artists"], song["duration"]) == (f"Song {n}", f"Artist {n}", 200)
        assert (song["chat_id"], song["msg_id"], song["tdlib_msg_id"]) == (ARCHIVE, 5000 + n, (5000 + n) << 20)
        assert song["cover"] == f"https://img/v{n}=w544-h544" and song["album"] == "Album"
        assert await p.today("2027-01-05") == {"status": "ok", "title": "Picked for you", "day": "2027-01-05"}
        assert len((await p.today("2027-01-04"))["songs"]) == 120
        # The same list after a restart.
        again = picker(rig)
        assert await ids(again) == await ids(p) and not again.resolver.asked


async def test_new_every_morning_and_nothing_comes_back_for_two_weeks(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, Client()) as rig:
        await saved(rig, 1900)
        p = picker(rig, day=1, hour=8)
        seen, now = Counter(), time.time()
        monkeypatch.setattr("picks.time.time", lambda: now + (p.clock - datetime(2027, 1, 1, tzinfo=INDIA)).total_seconds())
        for _ in range(14):
            assert (await p._current())["day"] != p._day()
            await p.make()
            assert (await p._current())["day"] == p._day()
            today = await ids(p)
            assert len(set(today)) == 120
            seen.update(today)
            p.clock += timedelta(hours=23, minutes=59)
            assert (await p._current())["day"] == p._day()  # until the next morning it stays the same
            p.clock += timedelta(minutes=1)
        assert max(seen.values()) == 1
        await p.make()
        assert len(await ids(p)) == 120


@pytest.mark.parametrize("pool", [100, 119, 121, 134, 140])
async def test_never_fewer_than_a_hundred_when_there_are_a_hundred(tmp_path: Path, pool):
    async with Rig(tmp_path, Client()) as rig:
        await saved(rig, pool, artist=lambda i: f"Artist {i % 3}")  # nearly all by the same few artists
        p = picker(rig)
        for _ in range(3):  # also when all of them were shown the day before
            await p.make()
            assert 100 <= len(await ids(p)) == min(pool, 120)
            p.clock += timedelta(days=1)


async def test_only_unplayed_songs_that_are_in_the_archive(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await saved(rig, 150)
        await saved(rig, 20, 1000, mapped=False)
        await saved(rig, 20, 2000, state="new")
        await rig.db.conn.execute("UPDATE discovery_songs SET played=1 WHERE video_id='v3'")
        await rig.db.conn.execute(
            "INSERT INTO discovery_seeds(key, title, artists) VALUES(?, 'Song 4', 'Artist 4')", (make_dedupe_key("Song 4", "Artist 4"),)
        )
        await rig.db.upsert_media_mapping("v6", ARCHIVE, 5005, "Song 6", "Artist 6", 200)  # the same file as v5
        p = picker(rig)
        p.SIZE, p.SPARE = 1000, 0
        await p.make()
        got = await ids(p)
        assert not {"v3", "v4"} & set(got) and len({"v5", "v6"} & set(got)) == 1
        assert len(got) == 147 and all(int(v[1:]) < 1000 for v in got)
        await rig.db.forget_tracks([5010])  # deleted from the Archive during the day
        assert "v10" not in await ids(p)


async def test_close_songs_first_and_no_more_than_two_by_one_artist(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await saved(rig, 200, artist=lambda i: f"Loved & Friend {i}", votes=lambda i: 9)
        await saved(rig, 130, 200, votes=lambda i: 5)
        await saved(rig, 200, 400, votes=lambda i: 1)
        await saved(rig, 200, 700, distance=2, votes=lambda i: 50)
        p = picker(rig)
        await p.make()
        got = [int(v[1:]) for v in await ids(p)]
        assert sum(n < 200 for n in got) == 2 and sum(200 <= n < 330 for n in got) == 118


async def test_this_weeks_music_counts(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        now = int(time.time())
        await saved(rig, 135, votes=lambda i: 3, heard=now - 30 * 86400)
        await saved(rig, 135, 500, votes=lambda i: 2, heard=now - 86400)
        p = picker(rig)
        await p.make()
        assert all(v >= "v500" for v in await ids(p))


async def test_songs_already_there_fill_up_a_short_list(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await saved(rig, 60)
        await saved(rig, 300, 1000, state="have")
        p = picker(rig)
        await p.make()
        got = [int(v[1:]) for v in await ids(p)]
        assert len(got) == 120 and sum(n < 1000 for n in got) == 60


async def test_covers(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await saved(rig, 300)
        p = picker(rig)
        p.resolver.gone = {f"v{i}" for i in range(0, 300, 15)}  # not on YouTube Music any more
        await p.make()
        got = await p.today()
        assert len(got["songs"]) >= 100 and not {s["media_id"] for s in got["songs"]} & p.resolver.gone
        p.clock += timedelta(days=1)
        p.resolver.down = True
        for _ in range(p.COVER_TRIES - 1):
            await p.make()
            assert (await p.today())["day"] == "2027-01-05"  # yesterday's list stays for now
        await p.make()
        got = await p.today()
        assert got["day"] == "2027-01-06" and len(got["songs"]) == 120 and got["songs"][0]["cover"] == ""


async def test_nothing_without_a_history(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        p = picker(rig)
        await p.make()
        assert "songs" not in await p.today() and not p.resolver.asked
        await saved(rig, 200)
        await p.make()
        rig.cfg.update(discovery_user="")
        assert (await p.today())["day"] == ""


async def test_a_large_list_is_no_burden(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await rig.db.conn.executemany(
            "INSERT INTO discovery_songs(key, video_id, title, artists, votes, state) VALUES(?, ?, ?, ?, ?, 'saved')",
            ((f"k{i}", f"v{i}", f"Song {i}", f"Artist {i % 9000}", i % 40) for i in range(100_000)),
        )
        await rig.db.conn.executemany(
            "INSERT INTO media_mappings(media_id, chat_id, msg_id, title, updated_at) VALUES(?, 1, ?, 'x', '')", ((f"v{i}", i + 1) for i in range(100_000))
        )
        await rig.db.commit()
        p = picker(rig)
        started = time.process_time()
        await p.make()
        assert len(await ids(p)) == 120 and time.process_time() - started < 1.0


def test_only_with_the_token(tmp_path: Path):
    with TestClient(build_app(data_dir=tmp_path, start_telegram=False)) as client:
        for path in ("/picks", "/missing/picks"):
            assert client.get(path).status_code == 401
            token = client.app.state.runtime.config_mgr.config.webhook_token
            assert client.get(path, headers={"X-Webhook-Token": token}).json()["day"] == ""


async def test_a_radio_brings_the_covers():
    item = {"playlistPanelVideoRenderer": {
        "videoId": "v", "title": {"runs": [{"text": "Song"}]}, "longBylineText": {"runs": [{"text": "Joji • Nectar • 2020"}]},
        "lengthText": {"runs": [{"text": "3:05"}]},
        "thumbnail": {"thumbnails": [{"url": "https://yt3/x=w60-h60-l90-rj"}, {"url": "https://yt3/x=w120-h120-l90-rj"}]},
        "navigationEndpoint": {"watchEndpoint": {"watchEndpointMusicSupportedConfigs": {"watchEndpointMusicConfig": {"musicVideoType": "MUSIC_VIDEO_TYPE_ATV"}}}},
    }}
    assert parse_radio(json.loads(json.dumps(item))) == [SongName("Song", "Joji", 185, "v", "Nectar", cover="https://yt3/x=w544-h544-l90-rj")]
