"""Songs picked from the listening history: well chosen, and never in anyone's way."""
from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import discovery
from bot_worker import BotWorker
from config import ConfigManager
from db import PRIORITY_DISCOVERY, PRIORITY_LIVE
from discovery import Discovery
from main import build_app
from song_names import SongName, parse_radio
from test_reliability import LOSSLESS, Catalog, Client, Rig, track, upload
from url_resolver import SearchUnavailable

pytestmark = pytest.mark.asyncio


def india(day, hour, minute=0):
    zone = timezone(timedelta(hours=5, minutes=30))
    return int(datetime(2027, 1, day, hour, minute, tzinfo=zone).timestamp())


def listen(title, artist="Artist", at=1000):
    return {"listened_at": at, "track_metadata": {"track_name": title, "artist_name": artist, "additional_info": {"duration_ms": 200000}}}


class Taste(Catalog):
    """A store that has every song in ``radios``, plus YouTube Music's similar songs."""

    def __init__(self, radios, missing=()):
        titles = [t for songs in radios.values() for t in songs] + list(radios)
        names = [t for t in dict.fromkeys(titles) if t not in missing]
        super().__init__(tidal={t: track(t, n=i) for i, t in enumerate(names)})
        self.names, self.radios, self.names_failed, self.down = names, radios, 0, False

    def names_paused(self):
        return False

    async def find_song_name(self, title, artists="", duration=0, video_id=""):
        self.asked.append(("names", title, artists))
        return SongName(title, artists, duration, f"vid-{title}")

    async def similar_songs(self, video_id):
        if self.down:
            raise SearchUnavailable("HTTP 429")
        return [SongName(t, "Artist", 200, f"vid-{t}") for t in self.radios.get(video_id[4:], ())]


async def start(rig, monkeypatch, listens, per_hour=3600):
    async def now(func, *args):
        return func(*args)

    monkeypatch.setattr(discovery.netutil, "run_blocking", now)
    rig.listens = listens
    monkeypatch.setattr(
        discovery.netutil, "fetch",
        lambda *a: (200, {}, json.dumps({"payload": {"listens": rig.listens}}).encode()) if rig.listens is not None else (404, {}, b""),
    )
    rig.cfg.update(discovery_enabled=True, discovery_user="someone", discovery_per_hour=per_hour, discovery_albums_per_day=0)
    rig.w.running = True
    rig.w.pick_bots = lambda: ["lossless"]  # test_three_bots.py has the others
    d = Discovery(rig.cfg, rig.db, rig.w, rig.catalog, rig.logs, rig.wake)
    d.RADIO_GAP = d.COUNT_SECONDS = 0.0
    d._now = lambda: india(1, 5)  # at night, when every bot gets songs
    return d


async def fetch_all(rig, d, rounds=12):
    order = []
    for _ in range(rounds):
        d._next_song.clear()
        await d.step()
        while (job := await rig.db.claim_next_job()) is not None:
            order.append(job["title"])
            await rig.w.process_job(job, primary_bot="lossless_1")
            await rig.settle()
    return order


def deliver(catalog):
    def answer(client, chat, cmd, text):
        n = int(text.split("/")[-1].split()[0])
        return client.emit(upload(cmd + 1, catalog.names[n], reply=cmd))
    return answer


async def test_runs_every_night_from_midnight_to_eight_in_india(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, Client(), Taste({})) as rig:
        d = await start(rig, monkeypatch, [])
        for when, on in {
            (1, 23, 59): False, (2, 0, 0): True, (2, 7, 59): True, (2, 8, 0): False, (2, 15, 0): False, (3, 0, 0): True,
        }.items():
            d._now = lambda: india(*when)
            assert d.is_on() == on, when


async def test_each_bot_has_its_hours_for_single_songs(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, Client(), Taste({})) as rig:
        d = await start(rig, monkeypatch, [])
        for hour, bots in {0: ["backup"], 3: ["backup"], 4: ["backup", "lossless", "alac"], 7: ["backup", "lossless", "alac"], 8: [], 20: []}.items():
            d._now = lambda: india(2, hour)
            assert d.turns() == bots, hour
        d.start_now()
        assert d.turns() == ["backup", "lossless", "alac"]  # the button gets songs from all of them
        d.stop_now()
        assert d.turns() == []


async def test_songs_left_over_at_eight_wait_for_the_next_night(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Pick"]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        rig.cfg.update(discovery_albums_per_day=1)
        d.albums.step = nothing
        await d.step()
        assert len(await rig.db.list_queue()) == 1
        d._now = lambda: india(1, 8)
        await d.step()
        assert await rig.db.list_queue() == [] and d.status()["state"] == "albums"


@pytest.mark.parametrize("nightly", [True, False])
async def test_the_buttons_work_day_and_night(tmp_path: Path, monkeypatch, nightly):
    async with Rig(tmp_path, Client(), Taste({})) as rig:
        d = await start(rig, monkeypatch, [])
        rig.cfg.update(discovery_enabled=nightly)

        def at(*when):
            d._now = lambda: india(*when)
            return d.is_on()

        # During the day: on, off and on again. The last start lasts until the morning.
        assert not at(1, 14); d.start_now()
        assert at(1, 14); d.stop_now()
        assert not at(1, 15); d.start_now()
        assert at(1, 23, 59) and at(2, 0, 1) and at(2, 7, 59) and not at(2, 8)
        # At night: a stop lasts for the rest of the night, and the next night is a normal one.
        at(3, 1); d.start_now()
        assert at(3, 2); d.stop_now()
        assert not at(3, 2) and not at(3, 7) and not at(3, 20)
        assert at(4, 0) == nightly
        # Stopped and started again in the same night.
        at(5, 1); d.stop_now()
        assert not at(5, 1); d.start_now()
        assert at(5, 7, 59) and not at(5, 8)


async def test_a_press_of_the_button_survives_a_restart(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, Client(), Taste({})) as rig:
        d = await start(rig, monkeypatch, [])
        d.stop_now()
    async with Rig(tmp_path, Client(), Taste({})) as rig:
        d = Discovery(rig.cfg, rig.db, rig.w, rig.catalog, rig.logs, rig.wake)
        d._now = lambda: india(1, 3)
        assert not d.is_on()


async def test_stopping_takes_waiting_songs_back_and_lets_running_ones_finish(tmp_path: Path, monkeypatch):
    taste = Taste({"A": [f"S{i}" for i in range(5)]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await d.step()
        running = await rig.db.claim_next_job()
        d._next_song.clear()
        await d.step()
        d.stop_now()
        await d.rest()
        assert [j["title"] for j in await rig.db.list_queue()] == [running["title"]]
        await rig.w.process_job(running, primary_bot="lossless_1")
        await rig.settle()
        await d.rest()
        assert d.status()["state"] == "off" and d.status()["saved"] == 1 and d.status()["new"] == 5
        d.start_now()
        assert len(await fetch_all(rig, d)) == 5  # nothing was lost


async def test_the_button_acts_at_once(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, Client(), Taste({})) as rig:
        d = await start(rig, monkeypatch, [])
        d._now = lambda: india(1, 14)
        rounds = []

        async def step():
            rounds.append(1)

        d.step, d.STEP_SECONDS = step, 0.01
        d.start()
        await asyncio.sleep(0.1)
        assert not rounds
        d.start_now()
        await asyncio.sleep(0.1)
        assert rounds
        d.stop_now()
        await asyncio.sleep(0.05)
        seen = len(rounds)
        await asyncio.sleep(0.1)
        assert len(rounds) == seen
        await d.stop()


def test_start_and_stop_from_the_dashboard(tmp_path: Path):
    with TestClient(build_app(data_dir=tmp_path, start_telegram=False)) as client:
        assert client.post("/api/discovery/start", json={}).status_code == 401
        client.post("/api/auth/setup-password", json={"password": "secret-password"})
        answer = client.post("/api/discovery/start", json={})
        assert answer.status_code == 400 and "user name" in answer.json()["detail"]
        client.app.state.runtime.discovery.rest = client.app.state.runtime.discovery.step = nothing
        client.post("/api/setup/save", json={"discovery_user": "someone"})
        assert client.post("/api/discovery/start", json={}).json()["state"] == "running"
        assert client.get("/api/status").json()["discovery"]["state"] == "running"
        assert client.post("/api/discovery/stop", json={}).json()["state"] == "off"
        for asked, kept in ((360, 360), (900, 360), (0, 1)):
            saved = client.post("/api/setup/save", json={"discovery_per_hour": asked}).json()
            assert saved["config"]["discovery_per_hour"] == kept


async def nothing():
    return None


async def test_songs_in_several_radios_come_first_and_nothing_is_fetched_twice(tmp_path: Path, monkeypatch):
    taste = Taste({"Old": ["Common", "Rare", "Owned"], "New": ["Common", "Fresh", "Owned"]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        for title in ("Old", "New", "Owned"):  # already in the Archive
            await rig.ask(title)
            await rig.run_next()
        d = await start(rig, monkeypatch, [listen("New", at=2000), listen("Old", at=1000)])
        await d.step(); await d.step()  # both radios are read before the order is judged
        order = await fetch_all(rig, d)
        assert sorted(order) == ["Common", "Fresh", "Rare"]
        assert (await rig.titles()) == sorted(taste.names)
        assert {k: v for k, v in d.status().items() if k not in ("ready", "nightly", "songs", "albums")} == {"state": "empty", "problem": "", "new": 0, "saved": 3, "have": 3, "missing": 0, "played": 0}
        # BitChord finds the song at once, because its YouTube ID is known.
        assert (await rig.db.get_media_mapping("vid-Common"))["msg_id"] > 0


async def test_votes_decide_the_order(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["One", "Both"], "B": ["Both", "Two"]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("B", at=2000), listen("A", at=1000)])
        await d._read_history(); await d._read_radio(); await d._read_radio()
        order = await fetch_all(rig, d)
        assert order == ["B", "A", "Both", "Two", "One"]  # own favourites, then votes, then the latest taste


async def test_a_song_that_was_played_later_counts_as_a_good_pick(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Pick"]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await fetch_all(rig, d)
        assert d.status()["played"] == 0
        rig.listens = [listen("Pick", at=int(time.time()) + 60)]
        d._next_history = 0.0
        await d.step()
        assert d.status()["played"] == 1


async def test_other_requests_go_first(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Pick"]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        await rig.ask("Wanted", source="playlist_webui")
        d = await start(rig, monkeypatch, [listen("A")])
        await d.step()
        assert d.status()["state"] == "yielding"
        assert [j["title"] for j in await rig.db.list_queue()] == ["Wanted"]
        await rig.db.cancel_all_pending()
        await d.step()
        assert d.status()["state"] == "running"
        # A request that arrives now overtakes the picked song.
        await rig.ask("Album song", source="playlist_webui")
        assert (await rig.db.claim_next_job())["title"] == "Album song"


@pytest.mark.parametrize("trouble", ["paused", "busy", "resting", "blocked", "lanes"])
async def test_waits_while_the_server_or_a_bot_has_trouble(tmp_path: Path, monkeypatch, trouble):
    taste = Taste({"A": ["Pick"]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await d._read_history(); await d._read_radio()
        soon = time.monotonic() + 60
        if trouble == "paused":
            rig.w.paused = True
        if trouble == "busy":
            rig.w.is_busy = lambda: True
        if trouble == "resting":
            rig.w._resting_until["lossless"] = soon
        if trouble == "blocked":
            rig.w._send_blocked_until = soon
        if trouble == "lanes":
            monkeypatch.setattr(BotWorker, "_lane_free", lambda self, lane: lane == "lossless_1")
        await d.step()
        assert await rig.db.list_queue() == []


async def test_keeps_to_the_hourly_limit(tmp_path: Path, monkeypatch):
    taste = Taste({"A": [f"S{i}" for i in range(300)]})
    async with Rig(tmp_path, Client(), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")], per_hour=100)
        d.MAX_ACTIVE = d.MAX_ASKED = 10_000
        clock = [time.monotonic()]
        monkeypatch.setattr(discovery.time, "monotonic", lambda: clock[0])
        for _ in range(720):  # one hour in steps of 5 seconds
            await d.step()
            clock[0] += 5.0
        assert 99 <= len(await rig.db.list_queue(limit=500)) <= 101


async def test_never_more_than_two_at_once(tmp_path: Path, monkeypatch):
    taste = Taste({"A": [f"S{i}" for i in range(20)]})
    async with Rig(tmp_path, Client(), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        for _ in range(10):
            d._next_song.clear()
            await d.step()
        assert len(await rig.db.list_queue()) == 2
        # Songs that wait for a bot to recover don't hold up the rest.
        await rig.db.postpone_job(1, 300, "timeout")
        d._next_song.clear()
        await d.step()
        assert len(await rig.db.list_queue()) == 3


async def test_an_unavailable_song_leaves_no_trace_and_costs_no_long_search(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Gone"]}, missing=("Gone",))
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await fetch_all(rig, d)
        assert d.status()["missing"] == 1
        assert all(j["title"] != "Gone" for j in await rig.db.list_queue())
        assert [t for t in rig.client.sent if not t.startswith("/rip")] == []
        assert ("names", "Gone", "Artist") not in taste.asked


async def test_a_picked_song_that_someone_plays_gets_every_source(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Gone"]}, missing=("Gone",))
    async with Rig(tmp_path, Client(), taste) as rig:
        await rig.ask("Gone", source="discovery")
        job = await rig.db.claim_next_job()
        assert job["priority"] == PRIORITY_DISCOVERY
        await rig.ask("Gone", source="webhook")  # played while it is being looked for
        await rig.w.process_job(job, primary_bot="lossless_1")
        again = await rig.db.claim_next_job()
        assert again["id"] == job["id"] and again["priority"] == PRIORITY_LIVE
        await rig.w.process_job(again, primary_bot="lossless_1")
        assert ("names", "Gone", "Artist") in taste.asked
        assert (await rig.db.get_job(job["id"]))["status"] == "failed"  # now it does need attention


async def test_youtube_refusing_loses_no_song_of_the_history(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Pick"]})
    taste.down = True
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await d.step()
        assert await d._next_seed() is not None
        taste.down, d._next_radio = False, 0.0
        assert "Pick" in await fetch_all(rig, d)


async def test_a_song_that_never_works_does_not_hold_up_the_others(tmp_path: Path, monkeypatch):
    taste = Taste({"Bad": [], "Good": ["Pick"]})
    similar = taste.similar_songs

    async def sometimes(video_id):
        if video_id == "vid-Bad":
            raise SearchUnavailable("timed out")
        return await similar(video_id)

    taste.similar_songs = sometimes
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("Bad", at=2000), listen("Good", at=1000)])
        d.RADIO_RETRY = 0.0
        assert "Pick" in await fetch_all(rig, d)


async def test_the_list_never_ends_and_stays_close_to_the_history(tmp_path: Path, monkeypatch):
    # Every song leads to two others that nobody has heard of before.
    radios = {"A": ["A1", "A2"], **{f"A{p}": [f"A{p}1", f"A{p}2"] for p in ("1", "2", "11", "12", "21", "22")}}
    taste = Taste(radios)
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        order = await fetch_all(rig, d, rounds=25)
        assert len(order) == len(set(order)) == 15  # everything these radios lead to
        assert [len(t) for t in order] == sorted(len(t) for t in order)  # the nearest first
        # A new play goes before all that.
        taste.radios["New"] = ["Fresh"]
        for title in ("New", "Fresh"):
            taste.hits["tidal"][title] = track(title, n=len(taste.names))
            taste.names.append(title)
        rig.listens = [listen("New", at=5000)]
        d._next_history = 0.0
        assert await fetch_all(rig, d, rounds=3) == ["New", "Fresh"]


async def test_the_history_is_used_up_before_looking_further(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Pick"], "B": [], "Pick": ["Far"]})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A", at=2), listen("B", at=1)])
        await fetch_all(rig, d, rounds=1)
        assert (await d._next_seed())["title"] == "B"
        d.LIST_LOW = 0  # plenty of songs left on the list
        await d._read_radio()
        assert await d._next_seed() is None


async def test_backs_off_when_youtube_keeps_refusing(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Pick"]})
    taste.down = True
    async with Rig(tmp_path, Client(), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await d._read_history()
        waits = []
        for _ in range(9):
            await d._read_radio()
            waits.append(round(d._next_radio - time.monotonic(), -1))
        assert waits == [60, 120, 240, 480, 960, 1920, 3600, 3600, 3600]


async def test_keeps_running_after_an_unexpected_error(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, Client(), Taste({})) as rig:
        d = await start(rig, monkeypatch, [])
        d.RETRY_SECONDS = d.STEP_SECONDS = 0.01
        rounds = []

        async def step():
            rounds.append(1)
            if len(rounds) < 3:
                raise RuntimeError("surprise")

        d.step = step
        d.start()
        await asyncio.sleep(0.3)
        await d.stop()
        assert len(rounds) > 5


async def test_a_wrong_user_name_is_reported_and_a_new_one_starts_over(tmp_path: Path, monkeypatch):
    taste = Taste({"A": ["Pick"], "B": ["Other"]})
    async with Rig(tmp_path, Client(), taste) as rig:
        d = await start(rig, monkeypatch, None)
        await d.step()
        assert "doesn't know this user" in d.status()["problem"]
        rig.listens = [listen("A")]
        d.settings_changed()
        await d._read_history(); await d._read_radio()
        rig.cfg.update(discovery_user="https://listenbrainz.org/user/some%20one/?range=week")
        assert rig.cfg.config.discovery_user == "some one"
        rig.listens = [listen("B")]
        await d._read_history(); await d._read_radio()
        cur = await rig.db.conn.execute("SELECT title FROM discovery_songs ORDER BY title")
        assert [r["title"] for r in await cur.fetchall()] == ["B", "Other"]


async def test_restart_and_a_cleared_list_keep_the_count_right(tmp_path: Path, monkeypatch):
    taste = Taste({"A": []})
    async with Rig(tmp_path, Client(deliver(taste)), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await d.step()
        await rig.run_next()
        await rig.db.clear_finished_jobs()
    async with Rig(tmp_path, Client(), taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")])
        await d.step()
        assert d.status()["saved"] == 1


async def test_only_official_songs_are_read_from_a_radio():
    def item(title, kind, length="3:05"):
        return {"playlistPanelVideoRenderer": {
            "videoId": "v" + title, "title": {"runs": [{"text": title}]},
            "longBylineText": {"runs": [{"text": "Joji"}, {"text": " & "}, {"text": "BENEE"}, {"text": " • "}, {"text": "Nectar"}, {"text": " • "}, {"text": "2020"}]},
            "lengthText": {"runs": [{"text": length}]},
            "navigationEndpoint": {"watchEndpoint": {"watchEndpointMusicSupportedConfigs": {"watchEndpointMusicConfig": {"musicVideoType": kind}}}},
        }}
    data = {"contents": [item("Afterthought", "MUSIC_VIDEO_TYPE_ATV"), item("Fan upload", "MUSIC_VIDEO_TYPE_UGC"), item("Podcast", "MUSIC_VIDEO_TYPE_PODCAST_EPISODE")]}
    assert parse_radio(data) == [SongName("Afterthought", "Joji & BENEE", 185, "vAfterthought", "Nectar")]


async def test_settings_survive_a_restart(tmp_path: Path):
    ConfigManager(tmp_path).update(discovery_enabled=True, discovery_user=" someone ", discovery_per_hour="100")
    cfg = ConfigManager(tmp_path).config
    assert (cfg.discovery_enabled, cfg.discovery_user, cfg.discovery_per_hour) == (True, "someone", 100)
