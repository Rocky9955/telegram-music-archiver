"""Songs nobody asked for are shared out evenly between the three bots."""
from __future__ import annotations

import asyncio
import time
from collections import Counter
from pathlib import Path

import pytest

import discovery
from bot_worker import BotWorker
from song_names import SongName
from test_discovery import Taste, india, listen, start
from test_backup_bot import ALAC, GROUP, LOSSLESS, Bots
from test_reliability import Rig, track, upload

pytestmark = pytest.mark.asyncio


class Everywhere(Taste):
    """Every store has every song."""

    def __init__(self, radios):
        super().__init__(radios)
        self.hits["apple"] = {t: track(t, n=i, platform="apple") for i, t in enumerate(self.names)}


class ThreeBots(Bots):
    """@my_apple_bot works too, unless ``alac_down``."""

    alac_down = False

    async def answer(self, client, chat, cmd, text):
        if chat == ALAC and not self.alac_down:
            title = self.names[int(text.split("/")[-1].split()[0])]
            return await client.emit(
                upload(cmd + 1, title, chat=ALAC, reply=cmd, name=f"{title}.m4a", text="Quality: 24bit-48kHz ALAC")
            )
        await super().answer(client, chat, cmd, text)


async def three(rig, monkeypatch, listens, per_hour=360):
    d = await start(rig, monkeypatch, listens, per_hour)
    del rig.w.pick_bots
    d._now = lambda: india(1, 5)  # when all three get songs
    return d


async def stores(rig):
    return Counter(j["store"] for j in await rig.db.list_queue(limit=500))


async def test_each_bot_gets_two_songs_a_minute(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": [f"S{i}" for i in range(400)]})
    async with Rig(tmp_path, ThreeBots(taste.names).client, taste) as rig:
        d = await three(rig, monkeypatch, [listen("A")])
        d.MAX_ACTIVE = d.MAX_ASKED = 10_000
        clock = [time.monotonic()]
        monkeypatch.setattr(discovery.time, "monotonic", lambda: clock[0])
        seen = []
        for _ in range(12 * 10 + 1):  # ten minutes in steps of 5 seconds
            await d.step()
            seen.append(await stores(rig))
            clock[0] += 5.0
        assert all(19 <= seen[-1][bot] <= 21 for bot in ("lossless", "alac", "backup")), seen[-1]
        for i in range(12, len(seen)):  # and never more than that in any one minute
            assert all(n - seen[i - 12][bot] <= 2 for bot, n in seen[i].items())


async def test_the_songs_really_go_through_all_three(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": [f"S{i}" for i in range(8)]})
    bots = ThreeBots(taste.names)
    async with Rig(tmp_path, bots.client, taste) as rig:
        d = await three(rig, monkeypatch, [listen("A")])
        d.STEP_SECONDS = 0.05
        rig.w.start()
        d.start()
        for _ in range(100):
            d._next_song.clear()
            await asyncio.sleep(0.05)
            await rig.settle()
            if len(await rig.titles()) == 9:
                break
        await d.stop()
        assert await rig.titles() == sorted(taste.names)
        used = Counter(j["bot_used"] for j in await rig.db.list_queue())
        assert all(used[b] >= 2 for b in ("@my_lossless_bot", "@my_apple_bot", "@my_backup_bot")), used
        assert all("music.apple.com" in c for c in bots.commands("/song")) and bots.refused == 0


async def test_an_apple_link_backup_refuses_goes_to_the_next_bot(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": []})
    bots = ThreeBots(taste.names)
    bots.crash = True
    async with Rig(tmp_path, bots.client, taste) as rig:
        await rig.db.enqueue_job("song", "A Artist", "A", "Artist", dedupe_key="k", source="discovery", store="backup")
        done = await rig.run_next("backup")
        assert (done["status"], done["bot_used"]) == ("done", "@my_apple_bot")
        assert [c.split()[0] for c in bots.client.sent] == ["/song", "/amdl"]
    bots = ThreeBots(taste.names)
    bots.crash = bots.alac_down = True
    async with Rig(tmp_path / "2", bots.client, taste) as rig:
        await rig.db.enqueue_job("song", "A Artist", "A", "Artist", dedupe_key="k", source="discovery", store="backup")
        done = await rig.run_next("backup")
        assert (done["status"], done["bot_used"]) == ("done", "@my_lossless_bot")


async def test_a_bot_with_trouble_misses_its_turn_and_the_others_get_no_more(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": [f"S{i}" for i in range(400)]})
    async with Rig(tmp_path, ThreeBots(taste.names).client, taste) as rig:
        d = await three(rig, monkeypatch, [listen("A")])
        d.MAX_ACTIVE = d.MAX_ASKED = 10_000
        clock = [time.monotonic()]
        monkeypatch.setattr(discovery.time, "monotonic", lambda: clock[0])
        rig.w._resting_until["alac"] = clock[0] + 304
        for _ in range(61):  # five minutes
            await d.step()
            clock[0] += 5.0
        got = await stores(rig)
        assert got["alac"] == 0 and 9 <= got["lossless"] <= 11 and 9 <= got["backup"] <= 11
        for _ in range(60):  # it is back, and doesn't make up for what it missed
            rig.w._resting_until.clear()
            await d.step()
            clock[0] += 5.0
        assert 9 <= (await stores(rig))["alac"] <= 11


@pytest.mark.parametrize("trouble", ["switched off", "down"])
async def test_nobody_takes_the_backup_bots_turns(tmp_path: Path, monkeypatch, trouble):
    taste = Everywhere({"A": [f"S{i}" for i in range(400)]})
    async with Rig(tmp_path, ThreeBots(taste.names).client, taste) as rig:
        d = await three(rig, monkeypatch, [listen("A")])
        d.MAX_ACTIVE = d.MAX_ASKED = 10_000
        clock = [time.monotonic()]
        monkeypatch.setattr(discovery.time, "monotonic", lambda: clock[0])

        async def five_minutes(hour):
            before = await stores(rig)
            d._now = lambda: india(1, hour)
            for _ in range(61):
                await d.step()
                clock[0] += 5.0
            return {b: (await stores(rig))[b] - before[b] for b in ("backup", "lossless", "alac")}

        got = await five_minutes(2)
        assert 9 <= got["backup"] <= 11 and got["lossless"] == got["alac"] == 0
        if trouble == "down":
            rig.w._resting_until["backup"] = clock[0] + 1e6
        else:
            rig.w.use_backup(False)
        assert max((await five_minutes(2)).values()) == 0  # 12 to 4 am: no links for anybody
        got = await five_minutes(5)  # 4 to 8 am: two a minute each, and no more than that
        assert got["backup"] == 0 and 9 <= got["lossless"] <= 11 and 9 <= got["alac"] <= 11
        assert max((await five_minutes(9)).values()) <= 0  # what no bot had begun goes back on the list


async def test_no_more_than_two_songs_wait_at_one_bot(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": [f"S{i}" for i in range(50)]})
    async with Rig(tmp_path, ThreeBots(taste.names).client, taste) as rig:
        d = await three(rig, monkeypatch, [listen("A")])
        for _ in range(10):
            d._next_song.clear()
            await d.step()
        assert await stores(rig) == {"lossless": 2, "alac": 2, "backup": 2}


async def test_a_song_someone_plays_leaves_its_bot(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": []})
    async with Rig(tmp_path, ThreeBots(taste.names).client, taste) as rig:
        await rig.db.enqueue_job("song", "A Artist", "A", "Artist", dedupe_key="k", source="discovery", store="backup")
        job = await rig.db.claim_next_job()
        assert rig.w._lane_for_pick(job) == "backup"
        assert rig.w._lane_for_pick({**job, "priority": 0}) is None
        rig.w._trip_cooldown("backup", 60)
        assert rig.w._lane_for_pick(job) is None


async def test_titles_in_other_scripts_go_to_the_bot_that_needs_no_apple_link(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": ["夜に駆ける", "Plain", "Simple", "怪物"]})
    async with Rig(tmp_path, ThreeBots(taste.names).client, taste) as rig:
        d = await three(rig, monkeypatch, [listen("A")])
        await d._read_history(); await d._read_radio()
        for _ in range(2):
            d._next_song.clear()
            await d.step()
        jobs = {j["title"]: j["store"] for j in await rig.db.list_queue()}
        assert {jobs[t] for t in ("Plain", "Simple") if t in jobs} <= {"alac", "backup", "lossless"}
        assert jobs["夜に駆ける"] == "lossless"


async def test_one_bot_alone_keeps_its_own_pace(tmp_path: Path, monkeypatch):
    taste = Everywhere({"A": [f"S{i}" for i in range(400)]})
    async with Rig(tmp_path, ThreeBots(taste.names).client, taste) as rig:
        d = await start(rig, monkeypatch, [listen("A")], per_hour=360)
        d.MAX_ACTIVE = d.MAX_ASKED = 10_000
        clock = [time.monotonic()]
        monkeypatch.setattr(discovery.time, "monotonic", lambda: clock[0])
        for _ in range(121):
            await d.step()
            clock[0] += 5.0
        assert 19 <= sum((await stores(rig)).values()) <= 21
