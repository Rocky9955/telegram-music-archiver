"""Apple links that @my_apple_bot can't deliver go to @my_backup_bot."""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from main import build_app
from parser import is_bot_error_text
from url_resolver import AlbumTrack
from test_reliability import ALAC, LOSSLESS, Catalog, Client, Rig, say, track, upload

pytestmark = pytest.mark.asyncio

BACKUP, GROUP = 111, -1002
CAPTION = "𝘽𝙄𝙏𝙍𝘼𝙏𝙀 ➺ ALAC 24bit/44.1kHz\n𝙋𝙇𝘼𝙏𝙁𝙊𝙍𝙈 ➺ #Apple"
CRASH = "Apple Music: Decrypting... 100% [0s] Decrypted\nDownloading...\n[✖ ] Errors: 2\nError detected, exiting..."


class Bots:
    """@my_backup_bot runs one download at a time. A press it refuses also uses up that menu."""

    def __init__(self, names, *, seconds=0.05, menu=("💎 ALAC Lossless", "🔊 Dolby Atmos", "🎧 AAC 256 kbps", "✖ Cancel")):
        self.names, self.seconds, self.menu = names, seconds, menu
        self.running = False
        self.pressed, self.refused = [], 0
        self.crash = False
        self.alac_hangs = False
        self.busy_for = 1  # refusals until the other download ends
        self.client = Client(self.answer)

    def commands(self, start):
        return [t for t in self.client.sent if t.startswith(start)]

    async def answer(self, client, chat, cmd, text):
        n = text.split("/")[-1].split()[0]
        if chat == ALAC and self.alac_hangs:
            return await say(client, chat, cmd + 1, "✅ Added to queue (1 link · Telegram unZip · ALAC).", cmd)
        if chat == ALAC:
            return await say(client, chat, cmd + 1, "❌ Downloader Error: Error detected, exiting...", cmd)
        if chat == LOSSLESS:
            return await client.emit(upload(cmd + 1, self.names[int(n)], reply=cmd))
        if "music.apple.com" not in text:
            return await self.bot_says(cmd, "No audio results found.")
        await self.bot_says(cmd, "Apple Music — choose quality:", menu=self.names[int(n)])

    async def bot_says(self, cmd, text, menu=None):
        used = []

        async def click(row, col=0, **_):
            label = self.menu[row]
            self.pressed.append(label)
            if "Cancel" in label:
                return None
            if used:
                return SimpleNamespace(message="This selection expired", alert=True)
            used.append(1)
            if self.running:
                self.refused += 1
                self.running = self.refused < self.busy_for
                return SimpleNamespace(message="You already have a download running", alert=True)
            self.running = True
            asyncio.get_running_loop().create_task(self.download(cmd, menu))
            return SimpleNamespace(message="Starting...", alert=False)

        buttons = [[SimpleNamespace(text=label)] for label in self.menu] if menu else None
        await self.client.emit(SimpleNamespace(
            id=cmd + 1, chat_id=GROUP, sender_id=BACKUP, reply_to_msg_id=cmd, raw_text=text, message=text,
            document=None, media=None, buttons=buttons, entities=None, click=click,
        ))

    async def download(self, cmd, title):
        await asyncio.sleep(self.seconds)
        self.running = False
        if self.crash:
            return await self.bot_says(cmd, CRASH)
        await self.client.emit(
            upload(cmd + 2, title, chat=GROUP, sender=BACKUP, reply=cmd, text=CAPTION, name=f"{title}.m4a")
        )


def catalog(names, *stores):
    return Catalog(**{store: {s: track(s, n=i, platform=store) for i, s in enumerate(names)} for store in stores})


async def test_failed_apple_link_goes_straight_to_backup(tmp_path: Path):
    bots = Bots(["Song"])
    async with Rig(tmp_path, bots.client, catalog(["Song"], "apple", "tidal")) as rig:
        await rig.ask("Song", source="webhook", media_id="vid00000001")
        done = await rig.run_next("apple_1")
        assert (done["status"], done["bot_used"]) == ("done", "@my_backup_bot")
        assert [t.split()[0] for t in bots.client.sent] == ["/amdl", "/song"]
        assert bots.pressed == ["💎 ALAC Lossless"]
        assert (await rig.db.get_media_mapping("vid00000001"))["msg_id"] == 9001


async def test_song_that_alac_forgot_is_handed_over(tmp_path: Path):
    bots = Bots(["Song"])
    bots.alac_hangs = True
    async with Rig(tmp_path, bots.client, catalog(["Song"], "apple")) as rig:
        rig.cfg.update(download_timeout=60)
        rig.w.ALAC_SONG_TIMEOUT = 1.0
        await rig.ask("Song")
        done = await asyncio.wait_for(rig.run_next("apple_1"), 5)
        assert (done["status"], done["bot_used"]) == ("done", "@my_backup_bot")


async def test_direct_apple_link_uses_backup_too(tmp_path: Path):
    bots = Bots(["Zero", "Song"])
    async with Rig(tmp_path, bots.client) as rig:
        await rig.db.enqueue_job("apple_url", "https://music.apple.com/us/song/x/1", source="web_ui")
        done = await rig.run_next("apple_1")
        assert (done["status"], done["bot_used"]) == ("done", "@my_backup_bot")


async def test_many_failed_links_do_not_stand_in_line(tmp_path: Path):
    names = [f"Song {i}" for i in range(4)]
    bots = Bots(names, seconds=0.4)
    stores = catalog(names[:3], "tidal")  # the last song is only on Apple Music
    async with Rig(tmp_path, bots.client, stores) as rig:
        async def details(platform, item_id):
            return AlbumTrack(names[int(item_id)], "Artist", 200)

        stores.track_details = details
        for i in range(4):
            await rig.db.enqueue_job("apple_url", f"https://music.apple.com/us/song/x/{i}", source="web_ui")
        jobs = [await rig.db.claim_next_job() for _ in names]
        await asyncio.gather(*(rig.w.process_job(j, primary_bot="apple_1") for j in jobs))
        await rig.settle()
        used = [(await rig.db.get_job(j["id"]))["bot_used"] for j in jobs]
        assert used == ["@my_backup_bot", "@my_lossless_bot", "@my_lossless_bot", "@my_backup_bot"]


async def test_songs_take_turns_and_nothing_is_refused(tmp_path: Path):
    names = [f"Song {i}" for i in range(5)]
    bots = Bots(names)
    async with Rig(tmp_path, bots.client, catalog(names, "apple")) as rig:
        for name in names:
            await rig.ask(name)
        jobs = [await rig.db.claim_next_job() for _ in names]
        await asyncio.gather(*(rig.w.process_job(j, primary_bot="apple_1") for j in jobs))
        await rig.settle()
        assert await rig.titles() == names
        assert bots.refused == 0 and len(bots.commands("/song")) == 5


async def test_busy_backup_is_not_waited_for_while_another_store_has_room(tmp_path: Path):
    bots = Bots(["A", "B"], seconds=0.4)
    async with Rig(tmp_path, bots.client, catalog(["A", "B"], "apple", "tidal")) as rig:
        await rig.ask("A")
        await rig.ask("B")
        jobs = [await rig.db.claim_next_job() for _ in range(2)]
        await asyncio.gather(*(rig.w.process_job(j, primary_bot="apple_1") for j in jobs))
        await rig.settle()
        used = sorted([(await rig.db.get_job(j["id"]))["bot_used"] for j in jobs])
        assert used == ["@my_backup_bot", "@my_lossless_bot"]


async def test_a_refused_press_is_repeated_with_a_new_menu(tmp_path: Path):
    bots = Bots(["Song"])
    async with Rig(tmp_path, bots.client, catalog(["Song"], "apple")) as rig:
        rig.w.BACKUP_REFUSED_SECONDS = 0.1
        bots.running = True  # the user is downloading something by hand
        await rig.ask("Song")
        assert (await rig.run_next("apple_1"))["status"] == "done"
        assert bots.refused == 1 and len(bots.commands("/song")) == 2


async def test_backup_failure_moves_on_quickly_and_is_not_repeated(tmp_path: Path):
    assert is_bot_error_text(CRASH)
    bots = Bots(["Song"])
    bots.crash = True
    async with Rig(tmp_path, bots.client, catalog(["Song"], "apple", "tidal")) as rig:
        await rig.ask("Song")
        done = await asyncio.wait_for(rig.run_next("apple_1"), 1.5)
        assert (done["status"], done["bot_used"]) == ("done", "@my_lossless_bot")
    bots = Bots(["Song"])
    bots.crash = True
    async with Rig(tmp_path / "b", bots.client, catalog(["Song"], "apple")) as rig:
        await rig.ask("Song")
        await rig.run_next("apple_1")
        assert len(bots.commands("/song")) == 1


async def test_menu_without_lossless_is_cancelled(tmp_path: Path):
    bots = Bots(["Song"], menu=("🎧 AAC 256 kbps", "✖ Cancel"))
    async with Rig(tmp_path, bots.client, catalog(["Song"], "apple", "tidal")) as rig:
        await rig.ask("Song")
        done = await asyncio.wait_for(rig.run_next("apple_1"), 1.5)
        assert (done["status"], done["bot_used"]) == ("done", "@my_lossless_bot")
        assert bots.pressed == ["✖ Cancel"]


async def test_switched_off_nothing_goes_there(tmp_path: Path):
    bots = Bots(["Song", "Live"])
    apple = {t: track(t, n=i, platform="apple") for i, t in enumerate(["Song", "Live"])}
    async with Rig(tmp_path, bots.client, Catalog(apple=apple)) as rig:
        rig.w.running = True
        assert "backup" in rig.w.pick_bots()
        rig.w.use_backup(False)
        assert rig.w.pick_bots() == ["lossless", "alac"] and rig.w.backup_status()["on"] is False
        await rig.ask("Live", source="webhook")  # played now
        assert (await rig.run_next("apple_1"))["status"] in ("failed", "pending")  # @my_apple_bot can't, and nobody else has it
        await rig.db.enqueue_job("song", "Song Artist", "Song", "Artist", dedupe_key="k", source="discovery", store="backup")
        await rig.run_next("backup")
        await rig.db.enqueue_job("apple_url", "https://music.apple.com/us/song/x/0", source="web_ui")
        await rig.run_next("apple_1")
        assert bots.commands("/song") == [] and bots.commands("/amdl")
        # Switched on again, it is asked at once, although it had been failing.
        rig.w._resting_until["backup"] = 1e12
        assert rig.w.backup_status()["resting"] > 0
        rig.w.use_backup(True)
        assert rig.w.backup_status()["resting"] == 0
        await rig.db.enqueue_job("apple_url", "https://music.apple.com/us/song/x/1", source="web_ui")
        assert (await rig.run_next("apple_1"))["bot_used"] == "@my_backup_bot"


def test_the_switch_on_the_dashboard(tmp_path: Path):
    with TestClient(build_app(data_dir=tmp_path, start_telegram=False)) as client:
        assert client.post("/api/bots/backup", json={"on": False}).status_code == 401
        client.post("/api/auth/setup-password", json={"password": "secret-password"})
        assert client.get("/api/status").json()["backup_bot"]["on"] is True
        assert client.post("/api/bots/backup", json={"on": False}).json()["on"] is False
        client.post("/api/setup/save", json={"discovery_per_hour": 50})  # other settings leave it alone
        assert client.get("/api/status").json()["backup_bot"]["on"] is False
    with TestClient(build_app(data_dir=tmp_path, start_telegram=False)) as client:  # and it survives a restart
        assert client.app.state.runtime.config_mgr.config.use_backup is False
