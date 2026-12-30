"""Songs such as 'FE!N': BitChord searches for 'fen', Telegram knows 'fe' and 'n', so a link has to help."""
from __future__ import annotations

import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from harvester import Harvester
from main import build_app
from parser import searched_differently
from test_reliability import ARCHIVE, Client, Rig, upload


@pytest.mark.parametrize("title, artists, odd", [
    ("FE!N (feat. Playboi Carti)", "Travis Scott", True), ("Biri-Biri", "YOASOBI", True), ("10:35", "Tiësto", True),
    ("ヘイ・ヤ！", "OutKast", True), ("What About Us", "P!nk", True), ("Praise The Lord", "A$AP Rocky, Skepta", True),
    ("Don't Go!", "X", False), ("God’s Country", "X", False), ("M.A.A.D City", "X", False), ("Synth - Jersey", "X", False),
    ("Prada", "24kGoldn, A$AP Rocky", False), ("Love feat. T-Pain", "X", False), ("Song (T-Pain Mix)", "X", False),
    ("तुम ही हो", "अरिजीत", False), ("", "", False),
])
def test_which_names_bitchord_searches_for_in_its_own_way(title, artists, odd):
    assert searched_differently(title, artists) == odd


async def links(rig):
    return {m["media_id"]: m for m in await rig.db.list_media_mappings()}


@pytest.mark.asyncio
async def test_a_new_song_is_linked_and_announced_at_once(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        heard = rig.h.events.subscribe()
        await rig.client.emit(upload(1, "FE!N (feat. Playboi Carti)", "Travis Scott", 191))
        await rig.client.emit(upload(2, "Plain", "Travis Scott"))
        await rig.settle()
        found = await links(rig)
        track = await rig.db.find_archived("FE!N", "Travis Scott", 191)
        assert list(found) == [f"title:{track['id']}"]
        link = found[f"title:{track['id']}"]
        assert (link["msg_id"], link["chat_id"], link["duration"]) == (track["archive_msg_id"], ARCHIVE, 191)
        events = {e["title"]: e["media_id"] for e in [heard.get_nowait() for _ in range(heard.qsize())]}
        assert events == {"FE!N (feat. Playboi Carti)": f"title:{track['id']}", "Plain": ""}


@pytest.mark.asyncio
async def test_older_songs_are_linked_once_and_the_list_is_checked_every_day(tmp_path: Path, monkeypatch):
    async with Rig(tmp_path, Client()) as rig:
        for i, (title, artist) in enumerate([("Uh-Oh", "A"), ("Plain", "Jay-Z"), ("Plain", "B"), ("T-Shirt", "C")], 1):
            await rig.client.emit(upload(i, title, artist))
        await rig.settle()
        await rig.db.conn.execute("DELETE FROM media_mappings")
        monkeypatch.setattr(Harvester, "LINKS_AT_ONCE", 2)
        await rig.h.link_unsearchable()
        found = await links(rig)
        assert sorted((m["title"], m["artists"]) for m in found.values()) == [("Plain", "Jay-Z"), ("T-Shirt", "C"), ("Uh-Oh", "A")]
        assert len({m["updated_at"] for m in found.values()}) == 2  # BitChord can read them in parts
        await rig.db.conn.execute("DELETE FROM media_mappings")
        rig.h._next_links = 0.0
        await rig.h.link_unsearchable()
        assert await links(rig) == {}  # not yet
        await rig.db.set_meta("names_linked_at", str(int(time.time()) - 3 * 86400))
        rig.h._next_links = 0.0
        monkeypatch.setattr(Harvester, "MAX_NAME_LINKS", 2)
        await rig.h.link_unsearchable()
        assert sorted(m["title"] for m in (await links(rig)).values()) == ["T-Shirt", "Uh-Oh"]  # titles before artists


@pytest.mark.asyncio
async def test_a_link_follows_a_better_copy_and_goes_with_its_song(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await rig.client.emit(upload(1, "Uh-Oh", text="Quality: 16bit-44.1kHz FLAC"))
        await rig.settle()
        await rig.client.emit(upload(2, "Uh-Oh", text="Quality: 24bit-96kHz FLAC"))
        await rig.settle()
        track = await rig.db.find_archived("Uh-Oh", "Artist")
        (link,) = (await links(rig)).values()
        assert track["bit_depth"] == 24 and link["msg_id"] == track["archive_msg_id"]
        await rig.db.forget_tracks([track["archive_msg_id"]])
        assert await links(rig) == {}


@pytest.mark.asyncio
async def test_each_phone_gets_all_links_once_a_day(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        assert await rig.h.name_links_for("Edge") == []
        await rig.client.emit(upload(1, "Uh-Oh"))
        await rig.settle()
        assert await rig.h.name_links_for("Edge") == []  # the older songs aren't linked yet
        await rig.h.link_unsearchable()
        assert [m["title"] for m in await rig.h.name_links_for("Edge")] == ["Uh-Oh"]
        assert await rig.h.name_links_for("Edge") == []
        assert len(await rig.h.name_links_for("Other phone")) == 1
        rig.h.SEND_LINKS_AGAIN_SECONDS = -1
        assert len(await rig.h.name_links_for("Edge")) == 1


def test_the_links_come_with_whatever_is_newer(tmp_path: Path):
    with TestClient(build_app(data_dir=tmp_path, start_telegram=False)) as client:
        runtime = client.app.state.runtime
        runtime.config_mgr.update(archive_channel_id=ARCHIVE)

        async def fill():
            await runtime.db.link_songs(ARCHIVE, [(7, 70, "FE!N", "Travis Scott", 191)])
            await runtime.db.set_meta("names_linked_at", "1")

        client.portal.call(fill)
        token = {"Authorization": f"Bearer {runtime.config_mgr.config.webhook_token}"}
        for expected in (1, 0):
            answer = client.get("/mappings?since=2099-01-01T00:00:00%2B00:00", headers=token).json()
            assert [m["title"] for m in answer["mappings"]] == ["FE!N"] * expected
        (link,) = client.get("/mappings", headers={**token, "User-Agent": "New phone"}).json()["mappings"]
        assert (link["media_id"], link["msg_id"], link["tdlib_msg_id"]) == ("title:7", 70, 70 << 20)
