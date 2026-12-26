"""Files that name a store in place of the artist get the real name back, and keep it."""
from __future__ import annotations

import asyncio
import struct
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from artist_repair import ArtistRepair, read_flac_seconds, read_m4a_names, same_title
from main import build_app
from parser import names_a_store
from test_reliability import ALAC, ARCHIVE, Client, Rig, upload

pytestmark = pytest.mark.asyncio

CAPTION = "𝙎𝙊𝙉𝙂 ➺ {0}\n𝘼𝙧𝙩𝙞𝙨𝙩 ➺ {1}\n\n𝘿𝙪𝙧𝙖𝙩𝙞𝙤𝙣 ➺ 3:20\n𝘽𝙞𝙩𝙧𝙖𝙩𝙚 ➺ FLAC\n𝙋𝙡𝙖𝙩𝙛𝙤𝙧𝙢 ➺ #{1}\n\n𝘿𝙤𝙬𝙣𝙡𝙤𝙖𝙙𝙚𝙙 𝙗𝙮 ➺ someone"


def atom(kind, body):
    return struct.pack(">I4s", len(body) + 8, kind) + body


def m4a(**names):
    keys = {"title": b"\xa9nam", "artist": b"\xa9ART", "album": b"\xa9alb", "album_artist": b"aART"}
    items = b"".join(atom(keys[k], atom(b"data", struct.pack(">II", 1, 0) + v.encode())) for k, v in names.items())
    return atom(b"ftyp", b"M4A \0\0\0\0") + atom(b"moov", atom(b"mvhd", bytes(100)) + atom(b"ilst", items + atom(b"covr", bytes(300)))) + b"music"


# The start of a real file: 44.1 kHz, 16 bit, stereo, 10111821 samples.
FLAC = b"fLaC\0\0\0\x22\x10\0\x10\0" + bytes(6) + (44100 << 44 | 1 << 41 | 15 << 36 | 10111821).to_bytes(8, "big") + bytes(16)


class Files(Client):
    def __init__(self, files):
        super().__init__()
        self.files, self.asked = files, []
        for i, (title, store, name, _) in files.items():
            self.history[(ARCHIVE, i)] = upload(i, title, store, chat=ARCHIVE, sender=ALAC, text=CAPTION.format(title, store), name=name)
            self.history[(ARCHIVE, i)].document.id = i

    async def iter_download(self, document, request_size, limit):
        self.asked.append(document.id)
        yield memoryview(self.files[document.id][3][:request_size])


async def repair(rig):
    r = ArtistRepair(rig.db, rig.h, rig.logs)
    r.GAP_SECONDS = 0.0
    return await r.read_files()


async def names(db):
    return {t["title"]: (t["artist"], t["album"]) for t in (await db.list_tracks(limit=100))[0]}


async def test_names_are_read_from_the_file_and_survive_a_scan(tmp_path: Path):
    files = Files({
        1: ("Ehsaas", "Qobuz", "Ehsaas.m4a", m4a(title="Ehsaas", album="Coke Studio", album_artist="Various Artists", artist="Faheem Abdullah")),
        2: ("White Doves", "Qobuz", "White Doves.m4a", m4a(title="White Doves", album_artist="Young the Giant")),
        3: ("Other song", "Qobuz", "Other song.m4a", m4a(title="Not this one", artist="Nobody")),
        4: ("No names", "Qobuz", "No names.m4a", b"\0" * 5000),
        5: ("Bound 2", "Tidal", "Bound 2.flac", FLAC),
        6: ("Real", "Joji", "Real.m4a", m4a(title="Real", artist="Someone else")),
    })
    async with Rig(tmp_path, files) as rig:
        await rig.h.scan_archive(force=True)
        assert (await names(rig.db))["Ehsaas"] == ("Qobuz", "")
        assert await repair(rig) == 2
        expected = {
            "Ehsaas": ("Faheem Abdullah", "Coke Studio"), "White Doves": ("Young the Giant", ""), "Other song": ("Qobuz", ""),
            "No names": ("Qobuz", ""), "Bound 2": ("Tidal", ""), "Real": ("Joji", ""),
        }
        assert await names(rig.db) == expected and files.asked == [1, 2, 3, 4, 5]
        left = {t["title"]: t["seconds"] for t in await ArtistRepair(rig.db, rig.h, rig.logs).unnamed()}
        assert left == {"Other song": 0, "No names": 0, "Bound 2": 229.293}
        bound = next(t for t in (await rig.db.list_tracks())[0] if t["title"] == "Bound 2")
        assert await rig.db.correct_artists([{"id": bound["id"], "artist": "Kanye West", "album": "Yeezus"}]) == 1
        await rig.h.scan_archive(force=True)  # Telegram still has the old names
        assert await names(rig.db) == {**expected, "Bound 2": ("Kanye West", "Yeezus")}
        # And now BitChord's request finds the song instead of downloading it again.
        assert (await rig.ask("Bound 2", "Kanye West", duration=200))[0] == "already_archived"
        assert (await rig.ask("Bound 2", "Someone Else", duration=200))[0] == "queued"


async def test_runs_once_and_goes_on_after_a_break(tmp_path: Path):
    files = Files({i: (f"S{i}", "Qobuz", f"S{i}.m4a", m4a(title=f"S{i}", artist="Real")) for i in range(1, 6)})
    async with Rig(tmp_path, files) as rig:
        await rig.h.scan_archive(force=True)
        real, broken = files.iter_download, [3]

        def sometimes(document, **kw):
            if document.id in broken:
                broken.clear()
                raise ConnectionError("gone")
            return real(document, **kw)

        files.iter_download = sometimes
        r = ArtistRepair(rig.db, rig.h, rig.logs)
        r.GAP_SECONDS, r.START_SECONDS, r.RETRY_SECONDS = 0.0, 0.01, 0.01
        r.start()
        await asyncio.wait_for(r._task, 5)
        assert {a for a, _ in (await names(rig.db)).values()} == {"Real"}
        assert files.asked == [1, 2, 3, 4, 5]  # the first two weren't read again
        r.start()
        await asyncio.wait_for(r._task, 5)
        assert len(files.asked) == 5


@pytest.mark.parametrize("cut", range(0, 700, 7))
async def test_a_file_cut_off_anywhere_is_no_problem(cut):
    data = m4a(title="Title", artist="Artist", album="Album")
    got = read_m4a_names(data[:cut])
    assert all(got.get(k, v) == v for k, v in {"title": "Title", "artist": "Artist", "album": "Album"}.items())
    read_m4a_names(data[:150] + b"\xff" * 50 + data[200:])


async def test_titles_the_bot_cut_off():
    whole = "One Too Many Mornings (Live at Hughes Stadium, Colorado State University, Fort Collins, CO - May 1976)"
    assert same_title(whole, whole[:64]) and same_title(whole, whole) and same_title('What? "Yes"', "What_ _Yes_")
    assert not same_title(whole, "Another song (Live at Hughes Stadium, Colorado State University, F")
    assert not same_title(whole, "One Too Many Mornings") and not same_title("", "") and not same_title("A", "")


async def test_exact_lengths():
    assert read_flac_seconds(FLAC) == 229.293
    for cut in range(26):
        assert read_flac_seconds(FLAC[:cut]) == 0
    assert read_flac_seconds(b"\0" * 100) == read_flac_seconds(FLAC[:18] + bytes(8)) == 0


async def test_a_store_as_artist_is_told_from_a_real_name():
    assert names_a_store("Tidal", CAPTION.format("x", "Tidal")) and names_a_store("QOBUZ", CAPTION.format("x", "Qobuz"))
    assert names_a_store("Apple Music", "Platform: Apple Music")
    assert not names_a_store("Tidal", "Platform: Qobuz")  # a band may be called Tidal
    assert not names_a_store("Tidal", "") and not names_a_store("", "Platform: Tidal") and not names_a_store("Joji", "Platform: Tidal")


def test_correcting_from_outside_needs_the_password(tmp_path: Path):
    with TestClient(build_app(data_dir=tmp_path, start_telegram=False)) as client:
        assert client.post("/api/library/artists", json={"items": []}).status_code == 401
        assert client.get("/api/library/artists").status_code == 401
        client.post("/api/auth/setup-password", json={"password": "secret-password"})
        assert client.post("/api/library/artists", json={"items": [{"id": 1, "artist": "X"}]}).json() == {"corrected": 0}
        assert client.get("/api/library/artists").json() == {"items": []}
        for bad in ({}, {"items": 5}, {"items": [1]}, {"items": [{"id": "x", "artist": "y"}]}):
            assert client.post("/api/library/artists", json=bad).status_code == 400
