"""The database can be lost with the server, so a copy of it has to exist, be whole, and come back in full."""
from __future__ import annotations

import asyncio
import gzip
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from backup import INDIA, Backup, BackupError
from db import Database
from harvester import LogBuffer
from main import ArchiverRuntime, build_app
from parser import ParsedTrack
from test_reliability import ARCHIVE, Client, upload

pytestmark = pytest.mark.asyncio


class Saved(Client):
    """Telegram with a Saved Messages chat."""

    def __init__(self, history=()):
        super().__init__(history=history)
        self.saved, self.day, self.broken = {}, datetime(2027, 1, 1, 9, tzinfo=INDIA), None

    def is_connected(self):
        return True

    async def disconnect(self):
        return None

    def note(self, name, text, data=b"x"):
        self.next_id += 1
        self.saved[self.next_id] = SimpleNamespace(
            id=self.next_id, message=text, date=self.day.astimezone(timezone.utc), data=data,
            file=SimpleNamespace(name=name, size=len(data)) if name else None,
        )
        return self.saved[self.next_id]

    async def send_file(self, target, file=None, caption="", **_):
        assert target == "me"
        if self.broken:
            raise self.broken
        return self.note(Path(file).name, caption, Path(file).read_bytes())

    def iter_messages(self, chat_id, min_id=0, limit=None, search="", reverse=False):
        if chat_id != "me":
            return self._others(chat_id, min_id, limit, reverse)
        return self._mine(search, limit)

    async def _mine(self, search, limit):
        for m in sorted(self.saved.values(), key=lambda m: -m.id)[:limit]:
            if search in m.message:
                yield m

    async def _others(self, chat_id, min_id, limit, reverse):
        found = [m async for m in Client.iter_messages(self, chat_id, min_id)]
        for m in (found[::-1] if reverse else found)[:limit]:
            yield m

    async def get_messages(self, chat_id, ids=None, limit=None):
        return self.saved.get(ids) if chat_id == "me" else await super().get_messages(chat_id, ids, limit)

    async def download_media(self, message, file):
        Path(file).write_bytes(message.data)

    async def delete_messages(self, chat, ids):
        assert chat == "me"
        for i in ids:
            del self.saved[i]


class Server:
    def __init__(self, path, client):
        self.path, self.client = path, client

    async def __aenter__(self):
        self.r = r = ArchiverRuntime(self.path, start_telegram=False)
        r.config_mgr.update(archive_channel_id=ARCHIVE, telegram_session_string="secret-login", tidal_client_secret="secret-key")
        await r.db.init()
        r.client, r.account_info = self.client, {"id": 1}
        r.backup._now = lambda: self.client.day
        await r.harvester.attach(self.client)
        return r

    async def __aexit__(self, *_):
        await self.r.shutdown()


async def add(db, *titles, first=1):
    for i, title in enumerate(titles):
        track = ParsedTrack(title, "Artist", "", title.lower(), "artist", "", 200, "flac", 16, 44.1, 1, "", "x", "")
        await db.upsert_track(first + i, track)
        await db.upsert_media_mapping(f"vid-{title}", ARCHIVE, first + i, title, "Artist", 200)


async def titles(db):
    return sorted(r["title"] for r in await db.conn.fetch("SELECT title FROM tracks"))


async def finished(b):
    await b._job
    assert not b.state


async def test_a_backup_comes_back_in_full_on_a_new_server(tmp_path: Path):
    telegram = Saved()
    async with Server(tmp_path / "old", telegram) as old:
        await add(old.db, "One", "Two")
        await old.db.enqueue_job("song", "Half done", "Half done", dedupe_key="k")
        old.backup.save_now()
        await finished(old.backup)
        assert old.backup.problem == ""
        assert not list((tmp_path / "old").glob("*.gz")) + list((tmp_path / "old").glob("*.tmp"))
    async with Server(tmp_path / "new", telegram) as new:
        (item,) = (await new.backup.overview())["items"]
        assert (item["songs"], item["day"]) == (2, "2027-01-01")
        new.backup.restore(item["id"])
        await finished(new.backup)
        assert new.backup.problem == "" and await titles(new.db) == ["One", "Two"]
        assert (await new.db.get_media_mapping("vid-Two"))["msg_id"] == 2
        assert await new.db.list_queue() == []  # what was under way that day isn't started again
        assert new.worker._task and new.discovery._task and new.harvester.client is telegram
        assert (await new.db.get_library_stats())["total"] == 2
        assert not list((tmp_path / "new").glob("restore*"))


async def test_no_login_and_no_key_is_in_a_backup(tmp_path: Path):
    telegram = Saved()
    async with Server(tmp_path, telegram) as r:
        await add(r.db, "One")
        r.backup.save_now()
        await finished(r.backup)
        (message,) = telegram.saved.values()
        plain = gzip.decompress(message.data)
        cfg = r.config_mgr.config
        assert b"One" in plain
        for secret in ("secret-login", "secret-key", cfg.webhook_token, cfg.session_secret):
            assert secret.encode() not in plain


async def test_songs_saved_after_the_backup_are_read_from_the_archive(tmp_path: Path):
    telegram = Saved()
    async with Server(tmp_path, telegram) as r:
        await add(r.db, "One", "Two")
        r.backup.save_now()
        await finished(r.backup)
        await add(r.db, "Three", "Four", first=3)
        for i, title in enumerate(("Three", "Four"), 3):
            telegram.history[(ARCHIVE, i)] = upload(i, title, chat=ARCHIVE)
        r.backup.restore(next(iter(telegram.saved)))
        await finished(r.backup)
        assert await titles(r.db) == ["Four", "One", "Three", "Two"]
        kept = sqlite3.connect(tmp_path / "archiver.before-restore.db")  # and the replaced one is still there
        assert kept.execute("SELECT COUNT(*) FROM media_mappings").fetchone()[0] == 4
        kept.close()


@pytest.mark.parametrize("damage", ["cut", "noise", "other", "bits"])
async def test_a_damaged_backup_changes_nothing(tmp_path: Path, damage):
    telegram = Saved()
    async with Server(tmp_path, telegram) as r:
        await add(r.db, *(f"Song {i}" for i in range(300)))
        r.backup.save_now()
        await finished(r.backup)
        (message,) = telegram.saved.values()
        plain = bytearray(gzip.decompress(message.data))
        plain[8192:40000] = b"\xff" * (40000 - 8192)
        message.data = {
            "cut": message.data[: len(message.data) // 2], "noise": b"nothing", "other": gzip.compress(b"text" * 999),
            "bits": gzip.compress(bytes(plain)),
        }[damage]
        r.backup.restore(message.id)
        await finished(r.backup)
        assert "nothing was changed" in r.backup.problem
        assert len(await titles(r.db)) == 300 and not list(tmp_path.glob("restore*"))


async def test_a_failed_switch_goes_back_to_the_old_database(tmp_path: Path, monkeypatch):
    async with Server(tmp_path, Saved()) as r:
        await add(r.db, "One")
        new = tmp_path / "new.db"
        new.write_bytes(b"not a database at all" * 500)
        with pytest.raises(sqlite3.DatabaseError):
            await r.replace_database(new)
        assert await titles(r.db) == ["One"] and r.worker._task and r.harvester.client


async def test_the_copy_is_whole_while_songs_keep_arriving(tmp_path: Path, monkeypatch):
    async with Server(tmp_path, Saved()) as r:
        await add(r.db, *(f"Song {i}" for i in range(3000)))
        copy, packed = tmp_path / "c", tmp_path / "p"
        work = asyncio.create_task(asyncio.to_thread(r.backup._pack, copy, packed))
        added = 0
        while not work.done():
            async with r.db.conn.together():  # both or none
                await add(r.db, f"New {added}", first=10_000 + added)
            added += 1
            await asyncio.sleep(0)
        await work
        db = sqlite3.connect(copy)
        assert added > 20 and db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        songs, links = (db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("tracks", "media_mappings"))
        db.close()
        assert 3000 <= songs == links <= 3000 + added


async def test_once_a_day_and_the_last_seven_days_are_kept(tmp_path: Path):
    telegram = Saved()
    mine = telegram.note("holiday.jpg", "my own picture #archiverbackup").id
    other = telegram.note(None, "archiverbackup is a word").id
    async with Server(tmp_path, telegram) as r:
        await add(r.db, "One")
        for day in range(1, 11):
            telegram.day = datetime(2027, 1, day, 8, 9, tzinfo=INDIA)
            assert not await r.backup._due()
            telegram.day += timedelta(minutes=1)
            assert await r.backup._due()
            await r.backup._begin("saving", r.backup._save(by_hand=False))
            assert not await r.backup._due()
        r.backup.save_now()  # by hand, on a day that has one: the newer one stays
        await finished(r.backup)
        days = [i["day"] for i in (await r.backup.overview())["items"]]
        assert days == [f"2027-01-{d:02}" for d in range(10, 3, -1)]
        assert {mine, other} < set(telegram.saved) and len(telegram.saved) == 9


async def test_a_new_empty_server_does_not_push_out_good_backups(tmp_path: Path):
    telegram = Saved()
    async with Server(tmp_path / "old", telegram) as r:
        await add(r.db, *(f"Song {i}" for i in range(20)))
        r.backup.save_now()
        await finished(r.backup)
    async with Server(tmp_path / "new", telegram) as r:
        await add(r.db, "One")
        await r.backup._begin("saving", r.backup._save(by_hand=False))
        assert "Restore that one" in r.backup.problem and len(telegram.saved) == 1
        r.backup.save_now()  # the owner insists
        await finished(r.backup)
        assert r.backup.problem == ""


async def test_a_failure_is_shown_and_tried_again_later(tmp_path: Path):
    telegram = Saved()
    async with Server(tmp_path, telegram) as r:
        await add(r.db, "One")
        telegram.broken = ConnectionError("no way")
        await r.backup._begin("saving", r.backup._save(by_hand=False))
        assert "no way" in r.backup.problem and not await r.backup._due()
        assert not list(tmp_path.glob("*.gz"))
        r.backup._retry_at, telegram.broken = 0.0, None
        assert await r.backup._due()
        await r.backup._begin("saving", r.backup._save(by_hand=False))
        assert r.backup.problem == "" and len(telegram.saved) == 1


async def test_a_backup_that_came_out_wrong_is_not_sent(tmp_path: Path, monkeypatch):
    telegram = Saved()
    async with Server(tmp_path, telegram) as r:
        await add(r.db, *(f"Song {i}" for i in range(50)))
        pack = r.backup._pack

        def cut(copy, packed):
            pack(copy, packed)
            packed.write_bytes(packed.read_bytes()[:-500])

        monkeypatch.setattr(r.backup, "_pack", cut)
        r.backup.save_now()
        await finished(r.backup)
        assert "can't be read" in r.backup.problem and not telegram.saved and not list(tmp_path.glob("*.tmp"))
        r.backup._pack = pack
        monkeypatch.setattr(telegram, "note", lambda name, text, data, real=telegram.note: real(name, text, data[:-1]))
        r.backup.save_now()
        await finished(r.backup)
        assert "didn't keep the file" in r.backup.problem


async def test_only_one_thing_at_a_time_and_unknown_backups(tmp_path: Path):
    async with Server(tmp_path, Saved()) as r:
        r.backup.restore(5)
        with pytest.raises(BackupError):
            r.backup.save_now()
        await finished(r.backup)
        assert "isn't in Saved Messages" in r.backup.problem


async def test_packing_leaves_the_processor_alone(tmp_path: Path):
    db = Database(tmp_path / "a.db")
    await db.init()
    await db.conn.executemany(
        "INSERT INTO processed_messages VALUES(?, ?, ?)", ((1, i, f"{i * 7919 % 100003} some text that differs") for i in range(120_000))
    )
    await db.commit()
    b = Backup(SimpleNamespace(data_dir=tmp_path), db, LogBuffer(), lambda: None, None)
    before, started = time.process_time(), time.perf_counter()
    await asyncio.to_thread(b._pack, tmp_path / "c", tmp_path / "p")
    share = (time.process_time() - before) / (time.perf_counter() - started)
    await db.close()
    assert share < 0.15, share


def test_from_the_dashboard(tmp_path: Path):
    with TestClient(build_app(data_dir=tmp_path, start_telegram=False)) as client:
        assert client.get("/api/backup").status_code == 401
        assert client.post("/api/backup/save", json={}).status_code == 401
        client.post("/api/auth/setup-password", json={"password": "secret-password"})
        assert client.get("/api/backup").json() == {"state": "", "problem": "", "items": []}
        assert client.post("/api/backup/save", json={}).json()["state"] == "saving"
        for _ in range(50):
            if not client.get("/api/status").json()["backup"]["state"]:
                break
            time.sleep(0.02)
        assert "Telegram isn't connected" in client.get("/api/backup").json()["problem"]
        assert client.post("/api/backup/restore", json={"id": "x"}).status_code == 400
        assert client.post("/api/backup/delete", json={}).status_code == 404
