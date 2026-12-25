"""No delivered track may be lost, and no archived track may be downloaded twice."""
from __future__ import annotations

import asyncio
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon.errors import FloodWaitError
from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeFilename

from bot_worker import BotSlots, BotWorker, PendingInteraction
from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer
from parser import make_dedupe_key
from playlist_importer import PlaylistResult, PlaylistTrack
from url_resolver import AlbumTrack, ResolvedAlbum, ResolvedTrack, current_job

pytestmark = pytest.mark.asyncio

ALAC, LOSSLESS, ARCHIVE = 222, 333, -1009


def flood(seconds: int) -> FloodWaitError:
    exc = FloodWaitError(request=None, capture=0)
    exc.seconds = seconds
    return exc


def upload(msg_id, title, artist="Artist", duration=200, chat=LOSSLESS, reply=None, text="Quality: 24bit-48kHz FLAC", name=None, sender=None):
    ext, mime = (".flac", "audio/flac") if chat != ALAC else (".m4a", "audio/mp4")
    if name and name.endswith(".m4a"):
        mime = "audio/mp4"
    doc = SimpleNamespace(
        mime_type=mime,
        size=1000,
        attributes=[
            DocumentAttributeFilename(file_name=name or f"{title}{ext}"),
            DocumentAttributeAudio(duration=duration, title=title, performer=artist),
        ],
    )
    return SimpleNamespace(
        id=msg_id, chat_id=chat, sender_id=sender or chat, reply_to_msg_id=reply, raw_text=text, message=text,
        document=doc, media=doc, buttons=None, entities=None,
    )


class Client:
    """A Telegram stand-in: bots answer through ``script``, the archive records what it receives."""

    def __init__(self, script=None, history=()):
        self.script = script
        self.history = {(m.chat_id, m.id): m for m in history}
        self.handlers = []
        self.sent = []
        self.calls = []
        self.copy_errors = []
        self.skip = set()
        self.next_id = 100
        self.next_archive = 9000

    async def get_entity(self, handle):
        return SimpleNamespace(id={"@my_backup_bot": 111, "@my_apple_bot": ALAC, "@my_lossless_bot": LOSSLESS}[handle])

    def add_event_handler(self, cb, ef=None):
        self.handlers.append((cb, ef))

    def remove_event_handler(self, cb):
        self.handlers = [(h, f) for h, f in self.handlers if h != cb]

    async def emit(self, msg, edit=False):
        self.history[(msg.chat_id, msg.id)] = msg
        want = "MessageEdited" if edit else "NewMessage"
        for cb, ef in list(self.handlers):
            if type(ef).__name__ == want and msg.chat_id in (ef.chats or ()):
                await cb(SimpleNamespace(message=msg))

    async def send_message(self, chat_id, text):
        self.next_id += 10
        cmd = self.next_id
        self.sent.append(text)

        async def answer():
            result = self.script(self, chat_id, cmd, text)
            if asyncio.iscoroutine(result):
                await result

        if self.script:
            asyncio.get_running_loop().create_task(answer())
        return SimpleNamespace(id=cmd)

    async def get_messages(self, chat_id, ids=None, limit=None):
        return self.history.get((chat_id, ids)) if ids else []

    async def iter_messages(self, chat_id, min_id=0, limit=None):
        found = sorted((m for (c, i), m in self.history.items() if c == chat_id and i > min_id), key=lambda m: -m.id)
        for m in found[:limit]:
            yield m

    async def forward_messages(self, target, ids, from_peer=None, drop_author=True):
        self.calls.append(ids)
        if self.copy_errors:
            raise self.copy_errors.pop(0)
        out = []
        for i in ids if isinstance(ids, list) else [ids]:
            if i in self.skip:
                out.append(None)
                continue
            self.next_archive += 1
            out.append(SimpleNamespace(id=self.next_archive))
        return out if isinstance(ids, list) else out[0]

    async def send_file(self, target, file=None, **kw):
        raise RuntimeError("send_file is down")

    async def delete_messages(self, *a, **kw):
        return None


class Catalog:
    """Resolver stand-in."""

    def __init__(self, tidal=None, qobuz=None, apple=None, album=None, tracks=()):
        self.hits = {"tidal": tidal or {}, "qobuz": qobuz or {}, "apple": apple or {}}
        self.album, self.tracks = album, list(tracks)
        self.asked = []
        self.details = {}

    def tidal_configured(self):
        return True

    def qobuz_configured(self):
        return bool(self.hits["qobuz"])

    async def _find(self, platform, title, artists):
        self.asked.append((platform, title, artists))
        return self.hits[platform].get((title, artists)) or self.hits[platform].get(title)

    async def resolve_tidal(self, title, artists="", duration=0):
        return await self._find("tidal", title, artists)

    async def resolve_qobuz(self, title, artists="", duration=0):
        return await self._find("qobuz", title, artists)

    async def resolve_itunes(self, title, artists="", duration=0):
        return await self._find("apple", title, artists)

    async def resolve_tidal_album(self, album, artists=""):
        return self.album

    async def resolve_qobuz_album(self, album, artists="", exclude_urls=None):
        return None

    async def resolve_itunes_album(self, album, artists="", *, store="US"):
        return None

    async def album_tracks(self, platform, url):
        return self.tracks

    async def track_details(self, platform, item_id):
        return self.details.get(platform)


def track(title, artist="Artist", n=1, platform="tidal", duration=200, names=()):
    base = {"tidal": "https://tidal.com/browse/track/", "qobuz": "https://open.qobuz.com/track/"}
    url = base[platform] + str(n) if platform in base else f"https://music.apple.com/us/song/x/{n}"
    return ResolvedTrack(platform, url, title, artist, duration, names=names)


class Rig:
    def __init__(self, path, client, catalog=None):
        self.path, self.client, self.catalog = path, client, catalog or Catalog()

    async def __aenter__(self):
        self.cfg = ConfigManager(self.path)
        self.cfg.update(
            archive_channel_id=ARCHIVE, download_group_1_id=-1001, download_group_2_id=-1002,
            step_timeout=1, alac_mode_timeout=1, download_timeout=2, album_idle_timeout=1,
        )
        self.db = Database(self.cfg.db_path)
        await self.db.init()
        self.logs = LogBuffer()
        self.wake = asyncio.Event()
        self.h = Harvester(self.cfg, self.db, self.logs, self.wake)
        self.h._archive_pace_interval = 0.0
        self.w = BotWorker(self.cfg, self.db, self.h, self.logs, self.wake, resolver=self.catalog)
        self.w.UPLOAD_RETRY_SECONDS = self.w.CONCURRENCY_RETRY_SECONDS = 0.01
        self.w.BACKUP_POST_SEND_DELAY_SECONDS = self.w.BULK_SEND_GAP = 0.0
        await self.h.attach(self.client)
        return self

    async def __aexit__(self, *_):
        await self.w.stop()
        await self.h.stop_background()
        await self.db.close()

    async def ask(self, title, artists="Artist", *, media_id="", source="webhook_queue", album="", kind="song", duration=0):
        key = f"album:{title}" if kind == "album" else make_dedupe_key(title, artists)
        return await self.db.enqueue_job(
            kind, f"{title} {artists}", title, artists, album or (title if kind == "album" else ""), duration, key,
            source, media_id=media_id,
        )

    async def run_next(self, lane="lossless_1"):
        job = await self.db.claim_next_job()
        assert job is not None
        await self.w.process_job(job, primary_bot=lane)
        await self.settle()
        return await self.db.get_job(job["id"])

    async def settle(self):
        await self.h.drain_copies()
        await asyncio.gather(*self.w._finish_tasks)

    async def titles(self):
        return sorted(t["title"] for t in (await self.db.list_tracks(limit=5000))[0])


# ── Nothing delivered is lost ─────────────────────────────────────────────────


async def test_restart_between_delivery_and_copy_still_archives_and_maps(tmp_path: Path):
    def deliver(client, chat, cmd, text):
        return client.emit(upload(cmd + 1, "Song", reply=cmd))

    client = Client(deliver)
    client.copy_errors = [ConnectionError("gone")] * 50
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        await rig.ask("Song", media_id="vidSong0001")
        job = await rig.run_next()
        assert job["status"] == "archiving"  # delivered isn't done
        assert await rig.titles() == []

    # A new process: nothing in memory, only the database and the chat history survive.
    after = Client(history=client.history.values())
    async with Rig(tmp_path, after) as rig:
        await rig.db.conn.execute("UPDATE pending_copies SET next_try_at=''")
        await rig.settle()
        assert await rig.titles() == ["Song"]
        assert (await rig.db.get_job(job["id"]))["status"] == "done"
        assert (await rig.db.get_media_mapping("vidSong0001"))["msg_id"] == 9001


async def test_copy_gives_up_visibly_and_retry_needs_no_new_download(tmp_path: Path):
    client = Client(lambda c, chat, cmd, text: c.emit(upload(cmd + 1, "Song", reply=cmd)))
    client.copy_errors = [ConnectionError("down")] * 7
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        await rig.ask("Song")
        job = await rig.run_next()
        for _ in range(8):
            await rig.db.conn.execute("UPDATE pending_copies SET next_try_at=''")
            await rig.settle()
        job = await rig.db.get_job(job["id"])
        assert job["status"] == "failed" and "couldn't be copied" in job["error"]
        assert (await rig.db.copy_counts())["failed"] == 1

        assert await rig.db.retry_job(job["id"])
        await rig.settle()
        assert (await rig.db.get_job(job["id"]))["status"] == "done"
        assert len(client.sent) == 1


async def test_uploads_missed_while_offline_are_collected_once(tmp_path: Path):
    old = upload(50, "Seen Before")
    client = Client(history=[old, upload(60, "Missed A"), upload(61, "Missed B", chat=LOSSLESS)])
    async with Rig(tmp_path, client) as rig:
        await rig.db.mark_message_seen(LOSSLESS, 50)
        assert await rig.h.catch_up() == 2
        await rig.settle()
        assert await rig.titles() == ["Missed A", "Missed B"]
        assert await rig.h.catch_up() == 0


async def test_first_run_does_not_import_old_history(tmp_path: Path):
    client = Client(history=[upload(i, f"Old {i}") for i in range(1, 9)])
    async with Rig(tmp_path, client) as rig:
        assert await rig.h.catch_up() == 0
        await rig.settle()
        assert await rig.titles() == []


async def test_batch_copy_keeps_ids_and_mappings_and_retries_skipped_tracks(tmp_path: Path):
    client = Client()
    async with Rig(tmp_path, client) as rig:
        for i in range(1, 6):
            rig.h.register_job_message(LOSSLESS, 500 + i, {"media_id": f"video{i:06d}", "title": f"T{i}", "artists": "Artist"})
            assert (await rig.h.ingest(upload(i, f"T{i}", reply=500 + i)))[0] == "staged"
        client.skip = {3}
        batch_call = asyncio.create_task(rig.h.drain_copies())
        await asyncio.sleep(0.05)
        client.skip = set()
        await rig.db.conn.execute("UPDATE pending_copies SET next_try_at=''")
        await batch_call
        await rig.settle()
        assert client.calls[0] == [1, 2, 3, 4, 5]
        rows = {t["title"]: t["archive_msg_id"] for t in (await rig.db.list_tracks())[0]}
        assert len(set(rows.values())) == 5
        for i in range(1, 6):
            assert (await rig.db.get_media_mapping(f"video{i:06d}"))["msg_id"] == rows[f"T{i}"]


async def test_flood_wait_slows_copying_and_loses_nothing(tmp_path: Path):
    client = Client()
    client.copy_errors = [flood(-2)]
    async with Rig(tmp_path, client) as rig:
        for i in range(1, 5):
            await rig.h.ingest(upload(i, f"T{i}"))
        await rig.settle()
        assert await rig.titles() == ["T1", "T2", "T3", "T4"]
        assert rig.h._archive_slowdown > 1.0


async def test_live_song_is_copied_before_an_album_backlog(tmp_path: Path):
    client = Client()
    async with Rig(tmp_path, client) as rig:
        rig.h._batch_limit = 1
        for i in range(1, 5):
            await rig.h.ingest(upload(i, f"Album {i}"))
        live = {"id": 1, "priority": 0}
        await rig.h.ingest(upload(9, "Live"), job=live)
        await rig.settle()
        assert client.calls[0] == 9


async def test_same_song_delivered_twice_is_archived_once(tmp_path: Path):
    client = Client()
    async with Rig(tmp_path, client) as rig:
        await rig.h.ingest(upload(1, "Song"))
        await rig.h.ingest(upload(2, "Song"))
        await rig.settle()
        assert await rig.titles() == ["Song"] and client.calls == [1]


# ── No repeat downloads ───────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "asked, artist",
    [
        ("花も騒めく - The flowers are also noisy", "Yorushika"),
        ("The flowers are also noisy (花も騒めく)", "Yorushika"),
        ("The flowers are also noisy (Official Video)", "Yorushika"),
    ],
)
async def test_archived_song_is_recognised_on_arrival(tmp_path: Path, asked, artist):
    async with Rig(tmp_path, Client()) as rig:
        await rig.h.process_group_message(upload(1, "The flowers are also noisy", "Yorushika", 220))
        assert (await rig.ask(asked, artist, media_id="vid00000001"))[0] == "already_archived"


async def test_japanese_only_title_is_recognised_after_the_store_match(tmp_path: Path):
    hit = track("The flowers are also noisy", "Yorushika", duration=220)
    client = Client()
    async with Rig(tmp_path, client, Catalog(tidal={"花も騒めく": hit})) as rig:
        await rig.h.process_group_message(upload(1, "The flowers are also noisy", "Yorushika", 220))
        assert (await rig.ask("花も騒めく", "ヨルシカ", media_id="vid00000001"))[0] == "queued"
        job = await rig.run_next()
        assert job["status"] == "skipped" and client.sent == []
        assert (await rig.db.get_media_mapping("vid00000001"))["msg_id"] == 9001
        # The name is remembered, so the next request needs no lookup at all.
        assert (await rig.ask("花も騒めく", "ヨルシカ", media_id="vid00000002"))[0] == "already_archived"


async def test_similar_artist_name_is_not_the_archived_song(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await rig.h.process_group_message(upload(1, "Группа крови", "Кино Фильм", 149))
        assert (await rig.ask("Группа крови", "Кино"))[0] == "queued"
        await rig.h.process_group_message(upload(2, "Song", "Some One & Other"))
        assert (await rig.ask("Song", "Other"))[0] == "already_archived"


async def test_live_version_is_still_a_different_song(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await rig.h.process_group_message(upload(1, "Song", "Artist"))
        assert (await rig.ask("Song (Live)"))[0] == "queued"


async def test_names_from_existing_mappings_are_learned_once(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await rig.h.process_group_message(upload(1, "Idol", "YOASOBI"))
        row = (await rig.db.list_tracks())[0][0]
        await rig.db.upsert_media_mapping("vid00000001", ARCHIVE, row["archive_msg_id"], "アイドル", "YOASOBI", 0, row["id"])
        await rig.db.conn.execute("DELETE FROM meta WHERE key='aliases_backfilled'")
        await rig.db._backfill_aliases()
        assert (await rig.ask("アイドル", "YOASOBI"))[0] == "already_archived"


async def test_two_titles_for_one_song_download_once_and_both_map(tmp_path: Path):
    async def slow(client, chat, cmd, text):
        await asyncio.sleep(0.1)
        await client.emit(upload(cmd + 1, "Idol", "YOASOBI", reply=cmd))

    hit = track("Idol", "YOASOBI")
    client = Client(slow)
    async with Rig(tmp_path, client, Catalog(tidal={"Idol": hit, "アイドル": hit})) as rig:
        await rig.ask("Idol", "YOASOBI", media_id="vid00000001")
        await rig.ask("アイドル", "YOASOBI", media_id="vid00000002")
        rig.w.start()
        for _ in range(100):
            if await rig.db.get_media_mapping("vid00000001") and await rig.db.get_media_mapping("vid00000002"):
                break
            await asyncio.sleep(0.03)
        assert len(client.sent) == 1
        assert (await rig.db.get_media_mapping("vid00000002"))["msg_id"] == 9001


# ── Bot errors ────────────────────────────────────────────────────────────────


def say(client, chat, msg_id, text, reply=None):
    return client.emit(
        SimpleNamespace(
            id=msg_id, chat_id=chat, sender_id=chat, reply_to_msg_id=reply, raw_text=text, message=text,
            document=None, media=None, buttons=None, entities=None,
        )
    )


async def test_recognised_error_moves_on_at_once(tmp_path: Path):
    def script(client, chat, cmd, text):
        if text.startswith("/rip"):
            return say(client, chat, cmd + 1, "❌ Error: Not available in any of configured [NZ] regions.", cmd)
        return client.emit(upload(cmd + 1, "Song", chat=ALAC, reply=cmd, text="Quality: 24bit-48kHz ALAC"))

    client = Client(script)
    catalog = Catalog(tidal={"Song": track("Song")}, apple={"Song": track("Song", platform="apple")})
    async with Rig(tmp_path, client, catalog) as rig:
        rig.cfg.update(download_timeout=60)
        await rig.ask("Song")
        job = await asyncio.wait_for(rig.run_next(), timeout=5)
        assert job["status"] == "done" and job["bot_used"] == "@my_apple_bot"


async def test_upload_error_is_retried_once(tmp_path: Path):
    tries = []

    def script(client, chat, cmd, text):
        tries.append(text)
        if len(tries) == 1:
            return say(client, chat, cmd + 1, "❌ An error occurred during file upload.", cmd)
        return client.emit(upload(cmd + 1, "Song", reply=cmd))

    async with Rig(tmp_path, Client(script), Catalog(tidal={"Song": track("Song")})) as rig:
        await rig.ask("Song")
        assert (await rig.run_next())["status"] == "done"
        assert len(tries) == 2 and tries[0] == tries[1]


async def test_dolby_atmos_counts_as_a_failed_source(tmp_path: Path):
    def script(client, chat, cmd, text):
        if "tidal" in text:
            return client.emit(upload(cmd + 1, "Song", reply=cmd, text="Quality: ATMOS EAC3-JOC", name="Song.m4a"))
        return client.emit(upload(cmd + 1, "Song", reply=cmd))

    client = Client(script)
    catalog = Catalog(tidal={"Song": track("Song")}, qobuz={"Song": track("Song", platform="qobuz")})
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("Song")
        assert (await rig.run_next())["status"] == "done"
        assert ["tidal" in client.sent[0], "qobuz" in client.sent[1]] == [True, True]


async def test_refusal_without_reply_link_hits_only_the_new_command(tmp_path: Path):
    """Another download is already running when the bot refuses a new link without replying to it."""

    async def script(client, chat, cmd, text):
        if text.endswith("/1 #tgu"):
            await say(client, chat, cmd + 1, "✅ Request received. Processing...", cmd)
            await asyncio.sleep(0.4)
            await client.emit(upload(cmd + 5, "First", reply=cmd))
        else:
            await say(client, chat, cmd + 1, "Invalid URL. Use one from supported services.")

    client = Client(script)
    catalog = Catalog(tidal={"First": track("First", n=1), "Second": track("Second", n=2)})
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("First")
        await rig.ask("Second")
        a, b = await rig.db.claim_next_job(), await rig.db.claim_next_job()
        first = asyncio.create_task(rig.w.process_job(a, "lossless_1"))
        await asyncio.sleep(0.1)
        await asyncio.wait_for(rig.w.process_job(b, "lossless_2"), timeout=6)
        await first
        await rig.settle()
        assert (await rig.db.get_job(a["id"]))["status"] == "done"
        assert "Invalid URL" in (await rig.db.get_job(b["id"]))["error"]


async def test_busy_bot_is_asked_again_instead_of_failing(tmp_path: Path):
    tries = []

    def script(client, chat, cmd, text):
        tries.append(text)
        if len(tries) < 3:
            return say(client, chat, cmd + 1, "⏳ You have reached your concurrent request limit of 5. Please wait.")
        return client.emit(upload(cmd + 1, "Song", reply=cmd))

    async with Rig(tmp_path, Client(script), Catalog(tidal={"Song": track("Song")})) as rig:
        await rig.ask("Song")
        assert (await rig.run_next())["status"] == "done"


async def test_rate_limited_song_is_postponed_not_failed(tmp_path: Path):
    client = Client(lambda c, chat, cmd, text: say(c, chat, cmd + 1, "Rate limit. Try again in 83s.", cmd))
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        await rig.ask("Song")
        job = await rig.run_next()
        assert job["status"] == "pending" and job["next_try_at"]
        assert await rig.db.claim_next_job() is None


async def test_reply_that_beats_the_send_confirmation_is_not_missed(tmp_path: Path):
    client = Client()
    original = client.send_message

    async def instant(chat_id, text):
        sent = await original(chat_id, text)
        await client.emit(upload(sent.id + 1, "Song", reply=sent.id))
        return sent

    client.send_message = instant
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        await rig.ask("Song")
        assert (await rig.run_next())["status"] == "done"


# ── Albums ────────────────────────────────────────────────────────────────────


def album_script(count):
    async def script(client, chat, cmd, text):
        if "/album/" in text:
            for i in range(1, count + 1):
                await client.emit(upload(cmd + i, f"Track {i}", reply=cmd))
        else:
            await client.emit(upload(cmd + 1, "Track 3", reply=cmd))

    return script


ALBUM = ResolvedAlbum("tidal", "https://tidal.com/browse/album/77", "Album", "Artist", track_count=3)
TRACKS = [AlbumTrack(f"Track {i}", "Artist", 200) for i in (1, 2, 3)]


async def test_partial_album_queues_only_the_missing_song(tmp_path: Path):
    client = Client(album_script(2))
    catalog = Catalog(album=ALBUM, tracks=TRACKS, tidal={"Track 3": track("Track 3", n=3)})
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("Album", kind="album", source="webhook_album")
        rig.cfg.update(album_idle_timeout=0)
        assert (await rig.run_next())["status"] == "partial"
        pending = await rig.db.list_jobs_with_status("pending")
        assert [j["title"] for j in pending] == ["Track 3"]
        assert (await rig.run_next())["status"] == "done"
        # Asking for the album again finds it complete without downloading it again.
        sent = len(client.sent)
        assert (await rig.ask("Album", kind="album"))[0] == "queued"
        assert (await rig.run_next())["status"] == "done"
        assert len(client.sent) == sent
        assert (await rig.ask("Album", kind="album"))[0] == "already_archived"


async def test_complete_album_frees_its_lane_without_waiting(tmp_path: Path):
    async with Rig(tmp_path, Client(album_script(3)), Catalog(album=ALBUM)) as rig:
        rig.cfg.update(album_idle_timeout=30)
        await rig.ask("Album", kind="album")
        assert (await asyncio.wait_for(rig.run_next(), timeout=5))["status"] == "done"


# ── Tasks stuck in @my_lossless_bot's queue ────────────────────────────────────


def board(*tasks):
    lines = [f"{i}. Task ID: {tid} (by @me)\n╭ Status: {state} (Link)\n ❌ Cancel: /cancel_{tid}" for i, (tid, state) in enumerate(tasks, 1)]
    return "🎶 Status Board (Page 1/1)\n\n" + "\n\n".join(lines)


def impatient(rig):
    w = rig.w
    w.QUEUE_CHECK_INTERVAL = w.QUEUE_CHECK_AFTER = w.STUCK_OVERTAKEN_SECONDS = w.CANCEL_REPLY_SECONDS = 0.05
    rig.cfg.update(download_timeout=5)


@pytest.mark.parametrize("bot_confirms", [True, False])
@pytest.mark.parametrize("left_over", [True, False])
async def test_stuck_task_is_cancelled_and_its_song_asked_again(tmp_path: Path, bot_confirms, left_over):
    first = {}

    async def script(client, chat, cmd, text):
        if text == "/cancel_aaa111":
            if bot_confirms:
                await say(client, chat, cmd + 1, "✅ Task aaa111 has been successfully cancelled.", reply=first["cmd"])
        elif text.startswith("/rip") and not first:
            first["cmd"] = cmd
            old = [("000fff", "Uploading")] if left_over else []
            await say(client, chat, cmd + 1, board(*old, ("aaa111", "Queued"), ("bbb222", "Downloading")))
        elif text.startswith("/rip"):
            await client.emit(upload(cmd + 1, "Song", reply=cmd))

    client = Client(script)
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        impatient(rig)
        watch = asyncio.create_task(rig.w._watch_bot_queue())
        # bbb222 is somebody's later task that has already started.
        later = PendingInteraction(client, LOSSLESS, LOSSLESS, 10**6)
        rig.w._waiting_rips[later] = (1e12, True)
        # And a playlist that has been running for longer must never be mistaken for it.
        playlist = PendingInteraction(client, LOSSLESS, LOSSLESS, 1)
        rig.w._waiting_rips[playlist] = (0.0, False)
        await rig.ask("Song")
        done = await asyncio.wait_for(rig.run_next(), timeout=4)
        watch.cancel()
        assert done["status"] == "done"
        assert [t.split()[0] for t in client.sent] == ["/rip", "/cancel_aaa111", "/rip"]
        assert later.events_q.empty() and playlist.events_q.empty()


async def test_hung_upload_is_cancelled_and_a_normal_one_is_not(tmp_path: Path):
    def uploading(elapsed):
        return f"Uploading (Link)\n├ Progress: Uploading single track...\n├ Speed: 11.24MB/s\n├ ETA (Elapsed): - ({elapsed})"

    async def script(client, chat, cmd, text):
        if text.startswith("/cancel"):
            await say(client, chat, cmd + 1, "✅ Task aaa111 has been successfully cancelled.", reply=cmd - 10)
        elif len(client.sent) == 1:
            await say(client, chat, cmd + 1, board(("aaa111", uploading("4m 2s")), ("bbb222", uploading("12s"))))
        else:
            await client.emit(upload(cmd + 1, "Song", reply=cmd))

    client = Client(script)
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        impatient(rig)
        watch = asyncio.create_task(rig.w._watch_bot_queue())
        await rig.ask("Song")
        assert (await asyncio.wait_for(rig.run_next(), timeout=4))["status"] == "done"
        watch.cancel()
        assert [t.split()[0] for t in client.sent] == ["/rip", "/cancel_aaa111", "/rip"]


@pytest.mark.parametrize("later_song_arrived", [True, False])
async def test_lost_song_is_asked_again_when_the_board_is_missing(tmp_path: Path, later_song_arrived):
    async def script(client, chat, cmd, text):
        if text.startswith("/rip") and len(client.sent) == 1:
            return
        if text.startswith("/rip"):
            # The board comes back and shows the task that was lost.
            await say(client, chat, cmd + 1, board(("aaa111", "Queued")))
            await client.emit(upload(cmd + 2, "Song", reply=cmd))

    client = Client(script)
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        impatient(rig)
        rig.w.OVERTAKEN_SONG_SECONDS = 0.2 if later_song_arrived else 99
        rig.w.SILENT_BOT_SECONDS = 99 if later_song_arrived else 0.2
        if later_song_arrived:
            rig.w._last_answered = time.monotonic() + 0.1
        watch = asyncio.create_task(rig.w._watch_bot_queue())
        await rig.ask("Song")
        assert (await asyncio.wait_for(rig.run_next(), timeout=4))["status"] == "done"
        await asyncio.sleep(0.4)
        watch.cancel()
        assert [t.split()[0] for t in client.sent] == ["/rip", "/rip", "/cancel_aaa111"]


async def test_sending_is_paced_for_playlists_and_stops_during_a_block(tmp_path: Path):
    times, blocked = [], []

    async def send(chat, text):
        if text == "live" and not blocked:
            blocked.append(time.monotonic())
            raise FloodWaitError(request=None, capture=0)
        times.append((text, time.monotonic()))
        return SimpleNamespace(id=1)

    async with Rig(tmp_path, Client()) as rig:
        rig.w.BULK_SEND_GAP = 0.2
        client = SimpleNamespace(send_message=send)

        async def as_job(priority, text):
            token = current_job.set({"priority": priority})
            try:
                await rig.w._send(client, 1, text)
            finally:
                current_job.reset(token)

        start = time.monotonic()
        await asyncio.gather(as_job(3, "a"), as_job(3, "b"), as_job(3, "c"), as_job(1, "now"))
        at = {text: when - start for text, when in times}
        assert at["now"] < 0.1 and at["b"] >= 0.15 and at["c"] >= 0.35
        await as_job(0, "live")
        assert times[-1][0] == "live" and times[-1][1] - blocked[0] >= 1.9


async def test_a_full_bot_gets_fewer_commands_until_it_has_room():
    slots = BotSlots(5, reserved_for_live=1)
    token = current_job.set({"priority": 3})
    entered, leave = [], asyncio.Event()

    async def use(name, refuse=False):
        async with slots.slot():
            entered.append(name)
            if refuse:
                slots.refused()
            else:
                await leave.wait()

    try:
        held = [asyncio.create_task(use(n)) for n in ("a", "b")]
        await asyncio.sleep(0)
        await use("refused", True)
        assert slots.usable == 2
        waiting = asyncio.create_task(use("c"))
        await asyncio.sleep(0.01)
        assert "c" not in entered  # not even tried while the bot is full
        slots.regain()
        await asyncio.sleep(0.01)
        assert "c" in entered
        leave.set()
        await asyncio.gather(*held, waiting)
        assert slots.in_use == 0
        for _ in range(9):
            slots.regain()
        assert slots.usable == 5
    finally:
        current_job.reset(token)


async def test_waiting_in_line_is_not_stuck(tmp_path: Path):
    async def script(client, chat, cmd, text):
        await say(client, chat, cmd + 1, board(("ccc333", "Downloading"), ("aaa111", "Queued")))
        await asyncio.sleep(0.6)
        await client.emit(upload(cmd + 2, "Song", reply=cmd))

    client = Client(script)
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        impatient(rig)
        watch = asyncio.create_task(rig.w._watch_bot_queue())
        await rig.ask("Song")
        assert (await asyncio.wait_for(rig.run_next(), timeout=4))["status"] == "done"
        watch.cancel()
        assert len(client.sent) == 1


async def test_tasks_left_over_from_before_are_cleared_when_the_bot_is_full(tmp_path: Path):
    state = {"stuck": True}

    async def script(client, chat, cmd, text):
        if text.startswith("/cancel"):
            state["stuck"] = False
        elif state["stuck"]:
            await say(client, chat, cmd + 1, board(("aaa111", "Queued"), ("bbb222", "Downloading")))
            await say(client, chat, cmd + 2, "⏳ You have reached your concurrent request limit of 5. Please wait.", reply=cmd)
        else:
            await client.emit(upload(cmd + 1, "Song", reply=cmd))

    client = Client(script)
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        impatient(rig)
        rig.w.CONCURRENCY_RETRY_SECONDS = 0.4
        watch = asyncio.create_task(rig.w._watch_bot_queue())
        await rig.ask("Song")
        assert (await asyncio.wait_for(rig.run_next(), timeout=4))["status"] == "done"
        watch.cancel()
        assert client.sent.count("/cancel_aaa111") == 1


# ── Spotify playlists ─────────────────────────────────────────────────────────


class SpotifyList:
    def __init__(self, count):
        self.count = count

    async def extract(self, url):
        tracks = [PlaylistTrack(f"Track {i}", "Artist", 200) for i in range(1, self.count + 1)]
        return PlaylistResult("spotify", url, "Mix", tracks, self.count)


LINK = "https://open.spotify.com/intl-de/playlist/AbC123?si=x"
COMMAND = "/rip https://open.spotify.com/playlist/AbC123 #tidal #tgu"


def playlist_script(client, chat, cmd, text):
    async def answer():
        if "/playlist/" not in text:
            await client.emit(upload(cmd + 1, "Track 6", reply=cmd))
            return
        await say(client, chat, cmd + 1, "Playlist: Mix\nTotal Tracks: 6\nNote:\n• Track no. 6 is unavailable", reply=cmd)
        for i in range(1, 6):
            await client.emit(upload(cmd + 1 + i, f"Track {i}", reply=cmd))
        await say(client, chat, cmd + 9, "Finished ✅", reply=cmd)

    return answer()


async def test_spotify_playlist_is_fetched_with_one_command(tmp_path: Path):
    client = Client(playlist_script)
    async with Rig(tmp_path, client, Catalog(tidal={"Track 6": track("Track 6", n=6)})) as rig:
        rig.h._playlist_importer = SpotifyList(6)
        summary = await rig.h.import_playlist_url(LINK)
        assert (summary["queued"], summary["in_one_go"]) == (6, 6)
        whole = next(j for j in await rig.db.list_queue(view="active") if j["kind"] == "spotify_playlist")
        assert await rig.db.playlist_progress(whole["id"]) == (6, 0)
        done = await asyncio.wait_for(rig.run_next(), timeout=10)
        assert (done["kind"], done["status"], client.sent) == ("spotify_playlist", "done", [COMMAND])
        assert rig.w.active_lanes_summary() == {}
        # The five that arrived are done with it; only the sixth is fetched alone.
        last = await rig.run_next()
        assert (last["title"], last["status"]) == ("Track 6", "done")
        assert await rig.db.claim_next_job() is None
        assert len(client.sent) == 2 and "/track/6" in client.sent[1]
        assert await rig.titles() == [f"Track {i}" for i in range(1, 7)]
        # Now that all of it is Archived, importing it again downloads nothing.
        assert (await rig.h.import_playlist_url(LINK))["queued"] == 0


async def test_mostly_archived_or_short_playlist_goes_song_by_song(tmp_path: Path):
    client = Client(playlist_script)
    async with Rig(tmp_path, client) as rig:
        rig.h._playlist_importer = SpotifyList(4)
        assert (await rig.h.import_playlist_url(LINK))["in_one_go"] == 0
        rig.h._playlist_importer = SpotifyList(12)  # 4 are already queued
        assert (await rig.h.import_playlist_url(LINK))["in_one_go"] == 8
        rig.h._playlist_importer = SpotifyList(23)  # 11 new songs of 23
        assert (await rig.h.import_playlist_url(LINK))["in_one_go"] == 0


async def test_unreadable_playlist_hands_its_songs_back(tmp_path: Path):
    def script(client, chat, cmd, text):
        return say(client, chat, cmd + 1, "❌ Failed to read Spotify playlist: 504 Server Error", reply=cmd)

    client = Client(script)
    async with Rig(tmp_path, client) as rig:
        rig.h._playlist_importer = SpotifyList(120)
        assert (await rig.h.import_playlist_url(LINK))["in_one_go"] == 100
        pending = await rig.db.list_jobs_with_status("pending")
        assert len(pending) == 21  # the bot can't see past song 100
        playlist = next(j for j in pending if j["kind"] == "spotify_playlist")
        await rig.w.process_job({**playlist, "status": "processing"}, primary_bot="lossless_1")
        assert (await rig.db.get_job(playlist["id"]))["status"] == "skipped"
        assert client.sent == [COMMAND, COMMAND]
        assert len(await rig.db.list_jobs_with_status("pending")) == 120


async def test_live_song_does_not_wait_for_its_playlist(tmp_path: Path):
    async with Rig(tmp_path, Client(playlist_script)) as rig:
        rig.h._playlist_importer = SpotifyList(6)
        await rig.h.import_playlist_url(LINK)
        status, ref = await rig.ask("Track 2", source="webhook", media_id="vid00000002")
        assert status == "already_queued"
        first = await rig.db.claim_next_job()
        assert (first["id"], first["title"], first["media_id"], first["priority"]) == (ref, "Track 2", "vid00000002", 0)
        assert (await rig.db.claim_next_job())["kind"] == "spotify_playlist"


async def test_live_song_moves_its_album_forward_and_is_mapped(tmp_path: Path):
    client = Client(album_script(3))
    async with Rig(tmp_path, client, Catalog(album=ALBUM)) as rig:
        await rig.ask("Other", source="web_ui")
        _, album_id = await rig.ask("Album", kind="album", source="discography_webui")
        status, ref = await rig.ask("Track 2", album="Album", source="webhook", media_id="vid00000002")
        assert (status, ref) == ("already_queued", album_id)
        job = await rig.run_next()
        assert job["id"] == album_id and job["status"] == "done"
        assert (await rig.db.get_media_mapping("vid00000002")) is not None
        assert await rig.db.list_waiting_songs() == []


async def test_song_missing_from_its_album_is_downloaded_alone(tmp_path: Path):
    catalog = Catalog(album=ALBUM, tidal={"Bonus": track("Bonus", n=9)})
    client = Client(album_script(3))
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("Album", kind="album")
        await rig.ask("Bonus", album="Album", source="webhook", media_id="vidBonus001")
        await rig.run_next()
        job = await rig.db.claim_next_job()
        assert job["title"] == "Bonus" and job["media_id"] == "vidBonus001" and job["solo"] == 1


async def test_album_is_noticed_while_other_uploads_are_still_being_copied(tmp_path: Path):
    """Seen live: 60 passive uploads were waiting to be copied, so the album's arrival went unnoticed,
    the job timed out after 3 minutes and the whole album was downloaded again."""
    client = Client(album_script(3))
    async with Rig(tmp_path, client, Catalog(album=ALBUM)) as rig:
        rig.h._archive_pace_interval = 0.4
        rig.h._archive_burst_limit = 1
        rig.h._batch_limit = 1
        rig.h.start_background()
        await asyncio.sleep(0.05)
        for i in range(15):
            asyncio.create_task(client.emit(upload(5000 + i, f"Sound Effect {i}", chat=-1001, sender=LOSSLESS)))
        await asyncio.sleep(0.05)
        await rig.ask("Album", kind="album", source="bitchord_album_copy")
        job = await rig.db.claim_next_job()
        await asyncio.wait_for(rig.w.process_job(job), timeout=1.5)
        assert (await rig.db.get_job(job["id"]))["status"] == "archiving"
        for _ in range(60):
            if (await rig.db.get_job(job["id"]))["status"] == "done":
                break
            await asyncio.sleep(0.05)
        # The album was asked for, so it is copied before the uploads nobody here asked for.
        titles = await rig.titles()
        assert {"Track 1", "Track 2", "Track 3"} <= set(titles) and len(titles) < 10
        assert len(client.sent) == 1


async def test_duplicates_do_not_use_up_copying_time(tmp_path: Path):
    client = Client()
    async with Rig(tmp_path, client) as rig:
        for i in range(12):
            await rig.h.ingest(upload(i + 1, f"Song {i}"))
        await rig.settle()
        rig.h._archive_pace_interval = 5.0
        for i in range(12):
            await rig.h.ingest(upload(i + 101, f"Song {i}"))
        await asyncio.wait_for(rig.settle(), timeout=2)
        assert (await rig.db.copy_counts())["pending"] == 0


async def test_track_deleted_from_the_archive_can_be_requested_again(tmp_path: Path):
    client = Client()
    async with Rig(tmp_path, client) as rig:
        rig.h.register_job_message(LOSSLESS, 7, {"media_id": "vid00000001", "title": "曲 - Song", "artists": "Artist"})
        await rig.h.process_group_message(upload(1, "Song", reply=7))
        await rig.h.process_group_message(upload(2, "Other"))
        assert (await rig.ask("曲", media_id="vid00000009"))[0] == "already_archived"

        await rig.h.on_archive_deleted(SimpleNamespace(deleted_ids=[9001, 555]))
        assert await rig.titles() == ["Other"]
        assert await rig.db.get_media_mapping("vid00000001") is None
        assert (await rig.ask("曲", media_id="vid00000009"))[0] == "queued"


async def test_rescan_forgets_missing_tracks_but_not_a_whole_library(tmp_path: Path):
    client = Client()
    async with Rig(tmp_path, client) as rig:
        for i in range(30):
            await rig.h.ingest(upload(i + 1, f"Song {i}"))
        await rig.settle()
        rows = (await rig.db.list_tracks(limit=100))[0]
        kept = [upload(r["archive_msg_id"], r["title"], chat=ARCHIVE) for r in rows[:-2]]
        client.history = {(m.chat_id, m.id): m for m in kept}
        await rig.h.scan_archive(force=True)
        assert len(await rig.titles()) == 28
        client.history = {(m.chat_id, m.id): m for m in kept[:3]}
        await rig.h.scan_archive(force=True)
        assert len(await rig.titles()) == 28


# ── Priority ──────────────────────────────────────────────────────────────────


async def test_queue_order_and_promotion(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        await rig.ask("Playlist", source="playlist_webui")
        await rig.ask("Manual", source="web_ui")
        await rig.ask("Upcoming")
        await rig.ask("Later")
        await rig.ask("Live", source="webhook")
        # The listener skips ahead to a song that was only queued as upcoming.
        assert (await rig.ask("Later", source="webhook"))[0] == "already_queued"
        order = [(await rig.db.claim_next_job())["title"] for _ in range(5)]
        assert order == ["Later", "Live", "Upcoming", "Manual", "Playlist"]


async def test_last_lossless_slot_is_only_for_live_songs():
    slots = BotSlots(5, reserved_for_live=1)
    release = asyncio.Event()
    running = []

    async def use(name, priority):
        current_job.set({"priority": priority})
        async with slots.slot():
            running.append(name)
            await release.wait()

    tasks = [asyncio.create_task(use(f"bulk{i}", 3)) for i in range(6)]
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert len(running) == 4
    tasks.append(asyncio.create_task(use("live", 0)))
    await asyncio.sleep(0.01)
    assert running[-1] == "live" and slots.in_use == 5
    release.set()
    await asyncio.gather(*tasks)
    assert slots.in_use == 0


async def test_uploader_title_and_video_id_fallbacks(tmp_path: Path):
    async def script(client, chat, cmd, text):
        if text.startswith("/altlinks"):
            await say(client, chat, cmd + 1, "🔍 Resolving music links and scanning platforms...")
            answer = SimpleNamespace(
                id=cmd + 1, chat_id=chat, sender_id=chat, reply_to_msg_id=None, document=None, media=None,
                raw_text="🎵 Track: Lemon\n👤 Artist: Kenshi Yonezu\n⏱️ Duration: 4m:35s\n🔗 Platforms: Qobuz | YouTube",
                message="", buttons=None,
                entities=[SimpleNamespace(url="https://open.qobuz.com/track/127565291")],
            )
            await client.emit(answer, edit=True)
        elif text.startswith("/rip"):
            await client.emit(upload(cmd + 1, "Lemon" if "qobuz" in text else "Perfect", reply=cmd))

    client = Client(script)
    catalog = Catalog(tidal={("Perfect", "Ed Sheeran"): track("Perfect", "Ed Sheeran")})
    async with Rig(tmp_path, client, catalog) as rig:
        rig.w._backup_available = lambda: False
        rig.w._alac_available = lambda: False
        await rig.ask("Ed Sheeran - Perfect (Lyrics)", "LatinHype")
        assert (await rig.run_next())["status"] == "done"
        await rig.ask("Lemon", "Kenshi Yonezu", media_id="SX_ViT4Ra7k")
        assert (await rig.run_next())["status"] == "done"
        assert client.sent[-1] == "/rip https://open.qobuz.com/track/127565291 #tgu"


@pytest.mark.parametrize("length, media_id, status", [
    (228, "SX_ViT4Ra7k", "done"),  # BitChord's own video: the length settles it
    (300, "SX_ViT4Ra7k", "failed"),
    (0, "SX_ViT4Ra7k", "failed"),  # nothing to compare but two names in different scripts
])
async def test_youtube_link_answer_in_another_script(tmp_path: Path, length, media_id, status):
    async def script(client, chat, cmd, text):
        if text.startswith("/altlinks"):
            answer = SimpleNamespace(
                id=cmd + 1, chat_id=chat, sender_id=chat, reply_to_msg_id=None, document=None, media=None,
                raw_text="Track: Suna No Onna\nArtist: Release\nDuration: 3m:49s\nPlatforms: Tidal",
                message="", buttons=None, entities=[SimpleNamespace(url="https://listen.tidal.com/track/63334657")],
            )
            await client.emit(answer)
        elif text.startswith("/rip"):
            await client.emit(upload(cmd + 1, "Suna No Onna", reply=cmd))

    async with Rig(tmp_path, Client(script)) as rig:
        rig.w._backup_available = rig.w._alac_available = lambda: False
        await rig.ask("砂の女", "鈴木茂", media_id=media_id, duration=length)
        assert (await rig.run_next())["status"] == status
        if status == "done":
            assert (await rig.ask("砂の女", "鈴木茂"))[0] == "already_archived"


async def test_youtube_link_answer_whose_update_got_lost(tmp_path: Path):
    async def script(client, chat, cmd, text):
        if text.startswith("/altlinks"):
            for n, title in ((1, "Lemon"), (2, "Another lookup")):
                client.history[(chat, cmd + n)] = SimpleNamespace(
                    id=cmd + n, chat_id=chat, sender_id=chat, reply_to_msg_id=None, document=None, media=None,
                    raw_text=f"Track: {title}\nArtist: Kenshi Yonezu\nPlatforms: Qobuz", message="", buttons=None,
                    entities=[SimpleNamespace(url="https://open.qobuz.com/track/127565291")],
                )
        elif text.startswith("/rip"):
            await client.emit(upload(cmd + 1, "Lemon", reply=cmd))

    async with Rig(tmp_path, Client(script)) as rig:
        rig.w._backup_available = rig.w._alac_available = lambda: False
        rig.w.LINK_LOOKUP_RECHECK = 0.05
        await rig.ask("Lemon", "Kenshi Yonezu", media_id="SX_ViT4Ra7k")
        assert (await rig.run_next())["status"] == "done"


async def test_youtube_link_answer_that_mixes_recordings(tmp_path: Path):
    links = ("https://listen.tidal.com/track/11", "https://open.qobuz.com/track/22", "https://music.apple.com/nl/album/_/3?i=33")

    async def script(client, chat, cmd, text):
        if text.startswith("/altlinks"):
            answer = SimpleNamespace(
                id=cmd + 1, chat_id=chat, sender_id=chat, reply_to_msg_id=None, document=None, media=None,
                raw_text="Track: Raspberry\nArtist: Release\nDuration: 5m:13s\nPlatforms: Tidal | Qobuz | Apple Music",
                message="", buttons=None, entities=[SimpleNamespace(url=u) for u in links],
            )
            await client.emit(answer)
        elif "/33" in text:
            await client.emit(upload(cmd + 1, "Raspberry", duration=313, chat=chat, reply=cmd, text="Quality: 16bit-44.1kHz ALAC"))

    client = Client(script)
    async with Rig(tmp_path, client) as rig:
        rig.w._backup_available = lambda: False
        rig.w._try_alac_search = lambda song: asyncio.sleep(0, False)
        rig.catalog.details = {
            "tidal": AlbumTrack("Raspberry", "", 400),
            "qobuz": AlbumTrack("Raspberry (Home Demo)", "", 311),
            "apple": AlbumTrack("Raspberry", "", 313),
        }
        await rig.ask("Raspberry", "Artist", media_id="dxxBbwCtR_s")
        job = await rig.run_next()
        assert job["status"] == "done", (job["error"], client.sent)
        assert not any("/11" in t or "/22" in t for t in client.sent)


async def test_old_database_is_migrated_in_place(tmp_path: Path):
    import aiosqlite

    async with aiosqlite.connect(tmp_path / "old.db") as conn:
        await conn.executescript(
            """
            CREATE TABLE queue_jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, query TEXT NOT NULL,
              title TEXT NOT NULL DEFAULT '', artists TEXT NOT NULL DEFAULT '', album TEXT NOT NULL DEFAULT '',
              duration INTEGER NOT NULL DEFAULT 0, dedupe_key TEXT NOT NULL, source TEXT NOT NULL DEFAULT 'webhook',
              status TEXT NOT NULL DEFAULT 'pending', bot_used TEXT NOT NULL DEFAULT '', attempts INTEGER NOT NULL DEFAULT 0,
              error TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
            INSERT INTO queue_jobs(kind, query, dedupe_key, source, created_at, updated_at) VALUES
              ('song', 'bulk', 'a', 'playlist_webui', '', ''), ('song', 'live', 'b', 'webhook', '', ''),
              ('tidal_url', 'old upgrade', 'c', 'upgrade', '', '');
            """
        )
        await conn.commit()
    db = Database(tmp_path / "old.db")
    await db.init()
    try:
        assert [(await db.claim_next_job())["query"] for _ in range(2)] == ["live", "bulk"]
        assert await db.claim_next_job() is None
    finally:
        await db.close()
    again = Database(tmp_path / "old.db")
    await again.init()
    await again.close()
