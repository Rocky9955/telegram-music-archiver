"""Songs of an album: copied ten at a time, with the quality of the file and the name they were asked for by."""
import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from config import ConfigManager
from db import Database
from harvester import Harvester, LogBuffer, asked_song
from parser import listed_qualities, parse_caption_quality, read_flac_quality

BOT, ARCHIVE = 333, -1009
HEADER = (
    "Playlist: Night\nQuality: 24bit-96kHz FLAC | 24bit-44.1kHz FLAC | 16bit-44.1kHz FLAC\nTotal Tracks: 12 [Tracklist]\n"
    "File Size: 1GB\nPlatform: Qobuz\n\nNote:\n• Track no. 3 is Non Streamable"
)


def flac_head(bits, rate, seconds=200):
    numbers = rate << 44 | 1 << 41 | (bits - 1) << 36 | rate * seconds
    return b"fLaC\x00\x00\x00\x22" + bytes(10) + numbers.to_bytes(8, "big") + bytes(16)


class Client:
    def __init__(self):
        self.albums, self.singles, self.forwards, self.deleted, self.fetched = [], [], [], [], []
        self.stored, self.next_id, self.refuse, self.heads = {}, 1000, 0, True

    async def get_entity(self, handle):
        return SimpleNamespace(id={"@my_backup_bot": 111, "@my_apple_bot": 222, "@my_lossless_bot": BOT}[handle])

    def add_event_handler(self, *a, **k):
        pass

    remove_event_handler = add_event_handler

    def _new(self):
        self.next_id += 1
        return SimpleNamespace(id=self.next_id)

    async def forward_messages(self, target, ids, from_peer=None, drop_author=True):
        self.forwards.append(ids)
        return [self._new() for _ in ids] if isinstance(ids, list) else self._new()

    async def send_file(self, target, file=None, caption="", **_):
        if isinstance(file, list):
            self.albums.append((file, caption))
            if self.refuse:
                self.refuse -= 1
                raise RuntimeError("refused")
            return [self._new() for _ in file]
        self.singles.append((file, caption))
        return self._new()

    async def get_messages(self, chat, ids=None, limit=None):
        if ids is None:
            return []
        self.fetched.append(ids)
        return [self.stored.get(i) for i in ids] if isinstance(ids, list) else self.stored.get(ids)

    def iter_download(self, document, request_size=0, limit=0):
        assert (request_size, limit) == (4096, 1)

        async def chunks():
            if not self.heads:
                raise RuntimeError("no answer")
            yield memoryview(document.head)

        return chunks()

    async def delete_messages(self, peer, ids):
        self.deleted.append(ids)


def upload(client, number, title, artist="X", bits=16, rate=44100, duration=200, caption="", msg_id=0):
    doc = SimpleNamespace(
        mime_type="audio/x-flac", size=20_000_000, head=flac_head(bits, rate),
        attributes=[SimpleNamespace(file_name=f"{number:03d}. {title}.flac"),
                    SimpleNamespace(title=title, performer=artist, duration=duration)],
    )
    message = SimpleNamespace(
        id=msg_id or 100 + number, chat_id=BOT, sender_id=BOT, reply_to_msg_id=50, document=doc, media=f"media-{number}",
        raw_text=caption, entities=[],
    )
    client.stored[message.id] = message
    return message


def header(text=HEADER):
    return SimpleNamespace(id=60, chat_id=BOT, sender_id=BOT, reply_to_msg_id=50, document=None, media=None, raw_text=text, entities=[])


def with_harvester(tmp_path: Path, test):
    async def run():
        cfg = ConfigManager(tmp_path)
        cfg.update(download_group_1_id=-1001, download_group_2_id=-1002, archive_channel_id=ARCHIVE)
        db = Database(cfg.db_path)
        await db.init()
        client = Client()
        harvester = Harvester(cfg, db, LogBuffer(), asyncio.Event())
        harvester._archive_pace_interval = 0.0
        await harvester.attach(client)
        try:
            await test(harvester, db, client)
        finally:
            await db.close()

    asyncio.run(run())


async def tracks(db):
    return {r["title"]: dict(r) for r in await db.conn.fetch("SELECT * FROM tracks ORDER BY id")}


def test_what_a_header_and_a_file_say():
    assert [(q.bit_depth, q.sample_rate) for q in listed_qualities(HEADER)] == [(24, 96), (24, 44.1), (16, 44.1)]
    assert listed_qualities("Quality: 24bit-96kHz FLAC") == [] and listed_qualities("") == []
    least = parse_caption_quality(HEADER)
    assert (least.format, least.bit_depth, least.sample_rate) == ("flac", 16, 44.1)
    atmos = parse_caption_quality("Quality: ATMOS EAC3-JOC | 24bit-48kHz FLAC")
    assert (atmos.format, atmos.bit_depth, atmos.sample_rate) == ("flac", 24, 48)
    alac = parse_caption_quality("Quality: 24bit-96kHz ALAC | 24bit-48kHz ALAC")
    assert (alac.format, alac.sample_rate) == ("alac", 96)
    for bits, rate in ((16, 44100), (24, 44100), (24, 48000), (24, 192000)):
        assert read_flac_quality(flac_head(bits, rate)) == (bits, rate / 1000)
    assert read_flac_quality(b"ID3") is None and read_flac_quality(bytes(64)) is None


def test_playlist_is_copied_ten_at_a_time(tmp_path):
    async def test(harvester, db, client):
        songs = [{"title": f"Song {n}", "artists": "X", "duration": 201} for n in range(1, 13)]
        songs[1] = {"title": "Message In A Bottle", "artists": "The Police", "duration": 201}
        harvester.expect_songs(BOT, 50, songs)
        await harvester.ingest(header())
        for n in range(1, 13):
            if n == 2:
                message = upload(client, n, "孤独のメッセージ (2003リマスター)", "ポリス, The Police", 24, 96000)
            else:
                message = upload(client, n, f"Song {n}", "X", *((24, 44100) if n % 2 else (16, 44100)))
            assert await harvester.ingest(message) == ("staged", "")
        await harvester.drain_copies()
        assert [len(files) for files, _ in client.albums] == [10, 2] and not client.singles and not client.forwards
        files, captions = client.albums[0]
        assert files[:2] == ["media-1", "media-2"]
        assert captions[0] == "Track: Song 1\nQuality: 24bit-44.1kHz FLAC\nPlatform: Qobuz"
        assert captions[1] == "Track: Message In A Bottle\nQuality: 24bit-96kHz FLAC\nPlatform: Qobuz"
        found = await tracks(db)
        assert len(found) == 12
        assert [(found[f"Song {n}"]["bit_depth"], found[f"Song {n}"]["sample_rate"]) for n in (3, 4)] == [(24, 44.1), (16, 44.1)]
        assert found["Song 1"]["archive_msg_id"] == 1001 and found["Song 12"]["archive_msg_id"] == 1012
        song = found["Message In A Bottle"]
        assert song["artist"] == "The Police" and song["bit_depth"] == 24
        for title, artist in (("Message In A Bottle", "The Police"), ("孤独のメッセージ (2003リマスター)", "ポリス")):
            assert (await db.find_archived(title, artist, 200))["id"] == song["id"]
        assert (await db.copy_counts()) == {"pending": 0, "failed": 0}

    with_harvester(tmp_path, test)


def test_a_song_someone_waits_for_goes_first_and_alone(tmp_path):
    async def test(harvester, db, client):
        await harvester.ingest(header())
        for n in range(1, 4):
            await harvester.ingest(upload(client, n, f"Song {n}"))
        live = upload(client, 90, "Live One", caption="Quality: 16bit-44.1kHz FLAC", msg_id=700)
        await harvester.ingest(live, job={"id": 5, "priority": 0})
        await harvester.drain_copies()
        assert client.forwards == [700] and len(client.albums) == 1 and len(client.albums[0][0]) == 3
        assert (await tracks(db))["Live One"]["archive_msg_id"] == 1001

    with_harvester(tmp_path, test)


def test_refused_batch_is_copied_one_by_one_with_fresh_files(tmp_path):
    async def test(harvester, db, client):
        client.refuse = 1
        await harvester.ingest(header())
        for n in range(1, 4):
            await harvester.ingest(upload(client, n, f"Song {n}"))
        await harvester.drain_copies()
        assert [f for f, _ in client.singles] == ["media-1", "media-2", "media-3"] and client.fetched == [101, 102, 103]
        assert len(await tracks(db)) == 3

    with_harvester(tmp_path, test)


def test_files_of_an_earlier_run_are_fetched_together(tmp_path):
    async def test(harvester, db, client):
        await harvester.ingest(header())
        for n in range(1, 4):
            await harvester.ingest(upload(client, n, f"Song {n}"))
        harvester._live_messages.clear()
        await harvester.drain_copies()
        assert client.fetched == [[101, 102, 103]] and len(client.albums) == 1 and not client.singles

    with_harvester(tmp_path, test)


def test_better_copy_is_only_replaced_by_a_really_better_file(tmp_path):
    async def test(harvester, db, client):
        await harvester.ingest(upload(client, 1, "Sapphire", caption="Quality: 24bit-48kHz FLAC", msg_id=500))
        await harvester.drain_copies()
        await harvester.ingest(header())
        await harvester.ingest(upload(client, 1, "Sapphire", bits=24, rate=44100))
        client.heads = False  # the file can't be read, so it counts as the least of the list
        await harvester.ingest(upload(client, 2, "Sapphire", bits=24, rate=96000))
        await harvester.drain_copies()
        assert not client.deleted and (await tracks(db))["Sapphire"]["sample_rate"] == 48
        client.heads = True
        await harvester.ingest(upload(client, 3, "Sapphire", bits=24, rate=96000))
        await harvester.drain_copies()
        assert client.deleted == [1001] and (await tracks(db))["Sapphire"]["sample_rate"] == 96

    with_harvester(tmp_path, test)


@pytest.mark.parametrize("file_name, title, tag, duration, asked, match", [
    ("032. a.flac", "孤独のメッセージ", "", 290, "Message In A Bottle", False),  # there is no song 32
    ("001. a.flac", "孤独のメッセージ", "", 290, "Message In A Bottle", True),
    ("001. a.flac", "孤独のメッセージ", "", 320, "Message In A Bottle", False),
    ("001. a.flac", "孤独のメッセージ", "live", 290, "Message In A Bottle", False),
    ("01. a.flac", "Sapphire", "", 290, "Sapphire (Preview)", True),
    ("1. a.flac", "恋風", "", 290, "恋風 - Koikaze", True),
    ("001. a.flac", "Kuch Kuch Hota Hai (Dancehall Mix)", "", 290, "Kuch Kuch Hota Hai", False),
    ("001. a.flac", "Another Song", "", 290, "Message In A Bottle", False),
    ("001_ハングリー・アイズ_From_Dirty.flac", "ハングリー・アイズ (From \"Dirty Dancing\" Soundtrack)", "", 290, "Hungry Eyes (From \"Dirty Dancing\" Soundtrack)", True),
    ("a.flac", "Sapphire", "", 290, "Sapphire", False),
])
def test_which_song_a_file_is(file_name, title, tag, duration, asked, match):
    track = SimpleNamespace(file_name=file_name, title=title, version_tag=tag, duration=duration)
    assert (asked_song(track, [{"title": asked, "artists": "X", "duration": 291}]) is not None) == match
