from __future__ import annotations

import json
from pathlib import Path

import pytest

from config import ConfigManager
from harvester import LogBuffer
from health import HealthMonitor
from song_names import SongName, is_same_song, parse_results
from test_reliability import Catalog, Client, Rig, say, track, upload
from url_resolver import TrackUrlResolver, score_api_track_candidate


@pytest.mark.parametrize(
    "title, artist, found_title, found_artist, seconds, home",
    [
        ("आओगे जब तुम", "उस्ताद राशिद खान", 'Aaoge Jab Tum (From "Jab We Met")', "Ustad Rashid Khan", 356, ()),
        ("نسم علينا الهوا", "فيروز", "Nassam Alaynal Hawa", "Fairouz", 245, ()),
        ("Группа крови", "Кино", "Gruppa krovi", "Kino", 285, ()),
        ("Lần cuối", "Ngọt", "LẦN CUỐI (đi bên em xót xa người ơi)", "Ngọt", 223, ()),
        ("殺死那個石家莊人", "萬能青年旅店", "杀死那个石家庄人", "万能青年旅店", 345, ()),
    ],
)
def test_same_song_in_another_script(title, artist, found_title, found_artist, seconds, home):
    assert is_same_song(SongName(found_title, found_artist, seconds), title, artist, home)


@pytest.mark.parametrize(
    "title, artist, found_title, found_artist, seconds, home",
    [
        ("ממעמקים", "הפרויקט של עידן רייכל", "Ain Li Terutzim (Without Excuses)", "Idan Raichel", 197, ()),
        ("旅行的意義", "陳綺貞", "旅行中忘记 - Lost in Traveling", "TIA RAY", 235, ()),
        ("Lovefool (Live)", "Vulfpeck", "Simply Beautiful (Live at Madison Square Garden)", "Vulfpeck", 419, ()),
        ("都会", "大貫妙子", "Monochrome & Colours", "Taeko Onuki", 252, (310,)),
        ("都会", "大貫妙子", "Tokai", "Taeko Ohnuki", 311, ()),  # nothing confirms it
        ("都会", "大貫妙子", "Tokai", "DJ Somebody", 311, (310,)),  # same length, unknown artist
        ("風の谷のナウシカ", "安田成美", "風の谷のナウシカ - Nausicaa of the valley of the wind", "Shiori Tamai", 235, ()),
        ("בואי", "עידן רייכל", "בואי", "Roni Meller", 140, ()),
        ("Искала", "Земфира", "Хочешь", "Земфира", 200, ()),
        ("Song", "Artist", "Song (Live)", "Artist", 200, ()),
    ],
)
def test_other_songs_are_refused(title, artist, found_title, found_artist, seconds, home):
    assert not is_same_song(SongName(found_title, found_artist, seconds), title, artist, home)


def test_artist_id_confirms_another_spelling():
    found = SongName("ろっかばいまいべいびい - Rock By My Baby", "Haruomi Hosono", 200, "v", "", "UC1")
    assert is_same_song(found, "ろっかばいまいべいびい", "細野晴臣", artist_id="UC1")
    assert not is_same_song(found, "ろっかばいまいべいびい", "細野晴臣", artist_id="UC2")
    tokai = SongName("Tokai", "Taeko Ohnuki", 311, "v", "", "UC4")
    assert is_same_song(tokai, "都会", "大貫妙子", (310,), artist_id="UC4")
    assert not is_same_song(tokai, "都会", "大貫妙子", (), artist_id="UC4")
    other = SongName("Boy Friend", "Hi-Fi Set", 200, "v", "", "UC3")
    assert not is_same_song(other, "スカイレストラン", "ハイ・ファイ・セット", artist_id="UC3")


def test_own_recording_ranks_above_a_remake_with_a_guest():
    own = score_api_track_candidate("Construção", "Chico Buarque", 0, "Construção", "Chico Buarque", is_lossless_tagged=True)
    remake = score_api_track_candidate(
        "Construção", "Chico Buarque, Fernanda Montenegro", 0, "Construção", "Chico Buarque", is_hires_tagged=True
    )
    assert own > remake >= 83
    asked = score_api_track_candidate("Song (feat. Bert)", "Anna, Bert", 0, "Song (feat. Bert)", "Anna")
    assert asked >= 95


def _answer(*rows):
    def column(text):
        return {"musicResponsiveListItemFlexColumnRenderer": {"text": {"runs": [{"text": text}]}}}

    return {
        "contents": [
            {
                "musicResponsiveListItemRenderer": {
                    "flexColumns": [column(title), column(info)],
                    "playlistItemData": {"videoId": video},
                }
            }
            for title, info, video in rows
        ]
    }


def test_reading_search_results():
    data = _answer(("Tokai", "Taeko Ohnuki • SUNSHOWER • 5:11", "_GIi1ZpYtuY"), ("Long", "X • 1:02:03", "b"))
    assert parse_results(data)[0] == SongName("Tokai", "Taeko Ohnuki", 311, "_GIi1ZpYtuY", "SUNSHOWER")
    assert parse_results(data)[1].duration == 3723


@pytest.mark.asyncio
async def test_bitchords_own_video_needs_no_further_proof(tmp_path: Path):
    body = json.dumps(_answer(("Other", "B • 3:00", "x"), ("Tokai", "Taeko Ohnuki • SUNSHOWER • 5:11", "_GIi1ZpYtuY")))
    resolver = TrackUrlResolver(ConfigManager(tmp_path), LogBuffer(), http_fetch=lambda *a: (200, {}, body.encode()))
    assert await resolver.find_song_name("都会", "大貫妙子") is None
    assert (await resolver.find_song_name("都会", "大貫妙子", 0, "_GIi1ZpYtuY")).title == "Tokai"


@pytest.mark.asyncio
async def test_unknown_name_is_learned_and_the_stores_are_asked_again(tmp_path: Path):
    client = Client(lambda c, chat, cmd, text: c.emit(upload(cmd + 1, "Aaoge Jab Tum", "Ustad Rashid Khan", 356, reply=cmd)))
    catalog = Catalog(tidal={("Aaoge Jab Tum", "Ustad Rashid Khan"): track("Aaoge Jab Tum", "Ustad Rashid Khan", duration=356)})

    async def find_song_name(title, artists="", duration=0, video_id=""):
        return SongName('Aaoge Jab Tum (From "Jab We Met")', "Ustad Rashid Khan", 356, "7hl-XO8ezLY")

    catalog.find_song_name = find_song_name
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("आओगे जब तुम", "उस्ताद राशिद खान", media_id="vid00000001")
        assert (await rig.run_next())["status"] == "done"
        # Both the name BitChord used and the learned one now find the archived track.
        assert (await rig.ask("आओगे जब तुम", "उस्ताद राशिद खान", media_id="vid00000002"))[0] == "already_archived"


@pytest.mark.asyncio
async def test_bots_are_asked_for_the_name_typed_by_hand(tmp_path: Path):
    client = Client(lambda c, chat, cmd, text: say(c, chat, cmd + 1, "❌ No results found", cmd))
    catalog = Catalog()

    async def find_song_name(title, artists="", duration=0, video_id=""):
        return SongName("過ぎゆく日と君へ - To the passing day (feat. nayuta)", "Aiobahn", 261, video_id)

    def searches():
        found = [t.split(" ", 1)[1] for t in client.sent if t.startswith(("/search", "/song"))]
        client.sent.clear()
        return found

    catalog.find_song_name = find_song_name
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("過ぎゆく日と君へ - To the passing day (feat. nayuta)", "Aiobahn", media_id="vid00000001")
        job = await rig.run_next()
        assert job["status"] == "failed"
        # A bilingual title is never searched whole, and the half the bots know best goes first.
        both = ["To the passing day (feat. nayuta) Aiobahn", "過ぎゆく日と君へ Aiobahn"]
        assert searches() == both * 2

        await rig.db.edit_and_retry_job(job["id"], title="Passing Day", artists="Aiobahn")
        assert (await rig.run_next())["status"] == "failed"
        assert searches() == ["Passing Day Aiobahn", *both] * 2


@pytest.mark.asyncio
async def test_background_work_waits_while_the_cpu_is_busy(tmp_path: Path):
    client = Client(lambda c, chat, cmd, text: say(c, chat, cmd + 1, "❌ No results found", cmd))
    async with Rig(tmp_path, client) as rig:
        rig.w.is_busy = lambda: True
        await rig.ask("Bulk", source="playlist_webui")
        assert await rig.w._dispatch_one() is False
        await rig.ask("Live", source="webhook")
        assert await rig.w._dispatch_one() is True  # someone is listening, so it doesn't wait


def test_cpu_average(tmp_path: Path, monkeypatch):
    clock = {"wall": 100.0, "cpu": 1.0}
    monkeypatch.setattr("health.time.monotonic", lambda: clock["wall"])
    monkeypatch.setattr("health.time.process_time", lambda: clock["cpu"])
    health = HealthMonitor(tmp_path, LogBuffer())
    for _ in range(40):
        clock["wall"] += 1.0
        clock["cpu"] += 0.2
        health.cpu_percent()
    assert 19 < health.cpu_percent() < 21 and health.is_busy()
    for _ in range(40):
        clock["wall"] += 1.0
        health.cpu_percent()
    assert health.cpu_percent() < 1 and not health.is_busy()
