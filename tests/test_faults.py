"""Bots that fail, a Telegram connection that drops, and links or names that lead nowhere."""
from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from main import build_app
from parser import artists_match, clean_text, parse_request_text, pick_best_backup_result, without_guest
from playlist_importer import PlaylistImporter, PlaylistResult
from song_names import SongName, is_same_song
from test_reliability import ALAC, Catalog, Client, Rig, flood, say, track, upload
from url_resolver import AlbumTrack


def deliver(title="Song"):
    async def script(client, chat, cmd, text):
        if text.startswith(("/rip", "/amdl")):
            quality = "ALAC" if chat == ALAC else "FLAC"
            await client.emit(upload(cmd + 1, title, chat=chat, reply=cmd, text=f"Quality: 24bit-48kHz {quality}"))
        else:
            await say(client, chat, cmd + 1, "❌ No results found", cmd)
    return script


async def run_job(rig, lane="lossless_1"):
    """Like the real loop: a crash must not lose the job either."""
    job = await rig.db.claim_next_job()
    await rig.w._run_job_task(job, lane)
    await rig.settle()
    return await rig.db.get_job(job["id"])


# ── Wrong songs ───────────────────────────────────────────────────────────────

def test_bot_results_need_a_real_match_even_without_an_artist():
    def pick(title, *rows):
        return pick_best_backup_result([[r] for r in rows], title, "", 0, min_score=83.0)

    assert pick("One Direction - Nando's song", "1. Direction — Super Nike Nando") is None
    assert pick("One Direction - I'm Yours", "1. I'm Yours — Jason Mraz") is None
    assert pick("Blinding Lights", "1. Blinded — X", "2. Blinding Lights — The Weeknd")[0] == 1
    assert pick("bohemian rhapsody queen", "1. Bohemian Rhapsody — Queen")[0] == 0


def test_similar_names_are_not_the_same_song_or_artist():
    assert not artists_match("One Dayline", "One Direction")
    assert artists_match("Yonezu Kenshi", "Kenshi Yonezu")
    found = SongName("FourFiveSeconds", "Rihanna", 189, "", "", "")
    assert not is_same_song(found, "One Direction - FourFiveSeconds (Lyrics)", "")
    assert is_same_song(found, "FourFiveSeconds", "")


@pytest.mark.asyncio
async def test_title_without_artist_field_is_read_from_both_sides(tmp_path: Path):
    client = Client(deliver("Vas Happenin"))
    catalog = Catalog(tidal={("Vas Happenin", "One Direction"): track("Vas Happenin", "One Direction")})
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("\ufeffVas Happenin - One Direction (LYRICS)", "")
        assert (await run_job(rig))["status"] == "done"
        assert all(artist for _, _, artist in catalog.asked)


@pytest.mark.asyncio
async def test_guest_without_brackets_is_not_part_of_the_title(tmp_path: Path):
    assert [without_guest(t) for t in ("Song ft. A & B (Remix)", "Left Feat", "Ft. Worth Blues", "A Feat of Clay")] == [
        "Song (Remix)", "Left Feat", "Ft. Worth Blues", "A Feat of Clay",
    ]
    catalog = Catalog(tidal={("Despacito", "Luis Fonsi"): track("Despacito", "Luis Fonsi")})
    async with Rig(tmp_path, Client(deliver("Despacito")), catalog) as rig:
        await rig.ask("Luis Fonsi - Despacito ft. Daddy Yankee", "LuisFonsiVEVO")
        assert (await run_job(rig))["status"] == "done"


# ── Links ─────────────────────────────────────────────────────────────────────

def test_links_are_never_searched_as_text():
    kinds = lambda text: [r.kind for r in parse_request_text(text)]
    assert kinds("https://open.spotify.com/track/4cOdK2wGLETKBW3PvgPWqT") == ["shared_link"]
    assert kinds("https://youtu.be/9bZkp7q19f0 https://www.youtube.com/shorts/9bZkp7q19f0") == ["shared_link"] * 2
    assert kinds("https://example.com/song/5") == ["unsupported"]
    song = parse_request_text("Lemon - Kenshi Yonezu https://example.com/x")
    assert [(r.kind, r.title, r.artists) for r in song] == [("song", "Lemon", "Kenshi Yonezu")]


@pytest.mark.asyncio
async def test_shared_links_are_named_before_they_are_queued(tmp_path: Path):
    entity = {"name": "Lemon", "artists": [{"name": "Kenshi Yonezu"}], "duration": 255000}
    page = json.dumps({"props": {"pageProps": {"state": {"data": {"entity": entity}}}}})

    def fetch(method, url, headers, body, timeout):
        if "oembed" in url:
            return 200, {}, json.dumps({"title": "PSY - GANGNAM STYLE M/V", "author_name": "officialpsy"}).encode()
        if "4cOd" in url:
            return 200, {}, f'<script id="__NEXT_DATA__" type="application/json">{page}</script>'.encode()
        return 200, {}, b"<html>not found</html>"

    async with Rig(tmp_path, Client()) as rig:
        rig.h._playlist_importer = PlaylistImporter(http_fetch=fetch)
        links = "https://open.spotify.com/track/4cOd https://open.spotify.com/track/gone https://youtu.be/9bZkp7q19f0"
        assert [s for s, _ in await rig.h.process_request_text(links)] == ["queued", "error", "queued"]
        jobs = {j["title"]: j for j in await rig.db.list_queue()}
        assert (jobs["Lemon"]["artists"], jobs["Lemon"]["duration"]) == ("Kenshi Yonezu", 255)
        assert next(j for t, j in jobs.items() if "GANGNAM" in t)["media_id"] == "9bZkp7q19f0"


@pytest.mark.asyncio
async def test_failed_link_is_found_in_another_store(tmp_path: Path):
    async def script(client, chat, cmd, text):
        if chat == ALAC:
            return await say(client, chat, cmd + 1, "❌ Not available in the configured account region", cmd)
        await deliver()(client, chat, cmd, text)

    catalog = Catalog(tidal={"Song": track("Song")})
    catalog.details["apple"] = AlbumTrack("Song", "Artist", 200)
    client = Client(script)
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.db.enqueue_job("apple_url", "https://music.apple.com/us/song/x/55", source="web_ui")
        done = await run_job(rig)
        assert (done["status"], done["title"]) == ("done", "Song")
        assert [t.split()[0] for t in client.sent] == ["/amdl", "/song", "/rip"]


@pytest.mark.asyncio
async def test_name_from_a_youtube_link_is_searched_when_no_store_link_came(tmp_path: Path):
    async def script(client, chat, cmd, text):
        if text.startswith("/altlinks"):
            answer = "🎵 Track: Gangnam Style\n👤 Artist: Psy\n⏱️ Duration: 4m:13s\n🔗 Platforms: YouTube"
            return await say(client, chat, cmd + 1, answer, cmd)
        await deliver("Gangnam Style")(client, chat, cmd, text)

    class ByLength(Catalog):
        async def resolve_tidal(self, title, artists="", duration=0):
            # Like the real store search: the album version is 34 seconds shorter than the video.
            return None if duration else await super().resolve_tidal(title, artists)

    catalog = ByLength(tidal={("Gangnam Style", "Psy"): track("Gangnam Style", "Psy", duration=219)})
    async with Rig(tmp_path, Client(script), catalog) as rig:
        rig.w._backup_available = lambda: False
        await rig.ask("fancam upload", "someone", media_id="9bZkp7q19f0", duration=253)
        assert (await run_job(rig))["status"] == "done"
        assert await rig.titles() == ["Gangnam Style"]


@pytest.mark.asyncio
async def test_empty_playlist_is_an_error(tmp_path: Path):
    class Empty:
        async def extract(self, url):
            return PlaylistResult("spotify", url, "Mix", [], 0)

    async with Rig(tmp_path, Client()) as rig:
        rig.h._playlist_importer = Empty()
        with pytest.raises(ValueError, match="private"):
            await rig.h.import_playlist_url("https://open.spotify.com/playlist/x")


# ── Telegram and the bots in trouble ──────────────────────────────────────────

@pytest.mark.asyncio
@pytest.mark.parametrize("problem", [ConnectionError("disconnected"), flood(5000), ValueError("Request was unsuccessful 5 time(s)")])
async def test_unreachable_telegram_does_not_fail_songs(tmp_path: Path, problem):
    client = Client(deliver())
    async with Rig(tmp_path, client, Catalog(tidal={"Song": track("Song")})) as rig:
        real = client.send_message

        async def broken(chat, text):
            raise problem

        client.send_message = broken
        await rig.ask("Song")
        assert (await run_job(rig))["status"] == "pending"
        assert rig.w._url_owner == {}
        assert rig.w._telegram_ready() is (getattr(problem, "seconds", 0) == 0)
        client.send_message = real
        rig.w._send_blocked_until = 0.0
        await rig.db.conn.execute("UPDATE queue_jobs SET next_try_at=''")
        assert (await run_job(rig))["status"] == "done"


@pytest.mark.asyncio
async def test_offline_bot_is_left_early_and_the_other_one_takes_over(tmp_path: Path):
    async def script(client, chat, cmd, text):
        if chat == ALAC:
            await deliver()(client, chat, cmd, text)

    async with Rig(tmp_path, Client(script), Catalog(tidal={"Song": track("Song")}, apple={"Song": track("Song", platform="apple")})) as rig:
        rig.cfg.update(download_timeout=60)
        rig.w.REACTION_SECONDS = 0.1
        await rig.ask("Song")
        started = time.monotonic()
        assert (await run_job(rig))["status"] == "done"
        assert time.monotonic() - started < 5


@pytest.mark.asyncio
async def test_missed_answer_is_read_from_the_chat(tmp_path: Path):
    async def script(client, chat, cmd, text):
        msg = upload(cmd + 1, "Song", reply=cmd)
        client.history[(chat, msg.id)] = msg  # delivered, but Telegram never told us

    async with Rig(tmp_path, Client(script), Catalog(tidal={"Song": track("Song")})) as rig:
        rig.cfg.update(download_timeout=60)
        rig.w.REACTION_SECONDS = 0.1
        await rig.ask("Song")
        assert (await asyncio.wait_for(run_job(rig), 5))["status"] == "done"


@pytest.mark.asyncio
async def test_failing_bot_goes_to_the_back_of_the_line(tmp_path: Path):
    names = [f"Song {i}" for i in range(5)]

    async def script(client, chat, cmd, text):
        if chat == ALAC:
            return await say(client, chat, cmd + 1, "❌ Downloader Error: Error detected, exiting...", cmd)
        await deliver(names[int(text.split("/")[-1].split()[0])])(client, chat, cmd, text)

    client = Client(script)
    catalog = Catalog(
        tidal={s: track(s, n=i) for i, s in enumerate(names)},
        apple={s: track(s, n=i, platform="apple") for i, s in enumerate(names)},
    )
    async with Rig(tmp_path, client, catalog) as rig:
        for name in names:
            await rig.ask(name)
            assert (await run_job(rig, "apple_1"))["status"] == "done"
        assert sum(t.startswith("/amdl") for t in client.sent) == rig.w.TROUBLE_LIMIT
        assert all(rig.w._pick_song_lane().startswith("lossless") for _ in range(6))


@pytest.mark.asyncio
async def test_two_songs_never_wait_for_each_other(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        _, a = await rig.ask("A")
        _, b = await rig.ask("B")
        rig.w._url_owner.update({"tidal": a, "apple": b})
        await rig.w._wait_for(await rig.db.get_job(a), b, "the same song")
        assert rig.w._url_owner == {"apple": b}


# ── The web side ──────────────────────────────────────────────────────────────

def test_broken_requests_get_a_clear_answer(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app, raise_server_exceptions=False) as client:
        cfg = app.state.runtime.config_mgr
        assert client.post("/api/auth/setup-password", content=b"{bad").status_code == 400
        assert client.post("/api/auth/setup-password", json={"password": "sample-pass"}).status_code == 200
        hook = {"X-Webhook-Token": cfg.config.webhook_token, "Content-Type": "application/json"}
        for body in (b'{"title":"\\ud800x"}', b'{"title":"b","duration":1e400}', b'{"title":"c","duration":"NaN"}'):
            assert client.post("/missing", headers=hook, content=body).status_code == 202
        assert client.post("/missing", headers=hook, content=b'{"title":"' + b"x" * 2_000_000 + b'"}').status_code == 413
        for path in ("/api/library?offset=" + "9" * 30, "/api/library?q=%ED%A0%80"):
            assert client.get(path).status_code < 500
        assert client.post("/api/queue/" + "9" * 30 + "/cancel").status_code < 500
        assert client.get("/openapi.json").status_code == 404
        client.post("/api/setup/save", json={"step_timeout": -1, "download_timeout": "abc", "tidal_country": ["x"]})
        assert (cfg.config.step_timeout, cfg.config.download_timeout, cfg.config.tidal_country) == (5, 180, "US")


def test_password_guessing_is_slowed_down(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        client.post("/api/auth/setup-password", json={"password": "sample-pass"})
        guess = lambda ip, word: client.post(
            "/api/auth/login", json={"password": word}, headers={"X-Forwarded-For": ip}
        ).status_code
        assert [guess("1.1.1.1", "wrong") for _ in range(10)] == [401] * 8 + [429] * 2
        assert guess("2.2.2.2", "sample-pass") == 200


def test_names_from_outside_are_cleaned():
    assert clean_text("\ufeff One\n Direction\x00 ") == "One Direction"
    assert clean_text({"a": 1}) == "" and len(clean_text("x" * 9999)) == 300
    assert clean_text("می‌خواهم") == "می‌خواهم"  # this joiner belongs to the word


@pytest.mark.asyncio
async def test_copies_wait_while_telegram_is_away(tmp_path: Path):
    client = Client()
    async with Rig(tmp_path, client) as rig:
        rig.h.COPY_RETRY_DELAYS = ()
        client.copy_errors = [ConnectionError("disconnected")]

        async def no_file(*args, **kwargs):
            raise ConnectionError("disconnected")

        client.send_file = no_file
        await rig.h.ingest(upload(5, "Song"))
        await rig.settle()
        assert await rig.db.copy_counts() == {"pending": 1, "failed": 0}


@pytest.mark.asyncio
async def test_other_names_are_remembered_without_a_bitchord_id(tmp_path: Path):
    client = Client(deliver("Through the Night"))
    catalog = Catalog(tidal={"밤편지": track("Through the Night", "IU")})
    async with Rig(tmp_path, client, catalog) as rig:
        await rig.ask("밤편지", "아이유", source="playlist_webui")
        assert (await run_job(rig))["status"] == "done"
        assert (await rig.db.list_tracks("밤편지"))[1] == 1
        assert (await rig.ask("밤편지", "아이유", source="playlist_webui"))[0] == "already_archived"


def test_error_reasons_get_through_the_proxy(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        client.post("/api/auth/setup-password", json={"password": "sample-pass"})
        answer = client.post("/api/setup/telegram/reconnect")
        assert (answer.status_code, bool(answer.json()["detail"])) == (400, True)


def test_log_page_survives_broken_text():
    from harvester import LogBuffer

    logs = LogBuffer()
    logs.info("queue", "half an emoji \ud83d")
    json.dumps(logs.recent(), ensure_ascii=False).encode("utf-8")


@pytest.mark.asyncio
@pytest.mark.parametrize("reason, lanes", [("Error detected, exiting", 9), ("timeout: the bot isn't answering", 4)])
async def test_lanes_of_a_failing_bot_only_help_out_when_it_answers(tmp_path: Path, reason, lanes):
    async with Rig(tmp_path, Client()) as rig:
        started = []
        rig.w._spawn_job = lambda job, lane: (started.append(lane), rig.w._lane_tasks.update({lane: asyncio.Future()}))
        for _ in range(rig.w.TROUBLE_LIMIT):
            rig.w._note_result("alac", reason)
        for i in range(12):
            await rig.ask(f"Song {i}")
        while await rig.w._dispatch_one():
            pass
        assert len(started) == lanes
        assert all(lane.startswith("lossless") for lane in started[:4])  # the healthy bot goes first


@pytest.mark.asyncio
async def test_sixth_live_song_uses_the_other_bot_even_while_the_cpu_is_busy(tmp_path: Path):
    async with Rig(tmp_path, Client()) as rig:
        started = []
        rig.w._spawn_job = lambda job, lane: (started.append(lane), rig.w._lane_tasks.update({lane: asyncio.Future()}))
        rig.w.is_busy = lambda: True
        for i in range(6):
            await rig.ask(f"Live {i}", source="webhook")
        await rig.ask("Later")
        while await rig.w._dispatch_one():
            pass
        assert sorted(started) == ["apple_1", *(f"lossless_{i}" for i in range(1, 6))]
