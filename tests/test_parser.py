from __future__ import annotations

import pytest

from parser import (
    classify_url,
    evaluate_bot_audio,
    extract_version_tag,
    find_tg_unzip_button,
    find_tidal_button,
    find_tracks_tab_button,
    is_bot_error_text,
    normalize_title,
    parse_caption_metadata,
    parse_caption_quality,
    parse_request_text,
    pick_best_alac_result,
    pick_best_backup_result,
    pick_best_flac_button,
    tracks_match_for_dedupe,
)


def test_backup_nfkc_caption_line_wrap():
    caption = (
        "𝙎𝙊𝙉𝙂 ➺ odoriko\n"
        "𝘼𝙍𝙏𝙄𝙎𝙏 ➺ Vaundy\n"
        "𝘼𝙇𝘽𝙐𝙈 ➺ replica\n"
        "𝘿𝙐𝙍𝘼𝙏𝙄𝙊𝙉 ➺ 3:49\n"
        "𝙎𝙄𝙕𝙀 ➺ 20.62 MB\n"
        "𝘽𝙄𝙏𝙍𝘼𝙏𝙀 ➺ FLAC 16-bit / 44.1\n"
        "kHz\n"
        "𝙋𝙇𝘼𝙏𝙁𝙊𝙍𝙈 ➺ #Tidal"
    )
    q = parse_caption_quality(caption)
    assert q is not None
    assert q.format == "flac"
    assert q.bit_depth == 16
    assert q.sample_rate == pytest.approx(44.1)

    meta = parse_caption_metadata(caption)
    assert meta["title"] == "odoriko"
    assert meta["artist"] == "Vaundy"
    assert meta["album"] == "replica"
    assert meta["duration"] == 229


def test_alac_quality_filter_strict():
    ok, reason, track = evaluate_bot_audio(
        bot_kind="alac",
        file_name="Dracula.m4a",
        mime_type="audio/mp4",
        caption="Album: Dracula - Single [2025] by Tame Impala\nTrack: Dracula\nQuality: 24bit-96kHz ALAC",
        audio_title="Dracula",
        audio_performer="Tame Impala",
        audio_duration=205,
        file_size=78_000_000,
    )
    assert ok and track is not None, reason
    assert (track.format, track.bit_depth, track.sample_rate) == ("alac", 24, 96.0)

    # Reject lossy AAC from @my_apple_bot
    ok_aac, _, _ = evaluate_bot_audio(
        bot_kind="alac",
        file_name="Dracula.m4a",
        mime_type="audio/mp4",
        caption="Track: Dracula\nQuality: 256kbps AAC",
    )
    assert not ok_aac

    # Reject sub-16-bit ALAC
    ok_low, _, _ = evaluate_bot_audio(
        bot_kind="alac",
        file_name="Dracula.m4a",
        mime_type="audio/mp4",
        caption="Track: Dracula\nQuality: 12bit-44.1kHz ALAC",
    )
    assert not ok_low

    # Reject missing quality caption
    ok_miss, _, _ = evaluate_bot_audio(
        bot_kind="alac",
        file_name="Dracula.m4a",
        mime_type="audio/mp4",
        caption="Track: Dracula",
    )
    assert not ok_miss


def test_backup_and_lossless_flac_filter():
    ok, _, t = evaluate_bot_audio(
        bot_kind="lossless",
        file_name="odoriko.flac",
        mime_type="audio/flac",
        caption="Album: odoriko [2021] by Vaundy\nTrack: odoriko\nQuality: 24bit-48kHz FLAC\nPlatform: Qobuz",
        audio_title="odoriko",
        audio_performer="Vaundy",
        audio_duration=230,
    )
    assert ok and t is not None
    assert (t.format, t.bit_depth, t.sample_rate) == ("flac", 24, 48.0)

    # @my_backup_bot Apple Music ALAC (.m4a) with stylized caption is accepted
    ok_am, _, t_am = evaluate_bot_audio(
        bot_kind="backup",
        file_name="22. Blood In Your Eyes.m4a",
        mime_type="audio/mp4",
        caption=(
            "𝙎𝙊𝙉𝙂 ➺ Blood In Your Eyes\n"
            "𝘼𝙍𝙏𝙄𝙎𝙏 ➺ Tove Lo\n"
            "𝘼𝙇𝘽𝙐𝙈 ➺ Grand Theft Auto VI: The Album\n"
            "𝘿𝙐𝙍𝘼𝙏𝙄𝙊𝙉 ➺ 2:41\n"
            "𝘽𝙄𝙏𝙍𝘼𝙏𝙀 ➺ ALAC 24bit/48kHz\n"
            "𝙋𝙇𝘼𝙏𝙁𝙊𝙍𝙈 ➺ #Apple"
        ),
        audio_title="Blood In Your Eyes",
        audio_performer="Tove Lo",
        audio_duration=161,
    )
    assert ok_am and t_am is not None
    assert (t_am.format, t_am.bit_depth, t_am.sample_rate) == ("alac", 24, 48.0)

    for bad_name, bad_mime, bad_cap in [
        ("song.mp3", "audio/mpeg", ""),
        ("song.m4a", "audio/mp4", "BITRATE ➺ AAC 256kbps"),
        ("song.m4a", "audio/mp4", ""),
        ("song.aac", "audio/aac", ""),
        ("22. Blood In Your Eyes.lrc", "text/plain", "LRC lyrics"),
        ("album.zip", "application/zip", ""),
    ]:
        ok_bad, _, _ = evaluate_bot_audio("backup", file_name=bad_name, mime_type=bad_mime, caption=bad_cap)
        assert not ok_bad


def test_version_tags_duration_and_multilingual_dedupe():
    assert extract_version_tag("Creep (Acoustic)") == "acoustic"
    assert extract_version_tag("Creep - Live at Wembley") == "live"
    assert extract_version_tag("Creep (Official Audio)") == ""
    assert normalize_title("Creep (Acoustic)") == normalize_title("Creep (Official Video)")
    assert normalize_title("踊り子 (Official Video)") == "踊り子"

    # Studio vs Live must NOT deduplicate
    assert not tracks_match_for_dedupe("creep", "radiohead", "", 238, "creep", "radiohead", "live", 238)
    # ±3s tolerance matches
    assert tracks_match_for_dedupe("odoriko", "vaundy", "", 229, "odoriko", "vaundy", "", 232)
    # >3s difference stays distinct
    assert not tracks_match_for_dedupe("odoriko", "vaundy", "", 229, "odoriko", "vaundy", "", 235)


def test_button_matching_helpers():
    from parser import find_apple_button, pick_best_lossless_button

    backup_platforms = [["🎵 Tidal", "🔒 Amazon"], ["🍎 Apple", "Qobuz"], ["Deezer", "Spotify"], ["❌ Cancel"]]
    assert find_tidal_button(backup_platforms)[:2] == (0, 0)
    assert find_apple_button(backup_platforms)[:2] == (1, 0)

    # Highest ALAC/FLAC picked properly (ignoring Dolby Atmos & AAC)
    am_quals = [
        ["💎 ALAC 16-bit / 44.1 kHz"],
        ["💎 ALAC 24bit/48kHz"],
        ["💎 ALAC 24-bit / 192 kHz"],
        ["🎧 Dolby Atmos"],
        ["🎧 AAC 256 kbps"],
        ["❌ Cancel"],
    ]
    best_alac = pick_best_lossless_button(am_quals)
    assert best_alac is not None
    assert (best_alac[0], best_alac[1]) == (2, 0)
    assert best_alac[3].rank == (24, 192.0)

    # Highest FLAC still picked properly
    backup_quals = [["💎 FLAC 16-bit / 44.1 kHz"], ["💎 FLAC 24-bit / 96 kHz"], ["🎧 AAC 320 kbps"], ["❌ Cancel"]]
    best_flac = pick_best_flac_button(backup_quals)
    assert best_flac is not None
    assert (best_flac[0], best_flac[1]) == (1, 0)
    assert best_flac[3].rank == (24, 96.0)

    # Lossy-only returns None
    assert pick_best_lossless_button([["🎧 AAC 320 kbps"], ["🎧 Dolby Atmos"], ["❌ Cancel"]]) is None

    # Tracks tab detection
    assert find_tracks_tab_button([["• ⭐ Top Results •", "🎵 Tracks", "Albums"]])[:2] == (0, 1)
    assert find_tracks_tab_button([["Top Results", "• 🎵 Tracks •", "Albums"]]) is None

    # TG (unZip) must NEVER match TG (Zip + unZip)
    alac_modes = [
        ["Gofile (Zip)"],
        ["Telegram (Zip)"],
        ["TG (Zip + unZip)"],
        ["Telegram (unZip)"],
        ["Cancel ❌"],
    ]
    btn = find_tg_unzip_button(alac_modes)
    assert btn is not None and btn[:2] == (3, 0)
    assert find_tg_unzip_button([["TG (Zip + unZip)"], ["Telegram (Zip)"]]) is None


def test_candidate_scoring_penalizes_covers_and_non_tracks():
    buttons = [
        ["1. ODORIKO (Cover) [melody] — Mobile Melody"],
        ["2. ODORIKO (Music Box) — RELAX MUSIC"],
        ["3. odoriko — Vaundy"],
        ["❌ Cancel"],
    ]
    best = pick_best_backup_result(buttons, "Odoriko", "Vaundy")
    assert best is not None
    assert best[0] == 2

    alac_text = (
        "#1 • Album Dracula - Single\nTame Impala · 2025 · 1 track\n"
        "#2 • Track Dracula\nTame Impala · 3:25 · Hi-Res Lossless\n"
        "#3 • Music Video Dracula [E]\nTame Impala · 3:28"
    )
    alac_btns = [
        ["• ⭐ Top Results •", "🎵 Tracks"],
        ["⬇️ Download"],
        ["⬇️ Download"],
        ["⬇️ Download"],
    ]
    pick = pick_best_alac_result(alac_text, alac_btns, "Dracula", "Tame Impala", duration=205)
    assert pick is not None
    assert (pick[0], pick[1]) == (2, 0)


def test_url_classification_and_request_parsing():
    assert classify_url("https://www.qobuz.com/ca-en/album/odoriko-vaundy/ix5u23kelx8sc") == ("qobuz_url", True)
    assert classify_url("https://tidal.com/browse/track/123456") == ("tidal_url", False)
    assert classify_url("https://music.apple.com/us/album/dracula/12345?i=67890") == ("apple_url", False)

    reqs = parse_request_text("https://www.qobuz.com/ca-en/album/odoriko-vaundy/ix5u23kelx8sc.")
    assert len(reqs) == 1 and reqs[0].kind == "qobuz_url" and reqs[0].query.endswith("ix5u23kelx8sc")

    song_reqs = parse_request_text("Odoriko - Vaundy\n/ignored_cmd\nDracula Tame Impala")
    assert len(song_reqs) == 2
    assert song_reqs[0].kind == "song" and song_reqs[0].title == "Odoriko" and song_reqs[0].artists == "Vaundy"

    assert is_bot_error_text("No results found for query.")
    assert not is_bot_error_text("Status: Downloading... Error rate 0%")


def test_album_prefix_parsing():
    reqs = parse_request_text("Album-Heroes & Villans")
    assert len(reqs) == 1
    assert reqs[0].kind == "alac_album"
    assert reqs[0].is_album is True
    assert reqs[0].title == "Heroes & Villans"
    assert reqs[0].album == "Heroes & Villans"
    assert reqs[0].artists == ""
    assert reqs[0].query == "Heroes & Villans"

    reqs_artist = parse_request_text("Album - Heroes & Villains - Metro Boomin")
    assert len(reqs_artist) == 1
    assert reqs_artist[0].kind == "alac_album"
    assert reqs_artist[0].title == "Heroes & Villains"
    assert reqs_artist[0].artists == "Metro Boomin"
    assert reqs_artist[0].query == "Heroes & Villains Metro Boomin"

    reqs_colon = parse_request_text("album: Replica by Vaundy")
    assert len(reqs_colon) == 1
    assert reqs_colon[0].kind == "alac_album"
    assert reqs_colon[0].title == "Replica"
    assert reqs_colon[0].artists == "Vaundy"

    reqs_space = parse_request_text("album FutureSex/LoveSounds")
    assert len(reqs_space) == 1
    assert reqs_space[0].kind == "alac_album"
    assert reqs_space[0].title == "FutureSex/LoveSounds"


def test_alac_album_selection_and_rich_message_extraction():
    from types import SimpleNamespace
    from telethon.tl import types as tl_types
    from parser import (
        extract_button_matrix,
        extract_message_text,
        find_albums_tab_button,
        get_button_callback_data,
        pick_best_alac_album_result,
    )

    # Albums tab detection (inactive vs active)
    assert find_albums_tab_button([["• ⭐ Top Results •", "🎵 Tracks", "💿 Albums"]])[:2] == (0, 2)
    assert find_albums_tab_button([["⭐ Top Results", "🎵 Tracks", "• 💿 Albums •"]]) is None

    # Exact @my_apple_bot Top Results layout with middle dots, tracks, wrong albums, right album, and artist
    alac_text = (
        "#1 · 🎵 Track Heroes and Villains\n"
        "The Beach Boys · Smiley Smile · 3:38 · 1967 · 🎧 Hi-Res Lossless · Apple Digital Master\n"
        "#2 · 💿 Album Smiley Smile\n"
        "The Beach Boys · 1967 · 11 tracks · Rock, Music · 🎧 Hi-Res Lossless · Apple Digital Master\n"
        "#3 · 💿 Album HEROES & VILLAINS (Heroes Version) [E]\n"
        "Metro Boomin · 2022 · 30 tracks · Hip-Hop/Rap, Music · 🎧 Hi-Res Lossless · Dolby Atmos · Apple Digital Master\n"
        "#4 · 🎵 Track Heroes and Villains (Stereo Mix)\n"
        "The Beach Boys · Smile Sessions · 4:52 · 1967 · 🎧 Hi-Res Lossless\n"
        "#6 · 💿 Album Smile Sessions\n"
        "The Beach Boys · 1967 · 40 tracks · Rock, Music · 🎧 Hi-Res Lossless\n"
        "#7 · 👤 Artist Metro Boomin\n"
        "Hip-Hop/Rap · Artist"
    )
    alac_btns = [
        ["• ⭐ Top Results •", "🎵 Tracks", "💿 Albums"],
        ["👤 Artists", "🎬 Music Videos"],
        ["⬇️ Download"],
        ["⬇️ Download"],
        ["⬇️ Download"],
        ["⬇️ Download"],
        ["⬇️ Download"],
        ["⬇️ Download"],
    ]
    # Matches even with user's slight typo ("Villans" vs "Villains") and never picks Track #1 or Smiley Smile #2
    pick = pick_best_alac_album_result(alac_text, alac_btns, "Heroes & Villans")
    assert pick is not None
    assert (pick[0], pick[1]) == (4, 0)
    assert "HEROES & VILLAINS" in pick[2]

    # Unrelated album query returns None instead of downloading a wrong album
    assert pick_best_alac_album_result(alac_text, alac_btns, "Random Access Memories", "Daft Punk") is None

    # Track picker also supports middle-dot '#1 · 🎵 Track ...'
    track_pick = pick_best_alac_result(alac_text, alac_btns, "Heroes and Villains", "The Beach Boys")
    assert track_pick is not None
    assert (track_pick[0], track_pick[1]) == (2, 0)

    # Telegram Bot API 10.3 RichMessage extraction (PageBlockButtonRow + PageBlockTable + TextButton)
    rich = tl_types.RichMessage(
        blocks=[
            tl_types.PageBlockButtonRow(
                buttons=[
                    tl_types.PageButton(
                        text=tl_types.TextPlain("• ⭐ Top Results •"),
                        type=tl_types.InlineButtonTypeCallback(b"tab:top"),
                    ),
                    tl_types.PageButton(
                        text=tl_types.TextPlain("💿 Albums"),
                        type=tl_types.InlineButtonTypeCallback(b"tab:albums"),
                    ),
                ]
            ),
            tl_types.PageBlockTable(
                title=tl_types.TextPlain("Results"),
                rows=[
                    tl_types.PageTableRow(
                        cells=[
                            tl_types.PageTableCell(
                                text=tl_types.TextConcat(
                                    [
                                        tl_types.TextBold(tl_types.TextPlain("#1 · ")),
                                        tl_types.TextCustomEmoji(document_id=1, alt="💿"),
                                        tl_types.TextPlain(" Album Smiley Smile\nThe Beach Boys · 1967 · 11 tracks\n"),
                                        tl_types.TextButton(
                                            text=tl_types.TextPlain("⬇️ Download"),
                                            type=tl_types.InlineButtonTypeCallback(b"dl:1"),
                                        ),
                                    ]
                                )
                            )
                        ]
                    ),
                    tl_types.PageTableRow(
                        cells=[
                            tl_types.PageTableCell(
                                text=tl_types.TextConcat(
                                    [
                                        tl_types.TextBold(tl_types.TextPlain("#2 · ")),
                                        tl_types.TextCustomEmoji(document_id=2, alt="💿"),
                                        tl_types.TextPlain(
                                            " Album HEROES & VILLAINS (Heroes Version) [E]\n"
                                            "Metro Boomin · 2022 · 30 tracks · Hi-Res Lossless\n"
                                        ),
                                        tl_types.TextButton(
                                            text=tl_types.TextPlain("⬇️ Download"),
                                            type=tl_types.InlineButtonTypeCallback(b"dl:2"),
                                        ),
                                    ]
                                )
                            )
                        ]
                    ),
                ],
            ),
        ],
        photos=[],
        documents=[],
    )
    rich_msg = SimpleNamespace(raw_text="", message="", buttons=None, rich_message=rich)
    extracted_text = extract_message_text(rich_msg)
    extracted_btns = extract_button_matrix(rich_msg)
    assert find_albums_tab_button(extracted_btns)[:2] == (0, 1)
    assert get_button_callback_data(rich_msg, 0, 1) == b"tab:albums"

    rich_pick = pick_best_alac_album_result(extracted_text, extracted_btns, "Heroes & Villans")
    assert rich_pick is not None
    assert (rich_pick[0], rich_pick[1]) == (2, 0)
    assert get_button_callback_data(rich_msg, rich_pick[0], rich_pick[1]) == b"dl:2"


def test_backup_apple_in_title_and_duplicate_top_pick():
    from parser import find_apple_button, is_backup_platform_picker

    # Exact @my_backup_bot results from screenshot 083453 (button #7 contains "Apple Music Awards", #1 & #6 duplicate)
    backup_results = [
        ["1. The Box — Roddy Ricch"],
        ["2. ROCKSTAR (feat. Roddy Ricch) — DaBaby"],
        ["3. Ballin' — Mustard & Roddy Ri"],
        ["4. The Box (Originally Performed — 3 Dope Broth"],
        ["5. The Box — EC Twins"],
        ["6. The Box — Roddy Ricch"],
        ["7. The Box (Apple Music Awards 20 — Roddy Ricc"],
        ["8. The Box (Remix) [Mixed] — Roddy Ricch"],
        ["❌ Cancel"],
    ]
    assert find_apple_button(backup_results) is None
    assert is_backup_platform_picker(backup_results) is False

    # Must pick #1 (row 0), NOT #6 (row 5)
    pick = pick_best_backup_result(backup_results, "The Box Roddy Ricch", "")
    assert pick is not None
    assert (pick[0], pick[1]) == (0, 0)

    # Exact @my_apple_bot Top Results from screenshot 082921 ("The Box [E]")
    alac_box_text = (
        "#1 · 🎵 Track The Box [E]\n"
        "Roddy Ricch · Please Excuse Me For Being An... · 3:16 · 2019 · 🎧 Lossless · Dolby Atmos\n"
        "#2 · 👤 Artist Roddy Ricch\n"
        "Hip-Hop/Rap · Artist\n"
        "#3 · 💿 Album Please Excuse Me For Being Antisocial [E]\n"
        "Roddy Ricch · 2019 · 16 tracks · Lossless\n"
        "#4 · 🎵 Track ROCKSTAR (feat. Roddy Ricch)\n"
        "DaBaby · BLAME IT ON BABY · 3:01 · 2020 · Lossless"
    )
    alac_box_btns = [
        ["• ⭐ Top Results •", "🎵 Tracks", "💿 Albums"],
        ["📋 Playlists", "👤 Artists", "🎬 Music Videos"],
        ["⬇️ Download"],
        ["⬇️ Download"],
        ["⬇️ Download"],
        ["⬇️ Download"],
    ]
    alac_pick = pick_best_alac_result(alac_box_text, alac_box_btns, "The Box Roddy Ricch", "")
    assert alac_pick is not None
    assert (alac_pick[0], alac_pick[1]) == (2, 0)


def test_parse_rate_limit_seconds():
    from parser import is_bot_error_text, parse_rate_limit_seconds

    exact = "Rate limit: 10 downloads per 5 min. Try again in 83s."
    assert parse_rate_limit_seconds(exact) == 83
    assert is_bot_error_text(exact) is True
    assert parse_rate_limit_seconds("Rate limit reached. Try again in 2m 15s.") == 135
    assert parse_rate_limit_seconds("Too many downloads. Please wait 3 minutes.") == 180
    assert parse_rate_limit_seconds("Rate limit exceeded. Try again later.") == 120
    assert parse_rate_limit_seconds("Downloading track 45%...") is None
    assert parse_rate_limit_seconds("No results found.") is None

