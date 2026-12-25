from __future__ import annotations

import json
import urllib.parse
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from config import ConfigManager
from harvester import LogBuffer
from main import build_app
from playlist_importer import PlaylistImporter
from spotify_auth import (
    SpotifyAuthManager,
    derive_spotify_totp_secret,
    generate_totp,
)


def test_totp_rfc6238_and_sp_dc_config_persistence(tmp_path: Path):
    # Standard RFC 6238 SHA-1 test vector: key = "12345678901234567890", T = 59 -> 287082 (6 digits)
    assert generate_totp(b"12345678901234567890", timestamp_sec=59, step=30, digits=6) == "287082"

    # Spotify XOR secret derivation produces deterministic UTF-8 digits.
    derived = derive_spotify_totp_secret("ABC")
    assert derived == b"727272"  # 65^9=72, 66^10=72, 67^11=72

    # sp_dc cookie persists cleanly across ConfigManager restarts (Option B OAuth removed).
    cm1 = ConfigManager(data_dir=tmp_path)
    cm1.update(
        spotify_sp_dc='sp_dc="AQ_my_cookie_token"; Path=/',
        spotify_user_display="Listener (@listener)",
    )
    assert cm1.config.spotify_sp_dc == "AQ_my_cookie_token"

    # Option B fields must no longer exist on AppConfig.
    with pytest.raises(KeyError):
        cm1.update(spotify_client_id="cid_123")

    # Simulate full server restart / crash recovery by reloading from disk.
    cm2 = ConfigManager(data_dir=tmp_path)
    assert cm2.config.spotify_sp_dc == "AQ_my_cookie_token"
    assert cm2.config.spotify_user_display == "Listener (@listener)"
    summary = cm2.public_summary()
    assert summary["spotify_sp_dc_set"] is True
    assert summary["spotify_configured"] is True
    assert "spotify_client_id" not in summary
    assert "spotify_oauth_connected" not in summary


@pytest.mark.asyncio
async def test_spotify_sp_dc_totp_exchange_and_pathfinder_pagination_over_100_tracks(tmp_path: Path):
    cm = ConfigManager(data_dir=tmp_path)
    cm.update(spotify_sp_dc="AQ_live_sp_dc_cookie")
    logs = LogBuffer()

    fake_js = (
        'clientVersion:"1.2.62.10", '
        't={secret:"meZcB\\tlUFV1D6W2Hy4@9+$QaH5)N8",version:61}, '
        '("fetchPlaylist","query","' + ("a" * 64) + '"), '
        '("fetchPlaylistContents","query","' + ("b" * 64) + '")'
    )

    def fake_fetch(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
        if url == "https://open.spotify.com/":
            assert headers.get("Cookie") == "sp_dc=AQ_live_sp_dc_cookie"
            return 200, {}, (
                '<html><script src="https://open.spotifycdn.com/cdn/build/web-player/web-player.abc123.js"></script></html>'
            ).encode()
        if url == "https://open.spotifycdn.com/cdn/build/web-player/web-player.abc123.js":
            return 200, {}, fake_js.encode()
        if url == "https://open.spotify.com/api/server-time":
            return 200, {}, json.dumps({"serverTime": 1766000000}).encode()
        if url.startswith("https://open.spotify.com/api/token?"):
            assert headers.get("Cookie") == "sp_dc=AQ_live_sp_dc_cookie"
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
            assert qs["totpVer"] == ["61"]
            assert len(qs["totp"][0]) == 6
            assert len(qs["totpServer"][0]) == 6
            return 200, {}, json.dumps(
                {
                    "accessToken": "web_sp_dc_bearer",
                    "accessTokenExpirationTimestampMs": 9_999_999_999_000,
                    "isAnonymous": False,
                    "clientId": "web_cid_1",
                }
            ).encode()
        if url == "https://clienttoken.spotify.com/v1/clienttoken":
            return 200, {}, json.dumps({"granted_token": {"token": "ct_xyz"}}).encode()
        if url.startswith("https://api.spotify.com/v1/playlists/"):
            return 429, {}, b'{"error":{"status":429}}'
        if url == "https://api-partner.spotify.com/pathfinder/v2/query":
            assert headers.get("Authorization") == "Bearer web_sp_dc_bearer"
            assert headers.get("client-token") == "ct_xyz"
            payload = json.loads((body or b"{}").decode("utf-8"))
            offset = int(payload["variables"]["offset"])
            if offset == 0:
                assert payload["operationName"] == "fetchPlaylist"
                items = [
                    {
                        "itemV2": {
                            "data": {
                                "__typename": "Track",
                                "name": f"PF Song {i}",
                                "artists": {"items": [{"profile": {"name": f"PF Artist {i}"}}]},
                                "albumOfTrack": {"name": "PF Album"},
                                "trackDuration": {"totalMilliseconds": 210000},
                            }
                        }
                    }
                    for i in range(1, 101)
                ]
            else:
                assert payload["operationName"] == "fetchPlaylistContents"
                items = [
                    {
                        "itemV2": {
                            "data": {
                                "__typename": "Track",
                                "name": f"PF Song {i}",
                                "artists": {"items": [{"profile": {"name": f"PF Artist {i}"}}]},
                                "albumOfTrack": {"name": "PF Album"},
                                "trackDuration": {"totalMilliseconds": 195000},
                            }
                        }
                    }
                    for i in range(101, 141)
                ]
            return 200, {}, json.dumps(
                {
                    "data": {
                        "playlistV2": {
                            "name": "Free Account Playlist",
                            "content": {"totalCount": 140, "items": items},
                        }
                    }
                }
            ).encode()
        return 404, {}, b""

    auth = SpotifyAuthManager(cm, logs=logs, http_fetch=fake_fetch)
    importer = PlaylistImporter(logs=logs, http_fetch=fake_fetch, spotify_auth=auth)

    res = await importer.extract("https://open.spotify.com/playlist/freePL99")
    assert res.platform == "spotify"
    assert res.name == "Free Account Playlist"
    assert len(res.tracks) == 140
    assert res.total_reported == 140
    assert res.truncated is False
    assert res.tracks[0].query == "PF Song 1 PF Artist 1"
    assert res.tracks[139].query == "PF Song 140 PF Artist 140"


def test_web_spotify_sp_dc_only_and_option_b_removed(tmp_path: Path):
    app = build_app(data_dir=tmp_path, start_telegram=False)
    with TestClient(app) as client:
        rt = app.state.runtime
        assert client.post("/api/auth/setup-password", json={"password": "password123"}).status_code == 200

        st = client.get("/api/setup/status")
        assert st.status_code == 200
        assert "spotify_redirect_uri" not in st.json()

        # Option B OAuth endpoints must be gone (404).
        assert client.post("/api/setup/spotify/oauth/start", json={}).status_code == 404

        def fake_fetch(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float):
            if url == "https://open.spotify.com/":
                sess = json.dumps(
                    {
                        "accessToken": "inline_sp_dc_tok",
                        "isAnonymous": False,
                        "accessTokenExpirationTimestampMs": 9_999_999_999_000,
                        "clientId": "web_cid",
                    }
                )
                return 200, {}, f'<html><script id="session" type="application/json">{sess}</script></html>'.encode()
            if url == "https://clienttoken.spotify.com/v1/clienttoken":
                return 200, {}, json.dumps({"granted_token": {"token": "ct1"}}).encode()
            if url == "https://api.spotify.com/v1/me":
                return 200, {}, json.dumps({"display_name": "Tester", "id": "tester1"}).encode()
            return 404, {}, b""

        rt.spotify_auth._http_fetch = fake_fetch

        # 1. Save & verify sp_dc cookie persistently.
        r_spdc = client.post(
            "/api/setup/spotify/test",
            json={"spotify_sp_dc": "sp_dc=AQ_saved_cookie;"},
        )
        assert r_spdc.status_code == 200
        assert r_spdc.json()["mode"] == "sp_dc"
        assert ConfigManager(data_dir=tmp_path).config.spotify_sp_dc == "AQ_saved_cookie"

        # 2. Disconnect clears sp_dc cleanly.
        r_disc = client.post("/api/setup/spotify/disconnect")
        assert r_disc.status_code == 200
        assert ConfigManager(data_dir=tmp_path).config.spotify_sp_dc == ""
