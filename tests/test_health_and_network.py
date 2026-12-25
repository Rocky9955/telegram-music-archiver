from __future__ import annotations

import gzip
import http.server
import json
import threading
from pathlib import Path

import pytest

import netutil
from config import ConfigManager
from harvester import LogBuffer
from health import HealthMonitor


@pytest.mark.asyncio
async def test_unexpected_stop_is_reported_and_clean_stop_is_not(tmp_path: Path):
    first = HealthMonitor(tmp_path, LogBuffer())
    first.start()
    first._task.cancel()  # the process dies here: no clean stop is recorded
    first._crash_file.close()

    logs = LogBuffer()
    second = HealthMonitor(tmp_path, logs)
    second.start()
    assert "stopped without warning" in logs.recent()[0]["message"]
    await second.stop()

    logs = LogBuffer()
    third = HealthMonitor(tmp_path, logs)
    third.start()
    assert logs.recent() == []
    await third.stop()
    assert json.loads((tmp_path / "last_run.json").read_text())["clean"] is True


def test_connections_are_reused_and_survive_a_hangup(monkeypatch):
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            seen.append(self.client_address[1])
            body = gzip.compress(b'{"ok":1}')
            self.send_response(403 if "refused" in self.path else 200)
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            self.close_connection = "bye" in self.path

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    class Plain(netutil.http.client.HTTPConnection):
        def __init__(self, host, port, timeout=None, context=None):
            super().__init__(host, port, timeout=timeout)

    monkeypatch.setattr(netutil.http.client, "HTTPSConnection", Plain)
    monkeypatch.setattr(netutil.urllib.request, "getproxies", lambda: {})
    netutil._idle.clear()
    base = f"https://127.0.0.1:{server.server_port}"
    try:
        for path in ("/a", "/b", "/bye", "/c"):
            assert netutil.fetch("GET", base + path, {}, None, 5)[2] == b'{"ok":1}'
        assert netutil.fetch("GET", base + "/refused", {}, None, 5)[0] == 403
        assert len(seen) == 5 and len(set(seen)) == 2
    finally:
        netutil._idle.clear()
        server.shutdown()


def test_bots_are_the_owners_choice_and_an_older_setting_is_kept(tmp_path, monkeypatch):
    for name in ("BOT_BACKUP", "BOT_ALAC", "BOT_LOSSLESS"):
        monkeypatch.delenv(name, raising=False)
    fresh = ConfigManager(tmp_path / "new").config
    assert (fresh.bot_lossless, fresh.bot_alac, fresh.bot_backup) == ("", "", "")

    (tmp_path / "old").mkdir()
    path = tmp_path / "old" / "config.json"
    path.write_text(json.dumps({"bot_thirdbot": "@some_bot", "bot_alac": "@other_bot", "download_group_2_id": -5}))
    for _ in range(2):  # also after it has been saved under the new name
        cfg = ConfigManager(tmp_path / "old").config
        assert (cfg.bot_backup, cfg.bot_alac, cfg.download_group_2_id) == ("@some_bot", "@other_bot", -5)
    assert "bot_thirdbot" not in json.loads(path.read_text())
