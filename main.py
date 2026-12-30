from __future__ import annotations

import asyncio
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI
from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession
from telethon.tl.types import Channel, Chat, User

from artist_repair import ArtistRepair
from backup import Backup
from bot_worker import BotWorker
from config import ConfigManager
from db import Database
from discovery import Discovery
from health import HealthMonitor
from harvester import ArchiveEventBus, Harvester, LogBuffer
from picks import Picks
from qobuz_auth import QobuzClient
from spotify_auth import SpotifyAuthManager
from url_resolver import TrackUrlResolver
from web import create_app


# Timeouts outside these bounds would make every download fail, or hold a lane for hours.
LIMITS = {
    "step_timeout": (5, 120),
    "alac_mode_timeout": (5, 120),
    "download_timeout": (30, 900),
    "album_idle_timeout": (5, 300),
    "max_flood_wait": (0, 86400),
    "discovery_per_hour": (1, 360),
    "discovery_albums_per_day": (0, 100),
}


class ArchiverRuntime:
    """Owns the single persistent Telethon userbot, harvester, concurrent worker, and SQLite DB."""

    def __init__(self, data_dir: str | Path | None = None, start_telegram: bool = True) -> None:
        self.config_mgr = ConfigManager(data_dir=data_dir)
        self.db = Database(self.config_mgr.db_path)
        self.logs = LogBuffer(maxlen=500)
        self.archive_events = ArchiveEventBus(maxlen=150)
        self.wake_event = asyncio.Event()
        self.spotify_auth = SpotifyAuthManager(self.config_mgr, logs=self.logs)
        self.qobuz_client = QobuzClient(self.config_mgr, logs=self.logs)
        self.resolver = TrackUrlResolver(
            self.config_mgr, logs=self.logs, qobuz_client=self.qobuz_client
        )
        self.harvester = Harvester(
            self.config_mgr,
            self.db,
            self.logs,
            self.wake_event,
            events_bus=self.archive_events,
            spotify_auth=self.spotify_auth,
            resolver=self.resolver,
        )
        self.worker = BotWorker(
            self.config_mgr,
            self.db,
            self.harvester,
            self.logs,
            self.wake_event,
            resolver=self.resolver,
        )
        self.discovery = Discovery(
            self.config_mgr, self.db, self.worker, self.resolver, self.logs, self.wake_event
        )
        self.picks = Picks(self.config_mgr, self.db, self.resolver, self.logs)
        self.artists = ArtistRepair(self.db, self.harvester, self.logs)
        self.backup = Backup(
            self.config_mgr, self.db, self.logs,
            get_client=lambda: self.client if self.telegram_connected() else None,
            replace_database=self.replace_database,
        )
        self.client: TelegramClient | None = None
        self.account_info: dict[str, Any] = {}
        self.start_telegram = start_telegram
        self.health = HealthMonitor(self.config_mgr.data_dir, self.logs)
        self.worker.is_busy = self.harvester.is_busy = self.health.is_busy

        # Temporary state during Setup Wizard OTP / 2FA sign-in.
        self._login_lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()
        self._pending_client: TelegramClient | None = None
        self._pending_api_id: int = 0
        self._pending_api_hash: str = ""
        self._pending_phone: str = ""
        self._pending_code_hash: str = ""

        self._monitor_task: asyncio.Task[None] | None = None
        self._scan_task: asyncio.Task[None] | None = None
        self._stopping = False

    def telegram_connected(self) -> bool:
        return bool(self.client is not None and self.client.is_connected() and self.account_info)

    def has_saved_session(self) -> bool:
        cfg = self.config_mgr.config
        return bool(
            cfg.telegram_api_id
            and cfg.telegram_api_hash
            and (cfg.telegram_session_string or self.config_mgr.session_path.exists())
        )

    async def startup(self) -> None:
        self._stopping = False
        self.health.start()
        await self.db.init()
        reset_count = await self.db.reset_interrupted_jobs()
        if reset_count:
            self.logs.warn("queue", f"Re-queued {reset_count} interrupted job(s) from prior run.")

        if self.start_telegram:
            await self._try_start_existing_session()
            self._monitor_task = asyncio.create_task(self._connection_monitor(), name="tg-monitor")

        self.worker.start()
        self.discovery.start()
        self.picks.start()
        self.backup.start()
        self.artists.start()
        self.logs.info("system", "Telegram Music Archiver ready.")

    async def _stop_scan(self) -> None:
        if self._scan_task is not None and not self._scan_task.done():
            self._scan_task.cancel()
            await asyncio.gather(self._scan_task, return_exceptions=True)
        self._scan_task = None

    async def replace_database(self, new: Path) -> None:
        """Go on with another database. The one used so far stays next to it as archiver.before-restore.db."""
        path = self.config_mgr.db_path
        kept = path.with_name("archiver.before-restore.db")

        def move(source: Path, target: Path) -> None:
            for end in ("-wal", "-shm", ""):
                Path(f"{target}{end}").unlink(missing_ok=True)
                if Path(f"{source}{end}").exists():
                    Path(f"{source}{end}").replace(f"{target}{end}")

        await self._stop_scan()
        await self.artists.stop()
        await self.picks.stop()
        await self.discovery.stop()
        await self.worker.stop()
        await self.harvester.stop_background()
        self.harvester.detach()
        await self.db.close()
        try:
            move(path, kept)
            move(new, path)
            await self.db.init()
        except Exception:
            await self.db.close()
            move(kept, path)
            await self.db.init()
            raise
        finally:
            if self.client is not None:
                await self.harvester.attach(self.client)
                try:
                    added = await self.harvester.index_new()
                    self.logs.info("backup", f"Added {added} songs that are newer than the database.")
                except Exception as exc:
                    self.logs.error("backup", f"Scan Maestro again, the newest songs couldn't be read: {exc!r}")
                self.harvester.start_background()
            self.worker.start()
            self.discovery.start()
            self.picks.start()
            self.artists.start()

    async def shutdown(self) -> None:
        self._stopping = True
        await self.backup.stop()
        await self.picks.stop()
        await self.artists.stop()
        if self._monitor_task is not None:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
            self._monitor_task = None

        await self._stop_scan()
        await self.discovery.stop()
        await self.worker.stop()
        await self.harvester.stop_background()
        self.harvester.detach()

        for client_attr in ("_pending_client", "client"):
            cli = getattr(self, client_attr)
            if cli is not None:
                try:
                    await cli.disconnect()
                except Exception:
                    pass
                setattr(self, client_attr, None)

        await self.db.close()
        await self.health.stop()

    def _build_client(
        self,
        api_id: int,
        api_hash: str,
        session_string: str | None = None,
        use_sqlite: bool = False,
    ) -> TelegramClient:
        # Prefer crash-proof in-memory StringSession (persisted atomically in config.json);
        # only open SQLiteSession when migrating an existing legacy userbot.session file.
        if use_sqlite:
            session: Any = str(self.config_mgr.data_dir / "userbot")
        else:
            session = StringSession(session_string or "")
        return TelegramClient(
            session,
            int(api_id),
            api_hash,
            connection_retries=None,
            retry_delay=5,
            auto_reconnect=True,
            request_retries=5,
        )

    def _persist_session(self, client: TelegramClient) -> str:
        try:
            saved = StringSession.save(client.session) or ""
        except Exception:
            saved = ""
        if saved and saved != self.config_mgr.config.telegram_session_string:
            self.config_mgr.update(telegram_session_string=saved)
        return saved

    async def _try_start_existing_session(self) -> bool:
        async with self._connect_lock:
            if self.telegram_connected():
                return True
            cfg = self.config_mgr.config
            if not cfg.telegram_api_id or not cfg.telegram_api_hash:
                self.logs.info("telegram", "Telegram API credentials not set yet; complete Setup Wizard.")
                return False

            has_string = bool(cfg.telegram_session_string)
            has_sqlite = self.config_mgr.session_path.exists()
            if not has_string and not has_sqlite:
                self.logs.info("telegram", "No saved Telethon session found; complete Setup Wizard login.")
                return False

            if self.client is not None:
                self.harvester.detach()
                try:
                    await self.client.disconnect()
                except Exception:
                    pass
                self.client = None
                self.account_info = {}

            client = self._build_client(
                cfg.telegram_api_id,
                cfg.telegram_api_hash,
                session_string=cfg.telegram_session_string if has_string else None,
                use_sqlite=not has_string,
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=20.0)
                if not await asyncio.wait_for(client.is_user_authorized(), timeout=15.0):
                    await client.disconnect()
                    self.logs.warn("telegram", "Saved session is not authorized; log in again via Setup Wizard.")
                    return False
                if not has_string:
                    migrated = self._persist_session(client)
                    if migrated:
                        self.logs.info("telegram", "Migrated SQLite session to crash-proof StringSession.")
                await self._activate_client(client)
                return True
            except Exception as exc:
                self.logs.error("telegram", f"Failed connecting existing Telegram session: {exc}")
                try:
                    await client.disconnect()
                except Exception:
                    pass
                return False

    async def _activate_client(self, client: TelegramClient) -> None:
        me = await client.get_me()
        # Warm entity cache so StringSession immediately resolves configured groups/channels.
        try:
            await asyncio.wait_for(client.get_dialogs(limit=100), timeout=15.0)
        except Exception:
            pass
        self.client = client
        self.account_info = {
            "id": int(me.id),
            "first_name": str(getattr(me, "first_name", "") or ""),
            "last_name": str(getattr(me, "last_name", "") or ""),
            "username": str(getattr(me, "username", "") or ""),
            "phone": str(getattr(me, "phone", "") or ""),
        }
        await self.harvester.attach(client)
        self.harvester.start_background()
        self.logs.info(
            "telegram",
            f"Connected as {self.account_info['first_name']} "
            f"(@{self.account_info['username'] or self.account_info['id']})",
        )
        self.wake_event.set()
        if self.config_mgr.config.archive_channel_id is not None:
            self.trigger_scan(force=False)

    async def _connection_monitor(self) -> None:
        while not self._stopping:
            await asyncio.sleep(10)
            if self._stopping:
                break
            cli = self.client
            if cli is None:
                # Auto-retry loading a saved session if initial boot hit a transient network/startup error.
                if self._pending_client is None and self.has_saved_session():
                    self.logs.warn("telegram", "Userbot not connected; retrying saved session...")
                    await self._try_start_existing_session()
                continue
            if not cli.is_connected():
                try:
                    self.logs.warn("telegram", "Telethon disconnected; attempting reconnect...")
                    await asyncio.wait_for(cli.connect(), timeout=20.0)
                    if cli.is_connected():
                        self.logs.info("telegram", "Telethon reconnected.")
                        try:
                            await asyncio.wait_for(cli.get_dialogs(limit=100), timeout=15.0)
                        except Exception:
                            pass
                        await self.harvester.resolve_bots()
                        await self.harvester.catch_up()
                        self.wake_event.set()
                except Exception as exc:
                    self.logs.error("telegram", f"Reconnect attempt failed: {exc}")

    async def reconnect_telegram(self) -> dict[str, Any]:
        if not self.has_saved_session():
            raise RuntimeError("No saved Telegram session found. Sign in with OTP first.")
        ok = await self._try_start_existing_session()
        if not ok:
            raise RuntimeError("Could not reconnect saved Telegram session. Check logs or sign in again.")
        return {"status": "connected", "account": self.account_info}

    def trigger_scan(self, force: bool = False) -> bool:
        if self.client is None or self.config_mgr.config.archive_channel_id is None:
            return False
        if self._scan_task is not None and not self._scan_task.done():
            return False
        self._scan_task = asyncio.create_task(
            self.harvester.scan_archive(force=force), name="archive-scan"
        )
        return True

    async def send_login_code(self, api_id: int, api_hash: str, phone: str) -> dict[str, Any]:
        cfg = self.config_mgr.config
        api_id = int(api_id or cfg.telegram_api_id or 0)
        api_hash = (api_hash or "").strip() or cfg.telegram_api_hash
        phone = (phone or "").strip() or cfg.telegram_phone
        if api_id <= 0 or len(api_hash) < 16 or not phone:
            raise ValueError("Provide valid api_id, api_hash, and phone number (with country code).")

        async with self._login_lock:
            # Close any stale pending login client.
            if self._pending_client is not None:
                try:
                    await self._pending_client.disconnect()
                except Exception:
                    pass
                self._pending_client = None

            # Use a fresh StringSession for OTP sign-in so an active client isn't disrupted if abandoned.
            client = self._build_client(api_id, api_hash, session_string="", use_sqlite=False)
            await client.connect()
            try:
                sent = await client.send_code_request(phone)
            except FloodWaitError as exc:
                await client.disconnect()
                raise RuntimeError(f"Telegram rate limit: wait {exc.seconds}s before retrying.") from exc
            except Exception as exc:
                await client.disconnect()
                raise RuntimeError(str(exc)) from exc

            self._pending_client = client
            self._pending_api_id = int(api_id)
            self._pending_api_hash = api_hash
            self._pending_phone = phone
            self._pending_code_hash = str(sent.phone_code_hash)
            self.logs.info("setup", f"Verification code requested for {phone}")
            return {"status": "code_sent", "phone": phone}

    async def verify_login_code(self, code: str, password: str = "") -> dict[str, Any]:
        code = (code or "").strip().replace(" ", "").replace("-", "")
        async with self._login_lock:
            client = self._pending_client
            if client is None:
                raise RuntimeError("No pending Telegram login. Send a verification code first.")

            try:
                if password and not code:
                    await client.sign_in(password=password)
                else:
                    try:
                        await client.sign_in(
                            phone=self._pending_phone,
                            code=code,
                            phone_code_hash=self._pending_code_hash,
                        )
                    except SessionPasswordNeededError:
                        if not password:
                            return {"status": "needs_2fa", "needs_2fa": True}
                        await client.sign_in(password=password)
            except SessionPasswordNeededError:
                return {"status": "needs_2fa", "needs_2fa": True}
            except PhoneCodeInvalidError as exc:
                raise ValueError("Invalid verification code.") from exc
            except PhoneCodeExpiredError as exc:
                raise ValueError("Verification code expired; request a new code.") from exc
            except PasswordHashInvalidError as exc:
                raise ValueError("Invalid 2FA password.") from exc
            except FloodWaitError as exc:
                raise RuntimeError(f"Telegram rate limit: wait {exc.seconds}s.") from exc

            session_str = StringSession.save(client.session) or ""
            self.config_mgr.update(
                telegram_api_id=self._pending_api_id,
                telegram_api_hash=self._pending_api_hash,
                telegram_phone=self._pending_phone,
                telegram_session_string=session_str,
            )
            self._pending_client = None
            self._pending_code_hash = ""

            # Replace any previously active client cleanly after new sign-in succeeds.
            if self.client is not None:
                self.harvester.detach()
                try:
                    await self.client.disconnect()
                except Exception:
                    pass
                self.client = None
                self.account_info = {}

            await self._activate_client(client)
            return {"status": "authenticated", "account": self.account_info}

    async def logout_telegram(self) -> None:
        async with self._login_lock:
            self.harvester.detach()
            if self._pending_client is not None:
                try:
                    await self._pending_client.disconnect()
                except Exception:
                    pass
                self._pending_client = None
            if self.client is not None:
                try:
                    await self.client.log_out()
                except Exception:
                    try:
                        await self.client.disconnect()
                    except Exception:
                        pass
                self.client = None
            self.account_info = {}
            self.harvester.bot_ids.clear()
            self.harvester.bot_id_by_kind.clear()
            self.config_mgr.update(telegram_session_string="")
            try:
                if self.config_mgr.session_path.exists():
                    self.config_mgr.session_path.unlink()
            except OSError:
                pass
            self.logs.info("setup", "Signed out from Telegram.")

    async def list_dialogs(self) -> list[dict[str, Any]]:
        if not self.telegram_connected() or self.client is None:
            raise RuntimeError("Sign in to Telegram first.")
        dialogs: list[dict[str, Any]] = []
        async for dialog in self.client.iter_dialogs():
            entity = dialog.entity
            if isinstance(entity, Channel):
                kind = "supergroup" if getattr(entity, "megagroup", False) else "channel"
            elif isinstance(entity, Chat):
                kind = "group"
            elif isinstance(entity, User) and bool(getattr(entity, "bot", False)):
                kind = "bot"
            else:
                continue
            dialogs.append(
                {
                    "id": int(dialog.id),
                    "title": str(dialog.name or dialog.id),
                    "type": kind,
                    "username": str(getattr(entity, "username", "") or ""),
                }
            )
        dialogs.sort(key=lambda d: (d["type"], d["title"].lower()))
        return dialogs

    async def apply_routing_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        old_archive = self.config_mgr.config.archive_channel_id
        allowed = (
            "download_group_1_id",
            "download_group_2_id",
            "requests_channel_id",
            "archive_channel_id",
            "bot_backup",
            "bot_alac",
            "bot_lossless",
            "tidal_client_id",
            "tidal_client_secret",
            "tidal_country",
            "qobuz_user_auth_token",
            "qobuz_app_id",
            "spotify_sp_dc",
            "step_timeout",
            "alac_mode_timeout",
            "download_timeout",
            "album_idle_timeout",
            "max_flood_wait",
            "discovery_enabled",
            "discovery_user",
            "discovery_per_hour",
            "discovery_albums_per_day",
        )
        updates = {k: payload[k] for k in allowed if k in payload}
        for key, (low, high) in LIMITS.items():
            if key in updates:
                try:
                    updates[key] = max(low, min(high, int(updates[key])))
                except (TypeError, ValueError, OverflowError):
                    del updates[key]
        cfg = self.config_mgr.update(**updates)
        if "spotify_sp_dc" in updates:
            self.spotify_auth.invalidate_cache()
        if any(k in updates for k in ("qobuz_user_auth_token", "qobuz_app_id")):
            self.qobuz_client.invalidate_cache()
        if any(k.startswith("discovery_") for k in updates):
            self.discovery.settings_changed()
        if self.telegram_connected():
            await self.harvester.reload_handlers()
            if cfg.archive_channel_id is not None and cfg.archive_channel_id != old_archive:
                self.trigger_scan(force=True)
        self.wake_event.set()
        self.logs.info("setup", "Updated routing and bot configuration.")
        return self.config_mgr.public_summary()

    def rotate_webhook_token(self) -> str:
        token = secrets.token_urlsafe(32)
        self.config_mgr.update(webhook_token=token)
        self.logs.info("setup", "Rotated webhook secret token.")
        return token


def build_app(data_dir: str | Path | None = None, start_telegram: bool = True) -> FastAPI:
    runtime = ArchiverRuntime(data_dir=data_dir, start_telegram=start_telegram)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await runtime.startup()
        try:
            yield
        finally:
            await runtime.shutdown()

    return create_app(runtime, lifespan=lifespan)


app = build_app()

if __name__ == "__main__":
    cfg = app.state.runtime.config_mgr.config
    # Open dashboards and BitChord hold live connections that never end on their own, so a restart
    # must not wait for them.
    uvicorn.run(app, host=cfg.host, port=cfg.port, timeout_graceful_shutdown=3)
