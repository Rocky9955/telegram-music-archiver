from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import tempfile
import threading
import time
import urllib.parse
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any


def normalize_bot_username(handle: str) -> str:
    """Normalize a Telegram bot handle to '@username' form."""
    cleaned = (handle or "").strip().lstrip("@").strip()
    return f"@{cleaned}" if cleaned else ""


def bot_username_key(handle: str) -> str:
    """Lowercase username without leading '@' for comparisons."""
    return (handle or "").strip().lstrip("@").strip().lower()


def hash_password(plain: str) -> str:
    """Hash a password with stdlib scrypt (zero extra dependencies)."""
    salt = secrets.token_bytes(16)
    dk = hashlib.scrypt(
        plain.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32
    )
    return f"scrypt${salt.hex()}${dk.hex()}"


def verify_password(plain: str, stored: str) -> bool:
    """Verify a password against a stored scrypt hash in constant time."""
    if not plain or not stored:
        return False
    parts = stored.split("$")
    if len(parts) != 3 or parts[0] != "scrypt":
        return False
    try:
        salt = bytes.fromhex(parts[1])
        expected = bytes.fromhex(parts[2])
    except ValueError:
        return False
    actual = hashlib.scrypt(
        plain.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=len(expected)
    )
    return hmac.compare_digest(actual, expected)


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode((text + pad).encode("ascii"))


def sign_session(username: str, secret: str, ttl_seconds: int = 86400 * 7) -> str:
    """Create a compact HMAC-SHA256 signed session cookie token."""
    payload = {"u": username, "exp": int(time.time()) + ttl_seconds}
    body = _b64url_encode(
        json.dumps(payload, separators=(",", ":")).encode("utf-8")
    )
    sig = _b64url_encode(
        hmac.new(
            secret.encode("utf-8"), body.encode("ascii"), hashlib.sha256
        ).digest()
    )
    return f"{body}.{sig}"


def verify_session(token: str | None, secret: str) -> str | None:
    """Validate a signed session token and return the username if valid."""
    if not token or not secret or "." not in token:
        return None
    parts = token.split(".")
    if len(parts) != 2:
        return None
    body, sig = parts
    expected = _b64url_encode(
        hmac.new(
            secret.encode("utf-8"), body.encode("ascii"), hashlib.sha256
        ).digest()
    )
    if not hmac.compare_digest(sig, expected):
        return None
    try:
        payload = json.loads(_b64url_decode(body).decode("utf-8"))
    except (ValueError, json.JSONDecodeError):
        return None
    if int(payload.get("exp", 0)) < int(time.time()):
        return None
    user = payload.get("u")
    return str(user) if user else None


def _parse_optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _parse_int(value: Any, default: int) -> int:
    try:
        if value is None or value == "":
            return default
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


def _clean_sp_dc(value: Any) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    # Accept either raw cookie value or full "sp_dc=..." header fragment.
    if "sp_dc=" in raw:
        raw = raw.split("sp_dc=", 1)[1]
    if ";" in raw:
        raw = raw.split(";", 1)[0]
    return raw.strip().strip('"').strip("'")


def _clean_listenbrainz_user(value: Any) -> str:
    """Accept a user name or a link to the profile."""
    raw = str(value or "").strip()
    if "listenbrainz.org/user/" in raw:
        raw = urllib.parse.unquote(re.split(r"[/?#]", raw.split("listenbrainz.org/user/", 1)[1], maxsplit=1)[0])
    return raw[:100]


@dataclass
class AppConfig:
    host: str = "0.0.0.0"
    port: int = 8000
    data_dir: str = "./data"

    admin_password_hash: str = ""
    session_secret: str = ""
    webhook_token: str = ""

    telegram_api_id: int = 0
    telegram_api_hash: str = ""
    telegram_phone: str = ""
    telegram_session_string: str = ""

    download_group_1_id: int | None = None  # collected from passively
    download_group_2_id: int | None = None  # where the backup bot is
    requests_channel_id: int | None = None
    archive_channel_id: int | None = None

    bot_backup: str = ""
    use_backup: bool = True  # the switch on the dashboard, for times when the bot is down
    bot_alac: str = ""
    bot_lossless: str = ""

    tidal_client_id: str = ""
    tidal_client_secret: str = ""
    tidal_country: str = "US"

    qobuz_user_auth_token: str = ""
    qobuz_app_id: str = ""
    qobuz_user_display: str = ""

    spotify_sp_dc: str = ""
    spotify_user_display: str = ""

    discovery_enabled: bool = False  # run every night by itself
    discovery_user: str = ""  # ListenBrainz user name; the listening history is public
    discovery_per_hour: int = 100
    discovery_albums_per_day: int = 90  # for each bot; both allow 100
    discovery_manual: str = ""  # "run" or "stop" after the button was pressed, until the time below
    discovery_manual_until: int = 0

    step_timeout: int = 25
    alac_mode_timeout: int = 30
    download_timeout: int = 180
    album_idle_timeout: int = 18
    max_flood_wait: int = 900


class ConfigManager:
    """Thread-safe JSON config store with env bootstrap and atomic writes."""

    def __init__(self, data_dir: str | Path | None = None) -> None:
        self._lock = threading.RLock()
        env_dir = data_dir or os.environ.get("DATA_DIR") or "./data"
        self._data_dir = Path(env_dir).expanduser().resolve()
        self._config_path = self._data_dir / "config.json"
        self._config = AppConfig(data_dir=str(self._data_dir))
        self.load()

    @property
    def data_dir(self) -> Path:
        return self._data_dir

    @property
    def config_path(self) -> Path:
        return self._config_path

    @property
    def session_path(self) -> Path:
        # Telethon appends ".session" automatically when passed the stem, or accepts full path.
        return self._data_dir / "userbot.session"

    @property
    def db_path(self) -> Path:
        return self._data_dir / "archiver.db"

    @property
    def config(self) -> AppConfig:
        with self._lock:
            return self._config

    def load(self) -> AppConfig:
        with self._lock:
            self._data_dir.mkdir(parents=True, exist_ok=True)
            valid_keys = {f.name for f in fields(AppConfig)}
            raw: dict[str, Any] = {}
            dirty = False

            if self._config_path.exists():
                try:
                    loaded = json.loads(self._config_path.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        raw = {k: v for k, v in loaded.items() if k in valid_keys}
                        # The backup bot's setting used to have another name.
                        for key in [k for k in loaded if k.startswith("bot_") and k not in valid_keys]:
                            raw.setdefault("bot_backup", str(loaded[key] or ""))
                            dirty = True
                except (OSError, json.JSONDecodeError):
                    raw = {}

            cfg = AppConfig(**raw)
            cfg.data_dir = str(self._data_dir)

            # Bootstrap defaults from environment when not already set in config.json.
            if env_host := os.environ.get("HOST"):
                cfg.host = env_host.strip()
            if env_port := (os.environ.get("PORT") or os.environ.get("SERVER_PORT")):
                cfg.port = _parse_int(env_port, cfg.port)

            if not cfg.session_secret:
                cfg.session_secret = secrets.token_hex(32)
                dirty = True

            env_webhook = (os.environ.get("WEBHOOK_TOKEN") or "").strip()
            if env_webhook and not raw.get("webhook_token"):
                cfg.webhook_token = env_webhook
                dirty = True
            elif not cfg.webhook_token:
                cfg.webhook_token = secrets.token_urlsafe(32)
                dirty = True

            env_admin_pw = os.environ.get("ADMIN_PASSWORD") or ""
            if env_admin_pw and not cfg.admin_password_hash:
                cfg.admin_password_hash = hash_password(env_admin_pw)
                dirty = True

            if not cfg.telegram_api_id and os.environ.get("TELEGRAM_API_ID"):
                cfg.telegram_api_id = _parse_int(os.environ.get("TELEGRAM_API_ID"), 0)
            if not cfg.telegram_api_hash and os.environ.get("TELEGRAM_API_HASH"):
                cfg.telegram_api_hash = (os.environ.get("TELEGRAM_API_HASH") or "").strip()
            if not cfg.telegram_session_string and os.environ.get("TELEGRAM_SESSION_STRING"):
                cfg.telegram_session_string = (os.environ.get("TELEGRAM_SESSION_STRING") or "").strip()

            for env_key, attr in (
                ("DOWNLOAD_GROUP_1_ID", "download_group_1_id"),
                ("DOWNLOAD_GROUP_2_ID", "download_group_2_id"),
                ("REQUESTS_CHANNEL_ID", "requests_channel_id"),
                ("ARCHIVE_CHANNEL_ID", "archive_channel_id"),
            ):
                if getattr(cfg, attr) is None and os.environ.get(env_key):
                    setattr(cfg, attr, _parse_optional_int(os.environ.get(env_key)))

            for env_key, attr in (
                ("BOT_BACKUP", "bot_backup"),
                ("BOT_ALAC", "bot_alac"),
                ("BOT_LOSSLESS", "bot_lossless"),
            ):
                if env_val := (os.environ.get(env_key) or "").strip():
                    if not raw.get(attr):
                        setattr(cfg, attr, normalize_bot_username(env_val))

            for env_key, attr in (
                ("STEP_TIMEOUT", "step_timeout"),
                ("ALAC_MODE_TIMEOUT", "alac_mode_timeout"),
                ("DOWNLOAD_TIMEOUT", "download_timeout"),
                ("ALBUM_IDLE_TIMEOUT", "album_idle_timeout"),
                ("MAX_FLOOD_WAIT", "max_flood_wait"),
            ):
                if env_val := os.environ.get(env_key):
                    if attr not in raw:
                        setattr(cfg, attr, _parse_int(env_val, getattr(cfg, attr)))

            if not cfg.tidal_client_id and os.environ.get("TIDAL_CLIENT_ID"):
                cfg.tidal_client_id = (os.environ.get("TIDAL_CLIENT_ID") or "").strip()
            if not cfg.tidal_client_secret and os.environ.get("TIDAL_CLIENT_SECRET"):
                cfg.tidal_client_secret = (os.environ.get("TIDAL_CLIENT_SECRET") or "").strip()
            if os.environ.get("TIDAL_COUNTRY") and "tidal_country" not in raw:
                cfg.tidal_country = (os.environ.get("TIDAL_COUNTRY") or "US").strip().upper()[:2] or "US"

            if not cfg.qobuz_user_auth_token and os.environ.get("QOBUZ_USER_AUTH_TOKEN"):
                cfg.qobuz_user_auth_token = (os.environ.get("QOBUZ_USER_AUTH_TOKEN") or "").strip()
            if not cfg.qobuz_app_id and os.environ.get("QOBUZ_APP_ID"):
                cfg.qobuz_app_id = (os.environ.get("QOBUZ_APP_ID") or "").strip()

            if not cfg.spotify_sp_dc and os.environ.get("SPOTIFY_SP_DC"):
                cfg.spotify_sp_dc = _clean_sp_dc(os.environ.get("SPOTIFY_SP_DC"))

            cfg.bot_backup = normalize_bot_username(cfg.bot_backup)
            cfg.bot_alac = normalize_bot_username(cfg.bot_alac)
            cfg.bot_lossless = normalize_bot_username(cfg.bot_lossless)
            cfg.tidal_client_id = (cfg.tidal_client_id or "").strip()
            cfg.tidal_client_secret = (cfg.tidal_client_secret or "").strip()
            cfg.tidal_country = (cfg.tidal_country or "US").strip().upper()[:2] or "US"
            cfg.qobuz_user_auth_token = (cfg.qobuz_user_auth_token or "").strip()
            cfg.qobuz_app_id = (cfg.qobuz_app_id or "").strip()
            cfg.qobuz_user_display = (cfg.qobuz_user_display or "").strip()
            cfg.spotify_sp_dc = _clean_sp_dc(cfg.spotify_sp_dc)
            cfg.spotify_user_display = (cfg.spotify_user_display or "").strip()
            cfg.download_group_1_id = _parse_optional_int(cfg.download_group_1_id)
            cfg.download_group_2_id = _parse_optional_int(cfg.download_group_2_id)
            cfg.requests_channel_id = _parse_optional_int(cfg.requests_channel_id)
            cfg.archive_channel_id = _parse_optional_int(cfg.archive_channel_id)

            self._config = cfg
            if dirty or not self._config_path.exists():
                self.save()
            return cfg

    def save(self) -> None:
        with self._lock:
            self._data_dir.mkdir(parents=True, exist_ok=True)
            data = asdict(self._config)
            fd, tmp_name = tempfile.mkstemp(
                prefix=".config-", suffix=".tmp", dir=str(self._data_dir)
            )
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    json.dump(data, handle, indent=2)
                    handle.write("\n")
                    handle.flush()
                    os.fsync(handle.fileno())
                os.chmod(tmp_name, 0o600)
                os.replace(tmp_name, self._config_path)
            except Exception:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise

    def update(self, **kwargs: Any) -> AppConfig:
        with self._lock:
            valid_keys = {f.name for f in fields(AppConfig)}
            for key, value in kwargs.items():
                if key not in valid_keys:
                    raise KeyError(f"Unknown config key: {key}")
                if key in {
                    "download_group_1_id",
                    "download_group_2_id",
                    "requests_channel_id",
                    "archive_channel_id",
                }:
                    value = _parse_optional_int(value)
                elif key in {"bot_backup", "bot_alac", "bot_lossless"}:
                    value = normalize_bot_username(str(value or ""))
                elif key in {
                    "tidal_client_id",
                    "tidal_client_secret",
                    "qobuz_user_auth_token",
                    "qobuz_app_id",
                    "qobuz_user_display",
                    "spotify_user_display",
                }:
                    value = str(value or "").strip()
                elif key == "spotify_sp_dc":
                    value = _clean_sp_dc(value)
                elif key == "discovery_user":
                    value = _clean_listenbrainz_user(value)
                elif key in {"discovery_enabled", "use_backup"}:
                    value = value is True
                elif key == "tidal_country":
                    value = str(value or "").strip().upper()
                    value = value if re.fullmatch(r"[A-Z]{2}", value) else "US"
                elif key in {
                    "step_timeout",
                    "alac_mode_timeout",
                    "download_timeout",
                    "album_idle_timeout",
                    "max_flood_wait",
                    "discovery_per_hour",
                    "discovery_albums_per_day",
                    "port",
                    "telegram_api_id",
                }:
                    value = _parse_int(value, getattr(self._config, key))
                setattr(self._config, key, value)
            self.save()
            return self._config

    def is_routing_configured(self) -> bool:
        return bool(self.config.archive_channel_id)

    def public_summary(self) -> dict[str, Any]:
        cfg = self.config
        sp_dc_set = bool(cfg.spotify_sp_dc)
        qobuz_set = bool(cfg.qobuz_user_auth_token)
        return {
            "has_admin_password": bool(cfg.admin_password_hash),
            "webhook_token": cfg.webhook_token,
            "telegram_api_id": cfg.telegram_api_id or None,
            "telegram_api_hash": cfg.telegram_api_hash,
            "telegram_api_hash_set": bool(cfg.telegram_api_hash),
            "telegram_phone": cfg.telegram_phone,
            "telegram_session_saved": bool(cfg.telegram_session_string or self.session_path.exists()),
            "download_group_1_id": cfg.download_group_1_id,
            "download_group_2_id": cfg.download_group_2_id,
            "requests_channel_id": cfg.requests_channel_id,
            "archive_channel_id": cfg.archive_channel_id,
            "bot_backup": cfg.bot_backup,
            "use_backup": cfg.use_backup,
            "bot_alac": cfg.bot_alac,
            "bot_lossless": cfg.bot_lossless,
            "tidal_client_id": cfg.tidal_client_id,
            "tidal_client_secret": cfg.tidal_client_secret,
            "tidal_configured": bool(cfg.tidal_client_id and cfg.tidal_client_secret),
            "tidal_country": cfg.tidal_country,
            "qobuz_user_auth_token": cfg.qobuz_user_auth_token,
            "qobuz_app_id": cfg.qobuz_app_id,
            "qobuz_configured": qobuz_set,
            "qobuz_user_display": cfg.qobuz_user_display,
            "spotify_sp_dc": cfg.spotify_sp_dc,
            "spotify_sp_dc_set": sp_dc_set,
            "spotify_configured": sp_dc_set,
            "spotify_user_display": cfg.spotify_user_display,
            "discovery_enabled": cfg.discovery_enabled,
            "discovery_user": cfg.discovery_user,
            "discovery_per_hour": cfg.discovery_per_hour,
            "discovery_albums_per_day": cfg.discovery_albums_per_day,
            "step_timeout": cfg.step_timeout,
            "alac_mode_timeout": cfg.alac_mode_timeout,
            "download_timeout": cfg.download_timeout,
            "album_idle_timeout": cfg.album_idle_timeout,
            "max_flood_wait": cfg.max_flood_wait,
        }
