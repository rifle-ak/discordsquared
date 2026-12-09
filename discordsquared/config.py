"""Runtime configuration, read from the environment.

The bot token is deliberately never stored on the Settings object's repr and never logged.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


class ConfigError(RuntimeError):
    pass


def _int_env(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return value


def _guild_list(raw: str | None) -> list[int]:
    if not raw:
        return []
    out = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if not part.isdigit():
            raise ConfigError(f"DSQ_GUILDS contains a non-numeric id: {part!r}")
        out.append(int(part))
    return out


def load_token() -> str:
    """Token from DSQ_TOKEN_FILE (preferred) or DISCORD_TOKEN."""
    token_file = os.environ.get("DSQ_TOKEN_FILE")
    if token_file:
        path = Path(token_file)
        try:
            mode = path.stat().st_mode
        except FileNotFoundError as exc:
            raise ConfigError(f"DSQ_TOKEN_FILE {path} does not exist") from exc
        if os.name == "posix" and mode & 0o077:
            raise ConfigError(f"DSQ_TOKEN_FILE {path} is readable by group/others; run: chmod 600 {path}")
        token = path.read_text(encoding="utf-8").strip()
    else:
        token = os.environ.get("DISCORD_TOKEN", "").strip()
    if not token:
        raise ConfigError("No bot token: set DSQ_TOKEN_FILE or DISCORD_TOKEN")
    return token


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    guilds: list[int] = field(default_factory=list)
    interval_minutes: int = 720
    keep_snapshots: int = 2
    progress_seconds: int = 60
    max_attachment_bytes: int = 500 * 1024 * 1024
    download_concurrency: int = 6
    channel_concurrency: int = 4

    @property
    def db_path(self) -> Path:
        return self.data_dir / "archive.sqlite3"

    @property
    def blob_dir(self) -> Path:
        return self.data_dir / "blobs"

    @classmethod
    def from_env(cls) -> Settings:
        data_dir = Path(os.environ.get("DSQ_DATA_DIR", "./data")).expanduser().resolve()
        return cls(
            data_dir=data_dir,
            guilds=_guild_list(os.environ.get("DSQ_GUILDS")),
            interval_minutes=_int_env("DSQ_INTERVAL_MINUTES", 720),
            keep_snapshots=_int_env("DSQ_KEEP_SNAPSHOTS", 2, minimum=0),
            progress_seconds=_int_env("DSQ_PROGRESS_SECONDS", 60, minimum=5),
            max_attachment_bytes=_int_env("DSQ_MAX_ATTACHMENT_MB", 500) * 1024 * 1024,
            download_concurrency=_int_env("DSQ_DOWNLOAD_CONCURRENCY", 6),
            channel_concurrency=_int_env("DSQ_CHANNEL_CONCURRENCY", 4),
        )

    def ensure_dirs(self) -> None:
        # 0o700: the archive holds private messages; keep other local users out.
        self.data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.blob_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
