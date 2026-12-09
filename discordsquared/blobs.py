"""Content-addressed blob storage and a locked-down CDN downloader.

Blobs are stored as ``blobs/ab/cd/<sha256>``. Identical files (the same meme posted 400
times) are stored once. Names are derived only from the hash, so nothing user-controlled
ever touches a filesystem path.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp

# Only Discord's own CDN. Embeds can point anywhere on the internet; we never fetch those,
# which keeps the backup host from being used as an SSRF proxy or downloading junk.
ALLOWED_HOSTS = frozenset({"cdn.discordapp.com", "media.discordapp.net"})

_SHA_RE = re.compile(r"^[0-9a-f]{64}$")


class DownloadError(Exception):
    pass


class TooLarge(DownloadError):
    pass


def is_allowed_url(url: str) -> bool:
    try:
        parts = urlsplit(url)
    except ValueError:
        return False
    return parts.scheme == "https" and parts.hostname in ALLOWED_HOSTS and parts.port in (None, 443)


@dataclass(frozen=True)
class StoredBlob:
    sha256: str
    size: int


class BlobStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        self._tmp = root / ".tmp"
        self._tmp.mkdir(parents=True, exist_ok=True, mode=0o700)

    def path_for(self, sha256: str) -> Path:
        if not _SHA_RE.match(sha256):
            raise ValueError(f"not a sha256 hex digest: {sha256!r}")
        return self.root / sha256[:2] / sha256[2:4] / sha256

    def exists(self, sha256: str) -> bool:
        return self.path_for(sha256).is_file()

    def read(self, sha256: str) -> bytes:
        return self.path_for(sha256).read_bytes()

    def put_bytes(self, data: bytes) -> StoredBlob:
        sha = hashlib.sha256(data).hexdigest()
        dest = self.path_for(sha)
        if not dest.exists():
            dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            fd, tmp = tempfile.mkstemp(dir=self._tmp)
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(data)
                os.replace(tmp, dest)
            except BaseException:
                Path(tmp).unlink(missing_ok=True)
                raise
        return StoredBlob(sha, len(data))

    def _commit_temp(self, tmp: Path, sha: str) -> None:
        dest = self.path_for(sha)
        if dest.exists():
            tmp.unlink(missing_ok=True)
            return
        dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.replace(tmp, dest)

    def verify(self, sha256: str) -> bool:
        h = hashlib.sha256()
        with self.path_for(sha256).open("rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest() == sha256

    async def download(
        self,
        session: aiohttp.ClientSession,
        url: str,
        *,
        max_bytes: int,
        attempts: int = 4,
    ) -> StoredBlob:
        """Stream ``url`` to disk, hashing as we go. Enforces host allowlist and size cap."""
        if not is_allowed_url(url):
            raise DownloadError(f"refusing to download from non-Discord host: {url}")
        delay = 1.0
        last_exc: Exception | None = None
        for _ in range(attempts):
            try:
                return await self._download_once(session, url, max_bytes)
            except TooLarge:
                raise
            except DownloadError as exc:
                last_exc = exc
                if "HTTP 4" in str(exc) and "HTTP 429" not in str(exc):
                    break  # 403/404: expired or deleted, retrying won't help
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                last_exc = exc
            await asyncio.sleep(delay)
            delay *= 2
        raise DownloadError(f"download failed for {url}: {last_exc}")

    async def _download_once(self, session: aiohttp.ClientSession, url: str, max_bytes: int) -> StoredBlob:
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=60)
        # allow_redirects=False: a redirect could leave the allowlisted hosts.
        async with session.get(url, timeout=timeout, allow_redirects=False) as resp:
            if resp.status != 200:
                raise DownloadError(f"HTTP {resp.status}")
            declared = resp.content_length
            if declared is not None and declared > max_bytes:
                raise TooLarge(f"{declared} bytes exceeds cap of {max_bytes}")
            h = hashlib.sha256()
            size = 0
            fd, tmp_name = tempfile.mkstemp(dir=self._tmp)
            tmp = Path(tmp_name)
            try:
                with os.fdopen(fd, "wb") as fh:
                    async for chunk in resp.content.iter_chunked(1 << 16):
                        size += len(chunk)
                        if size > max_bytes:
                            raise TooLarge(f"exceeds cap of {max_bytes} bytes")
                        h.update(chunk)
                        fh.write(chunk)
                sha = h.hexdigest()
                self._commit_temp(tmp, sha)
                return StoredBlob(sha, size)
            except BaseException:
                tmp.unlink(missing_ok=True)
                raise
