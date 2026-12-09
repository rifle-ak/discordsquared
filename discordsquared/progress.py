"""Backup progress and time-to-completion estimates.

Discord doesn't tell bots how many messages a channel holds, so progress can't be
"messages done / messages total". Instead each channel's remaining work is measured in
*time*: from where our archive of it currently ends (or the channel's creation date) to
its newest message. As we archive, that gap closes. Channels that are busier in some
periods than others make this an estimate, which is why it's shown as approximate.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DISCORD_EPOCH_MS = 1420070400000

log = logging.getLogger("dsq.progress")


def snowflake_seconds(sf: int | str) -> float:
    return ((int(sf) >> 22) + DISCORD_EPOCH_MS) / 1000


def format_duration(seconds: float) -> str:
    seconds = int(max(0, seconds))
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes = rem // 60
    if days:
        return f"{days}d {hours}h"
    if hours:
        return f"{hours}h {minutes:02d}m"
    if minutes:
        return f"{minutes}m"
    return "<1m"


def format_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.1f} TB"


def bar(fraction: float, width: int = 20) -> str:
    filled = int(round(max(0.0, min(1.0, fraction)) * width))
    return "[" + "#" * filled + "-" * (width - filled) + "]"


@dataclass
class _Work:
    start: float
    end: float
    pos: float
    done: bool = False

    @property
    def span(self) -> float:
        return max(0.0, self.end - self.start)

    @property
    def covered(self) -> float:
        if self.done:
            return self.span
        return max(0.0, min(self.pos, self.end) - self.start)


class Progress:
    def __init__(
        self, guild_id: int, status_path: Path | None = None, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.guild_id = guild_id
        self.status_path = status_path
        self.clock = clock
        self.phase = "starting"
        self.phase_detail = ""
        self.work: dict[int, _Work] = {}
        self.messages = 0
        self.files = 0
        self.bytes = 0
        self.members = 0
        self._messages_started: float | None = None
        self._first_fraction = 0.0

    # ---------------------------------------------------------------- updates
    def set_phase(self, phase: str, detail: str = "") -> None:
        self.phase, self.phase_detail = phase, detail
        if phase == "messages" and self._messages_started is None:
            self._messages_started = self.clock()
            self._first_fraction = self.fraction()
        log.info("guild %s: %s%s", self.guild_id, phase, f" ({detail})" if detail else "")

    def add_channel(self, channel_id: int, cursor: int, last_message_id: int) -> None:
        """Register a channel/thread that has messages newer than ``cursor``."""
        start = snowflake_seconds(max(cursor, channel_id))
        end = snowflake_seconds(last_message_id)
        if end <= start:
            end = start
        self.work[channel_id] = _Work(start=start, end=end, pos=start)

    def advance(self, channel_id: int, message_id: int, count: int) -> None:
        w = self.work.get(channel_id)
        if w:
            w.pos = max(w.pos, snowflake_seconds(message_id))
        self.messages += count

    def finish(self, channel_id: int) -> None:
        w = self.work.get(channel_id)
        if w:
            w.done = True

    def add_file(self, size: int) -> None:
        self.files += 1
        self.bytes += size

    # ---------------------------------------------------------------- estimates
    def fraction(self) -> float:
        total = sum(w.span for w in self.work.values())
        if total <= 0:
            done = [w.done for w in self.work.values()]
            return (sum(done) / len(done)) if done else 0.0
        return sum(w.covered for w in self.work.values()) / total

    def eta_seconds(self) -> float | None:
        """Remaining time, from the average rate since the message phase began."""
        if self._messages_started is None:
            return None
        elapsed = self.clock() - self._messages_started
        gained = self.fraction() - self._first_fraction
        if elapsed < 30 or gained < 0.002:
            return None
        return elapsed * (1 - self.fraction()) / gained

    def channels_done(self) -> tuple[int, int]:
        return sum(1 for w in self.work.values() if w.done), len(self.work)

    # ---------------------------------------------------------------- output
    def render(self) -> str:
        if self.phase != "messages":
            extra = f": {self.phase_detail}" if self.phase_detail else ""
            return f"guild {self.guild_id}: {self.phase}{extra}"
        f = self.fraction()
        done, total = self.channels_done()
        eta = self.eta_seconds()
        eta_text = f"~{format_duration(eta)} left" if eta is not None else "estimating time left…"
        return (
            f"guild {self.guild_id}: {bar(f)} ~{f * 100:.1f}% | {done}/{total} channels+threads | "
            f"{self.messages:,} messages | {self.files:,} files ({format_bytes(self.bytes)}) | {eta_text}"
        )

    def status(self) -> dict[str, Any]:
        done, total = self.channels_done()
        eta = self.eta_seconds()
        return {
            "guild_id": str(self.guild_id),
            "phase": self.phase,
            "detail": self.phase_detail,
            "percent": round(self.fraction() * 100, 1) if self.phase == "messages" else None,
            "channels_done": done,
            "channels_total": total,
            "messages_this_pass": self.messages,
            "files_this_pass": self.files,
            "bytes_this_pass": self.bytes,
            "members_this_pass": self.members,
            "eta_seconds": int(eta) if eta is not None else None,
            "eta": format_duration(eta) if eta is not None else None,
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }

    def write_status(self) -> None:
        if not self.status_path:
            return
        tmp = self.status_path.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps(self.status(), indent=2))
            os.replace(tmp, self.status_path)
        except OSError as exc:
            log.debug("could not write status file: %s", exc)

    def report(self) -> None:
        log.info("%s", self.render())
        self.write_status()
