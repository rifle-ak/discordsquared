"""Backup engine: structure snapshots, incremental message archive, assets, members, bans."""

from __future__ import annotations

import asyncio
import contextvars
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiohttp
import discord

from . import api as A
from .blobs import BlobStore, DownloadError, TooLarge, is_allowed_url
from .db import Archive, utcnow
from .progress import Progress

log = logging.getLogger("dsq.backup")

# Progress of the pass running in this task (unset for live capture, so it isn't counted).
_progress: contextvars.ContextVar[Progress | None] = contextvars.ContextVar("dsq_progress", default=None)


def _prog() -> Progress | None:
    return _progress.get()


def _strip_webhook_secrets(hooks: list[dict]) -> list[dict]:
    # Incoming webhook payloads include their token. Anyone holding it can post as that
    # webhook, so it never goes in the archive.
    keep = ("id", "type", "name", "avatar", "channel_id", "application_id", "source_guild", "source_channel")
    out = []
    for h in hooks:
        item = {k: h.get(k) for k in keep if k in h}
        if h.get("user"):
            item["creator_id"] = h["user"].get("id")
        out.append(item)
    return out


class BackupEngine:
    def __init__(
        self,
        api: A.Api,
        archive: Archive,
        blobs: BlobStore,
        session: aiohttp.ClientSession,
        *,
        max_attachment_bytes: int,
        download_concurrency: int = 6,
        channel_concurrency: int = 4,
        keep_snapshots: int = 0,
        status_dir: Path | None = None,
        progress_every: float = 60,
    ) -> None:
        self.keep_snapshots = keep_snapshots
        self.status_dir = status_dir
        self.progress_every = progress_every
        self.api = api
        self.db = archive
        self.blobs = blobs
        self.session = session
        self.max_bytes = max_attachment_bytes
        self._dl_sem = asyncio.Semaphore(download_concurrency)
        self._ch_sem = asyncio.Semaphore(channel_concurrency)
        self._guild_locks: dict[int, asyncio.Lock] = {}

    # ================================================================== public
    async def run(
        self, guild_id: int, *, messages: bool = True, members: bool = True, full_thread_scan: bool = False
    ) -> dict[str, Any]:
        """One full incremental backup pass. Safe to run repeatedly; only new data is fetched."""
        lock = self._guild_locks.setdefault(guild_id, asyncio.Lock())
        if lock.locked():
            log.info("guild %s: backup already running, skipping", guild_id)
            return {"skipped": True}
        async with lock:
            status = self.status_dir / f"status-{guild_id}.json" if self.status_dir else None
            progress = Progress(guild_id, status)
            _progress.set(progress)
            reporter = asyncio.create_task(self._report_loop(progress))
            try:
                return await self._run(guild_id, progress, messages, members, full_thread_scan)
            finally:
                reporter.cancel()
                progress.write_status()

    async def _report_loop(self, progress: Progress) -> None:
        while True:
            await asyncio.sleep(self.progress_every)
            progress.report()

    async def _run(
        self, guild_id: int, progress: Progress, messages: bool, members: bool, full_thread_scan: bool
    ) -> dict[str, Any]:
        started = utcnow()
        report: dict[str, Any] = {"guild_id": guild_id, "started_at": started, "errors": []}
        bots: list[dict] = []
        if members:
            progress.set_phase("members", "fetching member list")
            report["members"], bots = await self._members(guild_id, report)
        progress.set_phase("snapshot", "saving server structure, emojis and stickers")
        snap_id, new = await self._structure(guild_id, report, bots)
        report["snapshot_id"], report["snapshot_new"] = snap_id, new
        if messages:
            report["messages"] = await self._all_messages(guild_id, report, full_thread_scan)
        await self.db.meta_set(f"last_sweep_started:{guild_id}", started)
        report["finished_at"] = utcnow()
        progress.set_phase("done", f"{progress.messages:,} new messages, {progress.files:,} files")
        log.info("guild %s: backup done: %s", guild_id, {k: v for k, v in report.items() if k != "errors"})
        for err in report["errors"]:
            log.warning("guild %s: %s", guild_id, err)
        return report

    # ================================================================== structure
    async def _optional(self, report: dict, what: str, coro) -> Any:
        try:
            return await coro
        except discord.Forbidden:
            report["errors"].append(f"{what}: missing permission (skipped)")
        except discord.HTTPException as exc:
            report["errors"].append(f"{what}: HTTP {exc.status} {exc.text[:200] if exc.text else ''}")
        return None

    async def _structure(self, guild_id: int, report: dict, bots: list[dict]) -> tuple[int, bool]:
        guild = await self.api.guild(guild_id)
        roles = await self.api.roles(guild_id)
        channels = await self.api.channels(guild_id)
        emojis = await self._optional(report, "emojis", self.api.emojis(guild_id)) or []
        stickers = await self._optional(report, "stickers", self.api.stickers(guild_id)) or []
        sounds = await self._optional(report, "soundboard", self.api.soundboard(guild_id)) or []
        automod = await self._optional(report, "automod rules", self.api.automod_rules(guild_id)) or []
        events = await self._optional(report, "scheduled events", self.api.scheduled_events(guild_id)) or []
        welcome = None
        onboarding = None
        if "WELCOME_SCREEN_ENABLED" in guild.get("features", []) or "COMMUNITY" in guild.get("features", []):
            welcome = await self._optional(report, "welcome screen", self.api.welcome_screen(guild_id))
            onboarding = await self._optional(report, "onboarding", self.api.onboarding(guild_id))
        webhooks = await self._optional(report, "webhooks", self.api.webhooks(guild_id)) or []
        bans = await self._optional(report, "bans", self._bans(guild_id))

        for ch in channels:
            await self.db.upsert_channel(guild_id, ch, "channel")

        await self._structure_assets(guild, roles, emojis, stickers, sounds, events, report)

        data = {
            "format": 1,
            "guild": guild,
            "roles": roles,
            "channels": channels,
            "emojis": emojis,
            "stickers": stickers,
            "soundboard": sounds,
            "automod": automod,
            "scheduled_events": events,
            "welcome_screen": welcome,
            "onboarding": onboarding,
            "webhooks": _strip_webhook_secrets(webhooks),
            "bans": bans if bans is not None else None,
            "bots": sorted(bots, key=lambda b: int(b["id"])),
        }
        summary = {
            "name": guild.get("name"),
            "roles": len(roles),
            "channels": len(channels),
            "emojis": len(emojis),
            "stickers": len(stickers),
            "bans": len(bans) if bans is not None else None,
            "bots": len(bots),
        }
        previous = await self.db.latest_snapshot_summary(guild_id)
        snap_id, new = await self.db.add_snapshot(guild_id, data, summary)
        if new and previous and looks_like_damage(previous[1], summary):
            # The server just lost a big chunk of its structure. Pin the last good snapshot so
            # rotation can never push it out, however many backups run before someone notices.
            await self.db.set_protected(previous[0], True)
            msg = (
                f"structure shrank sharply since snapshot {previous[0]} "
                f"(channels {previous[1].get('channels')} -> {summary['channels']}, roles "
                f"{previous[1].get('roles')} -> {summary['roles']}); snapshot {previous[0]} is now protected"
            )
            log.critical("guild %s: %s", guild_id, msg)
            report["errors"].append(msg)
        if self.keep_snapshots:
            pruned = await self.db.prune_snapshots(guild_id, self.keep_snapshots)
            if pruned:
                log.info("guild %s: rotated out snapshot(s) %s", guild_id, pruned)
                report["pruned_snapshots"] = pruned
        return snap_id, new

    async def _bans(self, guild_id: int) -> list[dict]:
        out: list[dict] = []
        after = 0
        while True:
            page = await self.api.bans_page(guild_id, after)
            if not page:
                break
            for b in page:
                out.append(
                    {"user_id": b["user"]["id"], "username": b["user"].get("username"), "reason": b.get("reason")}
                )
            after = max(int(b["user"]["id"]) for b in page)
            if len(page) < 1000:
                break
        return out

    async def _asset(self, kind: str, ref: str, url: str | None, report: dict) -> None:
        if not url or await self.db.get_asset(kind, ref):
            return
        try:
            async with self._dl_sem:
                blob = await self.blobs.download(self.session, url, max_bytes=self.max_bytes)
            await self.db.put_asset(kind, ref, blob.sha256)
        except DownloadError as exc:
            report["errors"].append(f"asset {kind}:{ref}: {exc}")

    async def _structure_assets(self, guild, roles, emojis, stickers, sounds, events, report) -> None:
        gid = guild["id"]
        jobs = []
        for kind in ("icon", "banner", "splash", "discovery_splash"):
            h = guild.get(kind)
            if h:
                jobs.append(self._asset(f"guild_{kind}", h, A.guild_image_url(kind, gid, h), report))
        for r in roles:
            if r.get("icon"):
                jobs.append(self._asset("role_icon", r["icon"], A.role_icon_url(r["id"], r["icon"]), report))
        for e in emojis:
            jobs.append(self._asset("emoji", e["id"], A.emoji_url(e["id"], e.get("animated", False)), report))
        for s in stickers:
            jobs.append(self._asset("sticker", s["id"], A.sticker_url(s["id"], s.get("format_type", 1)), report))
        for s in sounds:
            jobs.append(self._asset("sound", s["sound_id"], A.sound_url(s["sound_id"]), report))
        for ev in events:
            if ev.get("image"):
                jobs.append(self._asset("event_cover", ev["image"], A.event_cover_url(ev["id"], ev["image"]), report))
        await asyncio.gather(*jobs)

    # ================================================================== members
    async def _members(self, guild_id: int, report: dict) -> tuple[int, list[dict]]:
        count = 0
        bots: list[dict] = []
        after = 0
        sweep_started = utcnow()
        try:
            while True:
                page = await self.api.members_page(guild_id, after)
                if not page:
                    break
                await self.db.upsert_members(guild_id, page)
                if _prog():
                    _prog().members += len(page)
                    _prog().phase_detail = f"{_prog().members:,} members fetched"
                for m in page:
                    u = m["user"]
                    roles = [int(r) for r in m.get("roles", [])]
                    await self.db.record_member_roles(
                        guild_id, int(u["id"]), roles, m.get("nick"), bool(u.get("bot")), u.get("username")
                    )
                    if u.get("bot"):
                        bots.append(
                            {
                                "id": u["id"],
                                "username": u.get("username"),
                                "global_name": u.get("global_name"),
                                "roles": m.get("roles", []),
                            }
                        )
                    count += 1
                await self.db.commit()
                after = max(int(m["user"]["id"]) for m in page)
                if len(page) < 1000:
                    break
        except discord.Forbidden:
            report["errors"].append(
                "members: forbidden. Enable the SERVER MEMBERS privileged intent in the "
                "Developer Portal; member list and role history were not updated"
            )
            return count, bots
        # Only a complete pass can tell us who's gone.
        left = await self.db.mark_unseen_members_left(guild_id, sweep_started)
        if left:
            report["members_left_since_last_pass"] = left
        return count, bots

    # ================================================================== messages
    async def _all_messages(self, guild_id: int, report: dict, full_thread_scan: bool) -> dict[str, int]:
        channels = await self.api.channels(guild_id)
        for ch in channels:
            await self.db.upsert_channel(guild_id, ch, "channel")
        threads = await self._discover_threads(guild_id, channels, report, full_thread_scan)
        seen = {t["id"] for t in threads}
        # Threads we know about but never finished (e.g. a previous run was interrupted).
        threads += [t for t in await self.db.incomplete_threads(guild_id) if t["id"] not in seen]
        targets = [c for c in channels if c.get("type") in A.MESSAGE_CHANNEL_TYPES] + threads
        progress = _prog()
        if progress:
            for ch in targets:
                latest = int(ch["last_message_id"]) if ch.get("last_message_id") else 0
                cursor = await self.db.channel_cursor(int(ch["id"]))
                if latest and cursor < latest:
                    progress.add_channel(int(ch["id"]), cursor, latest)
            progress.set_phase(
                "messages", f"{len(progress.work):,} of {len(targets):,} channels+threads have new messages"
            )
            progress.report()
        stats = {"channels": 0, "new_messages": 0, "skipped_unchanged": 0, "forbidden": 0, "failed": 0}

        async def one(ch: dict) -> None:
            async with self._ch_sem:
                try:
                    n = await self.sweep_channel(guild_id, ch)
                except discord.Forbidden:
                    stats["forbidden"] += 1
                    return
                except discord.NotFound:
                    await self.db.mark_channel_gone(int(ch["id"]))
                    return
                except discord.HTTPException as exc:
                    report["errors"].append(f"channel {ch['id']} ({ch.get('name')}): HTTP {exc.status}")
                    stats["failed"] += 1
                    return
                except A.TRANSIENT_ERRORS as exc:
                    # Kept going after retries ran out. Its cursor is saved, so the retry pass
                    # carries on from where this one stopped.
                    report["errors"].append(f"channel {ch['id']} ({ch.get('name')}): network error {exc!r}")
                    stats["failed"] += 1
                    return
                except Exception:
                    log.exception("guild %s: channel %s failed", guild_id, ch.get("id"))
                    stats["failed"] += 1
                    return
                if n is None:
                    stats["skipped_unchanged"] += 1
                else:
                    stats["channels"] += 1
                    stats["new_messages"] += n

        await asyncio.gather(*(one(c) for c in targets))
        if stats["failed"]:
            report["incomplete"] = True
        if stats["forbidden"]:
            report["errors"].append(
                f"{stats['forbidden']} channel(s)/thread(s) not readable by the bot. Give it View Channel + "
                "Read Message History everywhere (a role with Administrator is simplest)."
            )
        return stats

    async def _discover_threads(self, guild_id: int, channels: list[dict], report: dict, full: bool) -> list[dict]:
        last = await self.db.meta_get(f"last_sweep_started:{guild_id}")
        last_full = await self.db.meta_get(f"last_full_thread_scan:{guild_id}")
        # Once a day, walk every archived thread regardless, to catch anything a
        # permission hiccup made us miss.
        if full or not last_full or (datetime.now(timezone.utc) - _parse(last_full)).total_seconds() > 86400:
            full = True
            last = None
        found: dict[str, dict] = {}
        parents = [c for c in channels if c.get("type") in A.THREAD_PARENT_TYPES]
        if _prog():
            _prog().set_phase("threads", f"scanning {len(parents)} channels for threads")
        scanned = 0
        for t in await self._optional(report, "active threads", self.api.active_threads(guild_id)) or []:
            found[t["id"]] = t
        for ch in parents:
            scanned += 1
            if _prog():
                _prog().phase_detail = f"{scanned}/{len(parents)} channels scanned, {len(found):,} threads found"
            kinds = [False] + ([True] if ch["type"] in (0, 5) else [])
            for private in kinds:
                try:
                    await self._archived(ch["id"], private, last, found)
                except discord.Forbidden:
                    if private:
                        continue  # private archived threads need Manage Threads; not fatal
                    report["errors"].append(f"archived threads of {ch.get('name')}: forbidden")
                except discord.HTTPException as exc:
                    report["errors"].append(f"archived threads of {ch.get('name')}: HTTP {exc.status}")
        for t in found.values():
            await self.db.upsert_channel(guild_id, t, "thread")
        if full:
            await self.db.meta_set(f"last_full_thread_scan:{guild_id}", utcnow())
        return list(found.values())

    async def _archived(self, channel_id: str, private: bool, last_sweep: str | None, found: dict) -> None:
        before: str | None = None
        while True:
            page = await self.api.archived_threads(int(channel_id), private, before)
            threads = page.get("threads", [])
            stop = False
            for t in threads:
                ts = (t.get("thread_metadata") or {}).get("archive_timestamp")
                # Threads archived before our previous sweep began were captured by that sweep.
                if last_sweep and ts and _parse(ts) < _parse(last_sweep):
                    stop = True
                    break
                found[t["id"]] = t
            if stop or not page.get("has_more") or not threads:
                return
            before = threads[-1]["thread_metadata"]["archive_timestamp"]

    async def sweep_channel(self, guild_id: int, ch: dict) -> int | None:
        """Fetch everything newer than our cursor. Returns new count, or None if unchanged."""
        cid = int(ch["id"])
        cursor = await self.db.channel_cursor(cid)
        latest = int(ch["last_message_id"]) if ch.get("last_message_id") else 0
        if latest and cursor >= latest:
            return None
        if not latest and cursor:
            return None
        total = 0
        while True:
            batch = await self.api.messages_after(cid, cursor)
            if not batch:
                break
            await self.store_messages(guild_id, batch)
            cursor = int(batch[-1]["id"])
            await self.db.set_channel_cursor(cid, cursor)
            total += len(batch)
            if _prog():
                _prog().advance(cid, cursor, len(batch))
            if len(batch) < 100:
                break
        if latest:
            # last_message_id may point at a deleted message we'll never see; don't re-check forever.
            await self.db.set_channel_cursor(cid, latest)
        await self._pins(cid)
        if _prog():
            _prog().finish(cid)
        return total

    async def _pins(self, channel_id: int) -> None:
        pinned: set[int] = set()
        before = None
        try:
            while True:
                page = await self.api.pins_page(channel_id, before)
                items = page.get("items", [])
                for it in items:
                    pinned.add(int(it["message"]["id"]))
                if not page.get("has_more") or not items:
                    break
                before = items[-1]["pinned_at"]
        except discord.HTTPException:
            return
        if pinned:
            await self.db.set_pins(channel_id, pinned)

    async def store_messages(self, guild_id: int, batch: list[dict]) -> None:
        """Persist messages and their media. Also used by live capture."""
        await self.db.upsert_messages(guild_id, batch)
        jobs = []
        for m in batch:
            mid = int(m["id"])
            atts = list(m.get("attachments", []))
            for snap in m.get("message_snapshots") or []:  # forwarded messages carry their own files
                atts.extend((snap.get("message") or {}).get("attachments", []))
            for att in atts:
                jobs.append(self._attachment(mid, att))
            for emb in m.get("embeds", []):
                for key in ("image", "thumbnail", "video"):
                    url = (emb.get(key) or {}).get("url")
                    if url and is_allowed_url(url):
                        jobs.append(self._embed_media(url))
            for st in m.get("sticker_items", []):
                jobs.append(
                    self._asset("sticker", st["id"], A.sticker_url(st["id"], st.get("format_type", 1)), {"errors": []})
                )
        if jobs:
            await asyncio.gather(*jobs)

    async def _attachment(self, message_id: int, att: dict) -> None:
        aid = int(att["id"])
        if await self.db.attachment_done(aid):
            return
        size = att.get("size") or 0
        if size > self.max_bytes:
            await self.db.record_attachment(att, message_id, sha256=None, status="too_large")
            return
        try:
            async with self._dl_sem:
                blob = await self.blobs.download(self.session, att["url"], max_bytes=self.max_bytes)
            await self.db.record_attachment(att, message_id, sha256=blob.sha256, status="ok")
            if _prog():
                _prog().add_file(blob.size)
        except TooLarge:
            await self.db.record_attachment(att, message_id, sha256=None, status="too_large")
        except DownloadError as exc:
            await self.db.record_attachment(att, message_id, sha256=None, status="failed", error=str(exc)[:500])

    async def _embed_media(self, url: str) -> None:
        ref = embed_media_ref(url)
        if await self.db.get_asset("embed_media", ref):
            return
        try:
            async with self._dl_sem:
                blob = await self.blobs.download(self.session, url, max_bytes=self.max_bytes)
            await self.db.put_asset("embed_media", ref, blob.sha256)
        except DownloadError:
            pass  # best effort; embed media is secondary


def looks_like_damage(old: dict, new: dict, threshold: float = 0.8) -> bool:
    """True if channels or roles dropped below ``threshold`` of their previous count."""
    for key in ("channels", "roles"):
        before, after = old.get(key) or 0, new.get(key) or 0
        if before >= 5 and after < before * threshold:
            return True
    return False


def embed_media_ref(url: str) -> str:
    # Signed CDN URLs carry expiring query params; key on the stable path only.
    from urllib.parse import urlsplit

    p = urlsplit(url)
    return f"{p.hostname}{p.path}"


def _parse(ts: str) -> datetime:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
