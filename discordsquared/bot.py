"""Long-running daemon: scheduled incremental backups, live capture, nuke alarm, role restore on join."""

from __future__ import annotations

import asyncio
import collections
import json
import logging
import time
from typing import Any

import aiohttp
import discord

from . import api as A
from .backup import BackupEngine
from .blobs import BlobStore
from .config import Settings
from .db import Archive
from .restore import plan as P

log = logging.getLogger("dsq.bot")

# Channels deleted within this long of being created are treated as temporary.
TEMP_CHANNEL_SECONDS = 6 * 3600


def channel_age_seconds(channel_id: int, now: float | None = None) -> float:
    created = ((channel_id >> 22) + 1420070400000) / 1000
    return (time.time() if now is None else now) - created


def next_delay(consecutive_failures: int, interval: int) -> int:
    """Normal interval after a good pass; after a failed one retry soon, backing off
    10 min, 20 min, 40 min, ... but never waiting longer than the normal interval."""
    if consecutive_failures == 0:
        return interval
    return min(interval, 600 * 2 ** (consecutive_failures - 1))


ALERT_WEBHOOK_PREFIXES = ("https://discord.com/api/webhooks/", "https://discordapp.com/api/webhooks/")


def make_client(*, live: bool) -> discord.Client:
    intents = discord.Intents.default()
    intents.members = True  # privileged: needed for member role history
    intents.message_content = True  # privileged: without it message text arrives empty
    intents.presences = False
    return discord.Client(intents=intents, enable_debug_events=live, chunk_guilds_at_startup=False, max_messages=None)


class Daemon:
    def __init__(
        self,
        client: discord.Client,
        settings: Settings,
        archive: Archive,
        blobs: BlobStore,
        *,
        role_restore_jobs: list[int] | None = None,
        alert_webhook: str | None = None,
    ) -> None:
        if alert_webhook and not alert_webhook.startswith(ALERT_WEBHOOK_PREFIXES):
            raise ValueError("DSQ_ALERT_WEBHOOK must be a Discord webhook URL")
        self.client = client
        self.settings = settings
        self.db = archive
        self.blobs = blobs
        self.api = A.Api(client.http)
        self.guilds = set(settings.guilds)
        self.role_jobs_ids = role_restore_jobs or []
        self.role_jobs: dict[int, dict[str, Any]] = {}  # target guild -> job info
        self.alert_webhook = alert_webhook
        self._tasks: set[asyncio.Task] = set()
        self._live_sem = asyncio.Semaphore(16)
        self._deletes: dict[int, collections.deque] = collections.defaultdict(collections.deque)
        self._last_alert: dict[int, float] = {}
        self.session: aiohttp.ClientSession | None = None
        self.engine: BackupEngine | None = None

        client.event(self.on_ready)
        client.event(self.on_socket_raw_receive)

    # ------------------------------------------------------------------ lifecycle
    async def on_ready(self) -> None:
        log.info("logged in as %s (%s); watching %d guild(s)", self.client.user, self.client.user.id, len(self.guilds))
        if self.session is None:
            self.session = aiohttp.ClientSession(headers={"User-Agent": "DiscordSquared-Backup"})
            self.engine = BackupEngine(
                self.api,
                self.db,
                self.blobs,
                self.session,
                max_attachment_bytes=self.settings.max_attachment_bytes,
                download_concurrency=self.settings.download_concurrency,
                channel_concurrency=self.settings.channel_concurrency,
                keep_snapshots=self.settings.keep_snapshots,
                status_dir=self.settings.data_dir,
                progress_every=self.settings.progress_seconds,
            )
            await self._load_role_jobs()
            self._spawn(self._scheduler())
        missing = self.guilds - {g.id for g in self.client.guilds}
        for gid in missing:
            log.error("guild %s: bot is not a member (kicked? wrong id?). Archive is intact; no new data.", gid)

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception():
            log.error("background task failed", exc_info=task.exception())

    async def _scheduler(self) -> None:
        interval = self.settings.interval_minutes * 60
        failures = 0
        while True:
            ok = True
            for gid in sorted(self.guilds):
                if not self.client.get_guild(gid):
                    continue
                try:
                    report = await self.engine.run(gid)
                    if report.get("incomplete"):
                        ok = False
                except discord.HTTPException as exc:
                    ok = False
                    log.error("guild %s: backup failed: HTTP %s %s", gid, exc.status, exc.text)
                except Exception:
                    ok = False
                    log.exception("guild %s: backup failed", gid)
            failures = 0 if ok else failures + 1
            delay = next_delay(failures, interval)
            if not ok:
                log.warning("backup pass didn't finish; retrying in %s min (progress so far is kept)", delay // 60)
            await asyncio.sleep(delay)

    async def close(self) -> None:
        for t in list(self._tasks):
            t.cancel()
        if self.session:
            await self.session.close()

    # ------------------------------------------------------------------ live capture
    async def on_socket_raw_receive(self, raw: Any) -> None:
        if isinstance(raw, (bytes, bytearray)):
            return
        msg = json.loads(raw) if isinstance(raw, str) else raw
        t = msg.get("t")
        d = msg.get("d")
        if not t or not isinstance(d, dict):
            return
        gid = int(d["guild_id"]) if d.get("guild_id") else None
        if t in ("GUILD_MEMBER_ADD",) and gid in self.role_jobs:
            self._spawn(self._restore_member(gid, d))
        if gid not in self.guilds or self.engine is None:
            return
        handler = _LIVE_HANDLERS.get(t)
        if handler:
            self._spawn(self._guarded(handler(self, gid, d), t))

    async def _guarded(self, coro, what: str) -> None:
        async with self._live_sem:
            try:
                await coro
            except Exception:
                log.exception("live capture %s failed", what)

    async def _msg_create(self, gid: int, d: dict) -> None:
        d = {k: v for k, v in d.items() if k not in ("member", "guild_id", "nonce")}
        await self.engine.store_messages(gid, [d])

    async def _msg_update(self, gid: int, d: dict) -> None:
        mid = int(d["id"])
        fields = {k: v for k, v in d.items() if k not in ("id", "channel_id", "guild_id", "member")}
        if not await self.db.apply_edit(mid, fields) and d.get("author"):
            await self.engine.store_messages(gid, [{k: v for k, v in d.items() if k not in ("member", "guild_id")}])

    async def _msg_delete(self, gid: int, d: dict) -> None:
        await self.db.mark_deleted([int(d["id"])])
        self._track_deletes(gid, 1, "messages")

    async def _msg_delete_bulk(self, gid: int, d: dict) -> None:
        ids = [int(i) for i in d.get("ids", [])]
        await self.db.mark_deleted(ids)
        self._track_deletes(gid, len(ids), "messages")

    async def _channel_upsert(self, gid: int, d: dict) -> None:
        kind = "thread" if int(d.get("type", 0)) in A.THREAD_TYPES else "channel"
        await self.db.upsert_channel(gid, d, kind)

    async def _channel_delete(self, gid: int, d: dict) -> None:
        await self.db.mark_channel_gone(int(d["id"]))
        if channel_age_seconds(int(d["id"])) < TEMP_CHANNEL_SECONDS:
            # Join-to-create voice rooms, tickets and similar bot-made channels come and go
            # all day. Deleting one isn't a sign of a nuke.
            log.info("guild %s: short-lived channel %s (#%s) deleted", gid, d.get("id"), d.get("name"))
            self._track_deletes(gid, 1, f"temporary channel #{d.get('name')}")
            return
        log.warning("guild %s: channel %s (#%s) deleted", gid, d.get("id"), d.get("name"))
        self._track_deletes(gid, 50, f"channel #{d.get('name')}")

    async def _thread_delete(self, gid: int, d: dict) -> None:
        await self.db.mark_channel_gone(int(d["id"]))
        self._track_deletes(gid, 5, "thread")

    async def _role_delete(self, gid: int, d: dict) -> None:
        log.warning("guild %s: role %s deleted", gid, d.get("role_id"))
        self._track_deletes(gid, 25, "role")

    async def _member_add(self, gid: int, d: dict) -> None:
        await self.db.upsert_members(gid, [d])
        await self._member_update(gid, d)

    async def _member_remove(self, gid: int, d: dict) -> None:
        await self.db.mark_member_left(gid, int(d["user"]["id"]))

    async def _ban_add(self, gid: int, d: dict) -> None:
        self._track_deletes(gid, 5, "ban")

    async def _member_update(self, gid: int, d: dict) -> None:
        await self.db.upsert_members(gid, [d])
        u = d.get("user") or {}
        await self.db.record_member_roles(
            gid,
            int(u["id"]),
            [int(r) for r in d.get("roles", [])],
            d.get("nick"),
            bool(u.get("bot")),
            u.get("username"),
        )
        await self.db.commit()

    # ------------------------------------------------------------------ nuke alarm
    def _track_deletes(self, gid: int, weight: int, what: str) -> None:
        """Weighted deletions in a 5-minute window. Channel 50, role 25, thread 5, ban 5, message 1."""
        now = time.monotonic()
        q = self._deletes[gid]
        q.append((now, weight))
        while q and now - q[0][0] > 300:
            q.popleft()
        score = sum(w for _, w in q)
        last = self._last_alert.get(gid)
        if score >= 500 and (last is None or now - last > 600):
            self._last_alert[gid] = now
            text = (
                f"⚠️ DiscordSquared: mass deletion in guild {gid} (score {score} in 5 min, latest: {what}). "
                "Archive is append-only and unaffected. Investigate, then restore from a snapshot taken "
                "before the incident."
            )
            log.critical(text)
            # The newest snapshot predates this burst of deletions: pin it before the next
            # scheduled backup records the damage and rotation starts pushing good copies out.
            self._spawn(self._protect_latest(gid))
            if self.alert_webhook and self.session:
                self._spawn(self._alert(text))

    async def _protect_latest(self, gid: int) -> None:
        latest = await self.db.latest_snapshot_summary(gid)
        if latest:
            await self.db.set_protected(latest[0], True)
            log.critical("guild %s: snapshot %s protected from rotation", gid, latest[0])

    async def _alert(self, text: str) -> None:
        try:
            async with self.session.post(
                self.alert_webhook, json={"content": text, "allowed_mentions": {"parse": []}}
            ) as r:
                if r.status >= 300:
                    log.error("alert webhook returned HTTP %s", r.status)
        except aiohttp.ClientError as exc:
            log.error("alert webhook failed: %s", exc)

    # ------------------------------------------------------------------ role restore on rejoin
    async def _load_role_jobs(self) -> None:
        for jid in self.role_jobs_ids:
            job = await self.db.get_job(jid)
            if not job:
                log.error("role restore job %s not found", jid)
                continue
            _, snap_time, snap = await self.db.get_snapshot(job["source_guild_id"], job["snapshot_id"])
            self.role_jobs[job["target_guild_id"]] = {
                "job": jid,
                "source": job["source_guild_id"],
                "as_of": snap_time,
                "roles": await self.db.map_load(jid, "role"),
                "privileged": {int(r["id"]) for r in snap["roles"] if P.is_privileged(r.get("permissions", 0))},
                "managed": {int(r["id"]) for r in snap["roles"] if r.get("managed")},
                "include_privileged": job["options"].get("include_privileged_roles", False),
                "nicks": job["options"].get("restore_nicknames", False),
            }
            log.info("role restore on join active for guild %s (job %s)", job["target_guild_id"], jid)

    async def _restore_member(self, gid: int, d: dict) -> None:
        cfg = self.role_jobs[gid]
        uid = int(d["user"]["id"])
        rec = await self.db.member_roles_for(cfg["source"], uid, cfg["as_of"])
        if not rec:
            return
        roles = set()
        for old in rec["roles"]:
            if old in cfg["managed"] or old not in cfg["roles"]:
                continue
            if old in cfg["privileged"] and not cfg["include_privileged"]:
                log.info("guild %s: %s previously held privileged role %s; not auto-granted", gid, uid, old)
                continue
            roles.add(cfg["roles"][old])
        payload: dict[str, Any] = {}
        if roles:
            payload["roles"] = [str(r) for r in roles | {int(r) for r in d.get("roles", [])}]
        if cfg["nicks"] and rec.get("nick"):
            payload["nick"] = rec["nick"]
        if payload:
            try:
                await self.api.edit_member(gid, uid, payload, "DiscordSquared: restoring roles on rejoin")
                log.info("guild %s: restored %d role(s) to %s", gid, len(roles), uid)
            except discord.HTTPException as exc:
                log.warning("guild %s: role restore for %s failed: HTTP %s", gid, uid, exc.status)


_LIVE_HANDLERS = {
    "MESSAGE_CREATE": Daemon._msg_create,
    "MESSAGE_UPDATE": Daemon._msg_update,
    "MESSAGE_DELETE": Daemon._msg_delete,
    "MESSAGE_DELETE_BULK": Daemon._msg_delete_bulk,
    "CHANNEL_CREATE": Daemon._channel_upsert,
    "CHANNEL_UPDATE": Daemon._channel_upsert,
    "THREAD_CREATE": Daemon._channel_upsert,
    "THREAD_UPDATE": Daemon._channel_upsert,
    "CHANNEL_DELETE": Daemon._channel_delete,
    "THREAD_DELETE": Daemon._thread_delete,
    "GUILD_ROLE_DELETE": Daemon._role_delete,
    "GUILD_MEMBER_UPDATE": Daemon._member_update,
    "GUILD_MEMBER_ADD": Daemon._member_add,
    "GUILD_MEMBER_REMOVE": Daemon._member_remove,
    "GUILD_BAN_ADD": Daemon._ban_add,
}
