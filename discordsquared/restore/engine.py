"""Restore engine.

Design rules:
- Never delete anything in the target server. Restore only *adds* what is missing.
- Every created object is recorded in restore_map, so an interrupted restore resumes
  with ``--job N`` instead of creating duplicates.
- Message replay never pings anyone (allowed_mentions = none, messages sent silent).
"""

from __future__ import annotations

import asyncio
import io
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import discord

from .. import api as A
from ..blobs import BlobStore
from ..db import Archive
from . import plan as P

log = logging.getLogger("dsq.restore")

REASON = "DiscordSquared restore"
WEBHOOK_NAME = "DiscordSquared Restore"
FILESIZE_BY_TIER = {0: 10 * 1024 * 1024, 1: 10 * 1024 * 1024, 2: 50 * 1024 * 1024, 3: 100 * 1024 * 1024}

ALL_COMPONENTS = (
    "settings",
    "roles",
    "emojis",
    "stickers",
    "sounds",
    "channels",
    "automod",
    "events",
    "welcome",
    "onboarding",
    "bans",
    "member_roles",
    "messages",
)


@dataclass
class RestoreOptions:
    components: set[str] = field(default_factory=lambda: set(ALL_COMPONENTS))
    channel_filter: set[int] | None = None  # old channel ids (threads follow their parent)
    # The moment just before the incident (ISO UTC). Messages deleted after it are brought
    # back, and member roles are restored as they were at that time.
    before: str | None = None
    deleted_policy: str = "after-cutoff"  # after-cutoff | all | none
    existing_channel_messages: str = "deleted"  # deleted | all | none
    timestamps: str = "daily"  # daily | inline | none
    include_privileged_roles: bool = False
    restore_nicknames: bool = False
    dry_run: bool = False

    def to_json(self) -> dict[str, Any]:
        d = self.__dict__.copy()
        d["components"] = sorted(self.components)
        d["channel_filter"] = sorted(self.channel_filter) if self.channel_filter else None
        return d


@dataclass
class Report:
    created: dict[str, int] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    manual: list[str] = field(default_factory=list)
    messages_sent: int = 0
    messages_skipped: int = 0

    def bump(self, key: str, n: int = 1) -> None:
        self.created[key] = self.created.get(key, 0) + n

    def warn(self, msg: str) -> None:
        log.warning(msg)
        self.warnings.append(msg)


class RestoreEngine:
    def __init__(
        self,
        client: discord.Client,
        archive: Archive,
        blobs: BlobStore,
        *,
        source_guild: int,
        target_guild: int,
        snapshot_id: int | None,
        options: RestoreOptions,
        job_id: int | None = None,
        channel_concurrency: int = 3,
    ) -> None:
        self.client = client
        self.api = A.Api(client.http)
        self.db = archive
        self.blobs = blobs
        self.src = source_guild
        self.dst = target_guild
        self.snapshot_id = snapshot_id
        self.opt = options
        self.job_id = job_id
        self.report = Report()
        self.maps = P.IdMaps()
        self._fake = -1
        self._ch_sem = asyncio.Semaphore(channel_concurrency)
        self._webhooks: dict[int, discord.Webhook] = {}
        self._wh_lock = asyncio.Lock()

    # ================================================================== bookkeeping
    def _fake_id(self) -> int:
        self._fake -= 1
        return self._fake

    async def _remember(self, kind: str, old: int, new: int) -> None:
        if hasattr(self.maps, kind):
            getattr(self.maps, kind)[old] = new
        if not self.opt.dry_run and self.job_id is not None:
            await self.db.map_put(self.job_id, kind, old, new)

    async def _load_maps(self) -> None:
        if self.job_id is None:
            return
        for kind in ("role", "channel", "emoji", "tag"):
            getattr(self.maps, kind).update(await self.db.map_load(self.job_id, kind))

    # ================================================================== entry point
    async def run(self) -> Report:
        if self.snapshot_id is None and self.opt.before:
            self.snapshot_id = await self.db.snapshot_id_before(self.src, self.opt.before)
        snap_id, snap_time, snap = await self.db.get_snapshot(self.src, self.snapshot_id)
        self.snap = snap
        # Without an explicit incident time, fall back to when this snapshot was last confirmed.
        self.cutoff = self.opt.before or snap_time
        if self.job_id is None and not self.opt.dry_run:
            self.job_id = await self.db.create_job(self.src, self.dst, snap_id, self.opt.to_json())
        await self._load_maps()
        log.info(
            "restore job %s: snapshot %s (%s) of %s -> guild %s%s",
            self.job_id,
            snap_id,
            snap_time,
            self.src,
            self.dst,
            " [DRY RUN]" if self.opt.dry_run else "",
        )

        await self._check_target()
        c = self.opt.components
        try:
            if "settings" in c:
                await self._settings_basic()
            if "roles" in c:
                await self._roles()
            else:
                self._identity_roles()
            if "emojis" in c:
                await self._emojis()
            if "stickers" in c:
                await self._stickers()
            if "sounds" in c:
                await self._sounds()
            if "channels" in c:
                await self._channels()
            else:
                self._identity_channels()
            if "automod" in c:
                await self._automod()
            if "events" in c:
                await self._events()
            if "welcome" in c:
                await self._welcome()
            if "onboarding" in c:
                await self._onboarding()
            if "bans" in c:
                await self._bans()
            if "member_roles" in c:
                await self._member_roles()
            if "messages" in c:
                await self._messages()
            self._manual_followups()
        except BaseException:
            if self.job_id and not self.opt.dry_run:
                await self.db.set_job_status(self.job_id, "interrupted")
            raise
        if self.job_id and not self.opt.dry_run:
            await self.db.set_job_status(self.job_id, "done")
        return self.report

    async def _check_target(self) -> None:
        g = await self.api.guild(self.dst)
        self.target = g
        self.tier = int(g.get("premium_tier", 0))
        self.filesize_limit = FILESIZE_BY_TIER.get(self.tier, FILESIZE_BY_TIER[0])
        me = await self.api.member(self.dst, self.client.user.id)
        roles = {r["id"]: r for r in await self.api.roles(self.dst)}
        self.target_roles = roles
        perms = int(roles[str(self.dst)]["permissions"])
        for rid in me.get("roles", []):
            r = roles.get(rid)
            if r:
                perms |= int(r["permissions"])
        if not perms & P.P_ADMIN and str(g.get("owner_id")) != str(self.client.user.id):
            raise PermissionError(
                "The bot needs the Administrator permission in the target server to restore it "
                "(creating channels with arbitrary permission overwrites requires it). Grant it, "
                "restore, then remove it if you like."
            )
        self.target_channels = {int(ch["id"]): ch for ch in await self.api.channels(self.dst)}
        self.same_guild = self.src == self.dst

    # ================================================================== settings
    async def _asset_bytes(self, kind: str, ref: str | None) -> bytes | None:
        if not ref:
            return None
        sha = await self.db.get_asset(kind, str(ref))
        if not sha or not self.blobs.exists(sha):
            return None
        return self.blobs.read(sha)

    async def _settings_basic(self) -> None:
        g = self.snap["guild"]
        payload: dict[str, Any] = {}
        for key in (
            "name",
            "description",
            "verification_level",
            "default_message_notifications",
            "explicit_content_filter",
            "afk_timeout",
            "preferred_locale",
            "system_channel_flags",
            "premium_progress_bar_enabled",
        ):
            if g.get(key) is not None and g.get(key) != self.target.get(key):
                payload[key] = g[key]
        for kind in ("icon", "banner", "splash", "discovery_splash"):
            if g.get(kind) and g.get(kind) != self.target.get(kind):
                data = await self._asset_bytes(f"guild_{kind}", g[kind])
                if data:
                    payload[kind] = A.data_uri(data)
        if not payload:
            return
        await self._edit_guild(payload, "server settings")

    async def _edit_guild(self, payload: dict, what: str) -> None:
        if self.opt.dry_run:
            log.info("[dry] edit guild (%s): %s", what, sorted(payload))
            return
        try:
            self.target = await self.api.edit_guild(self.dst, payload, REASON)
            self.report.bump("settings")
        except discord.HTTPException as exc:
            # Banners/splashes need boosts; retry without image fields before giving up.
            images = [k for k in ("banner", "splash", "discovery_splash") if k in payload]
            if images:
                for k in images:
                    payload.pop(k)
                self.report.warn(f"{what}: {', '.join(images)} need server boosts; skipped")
                if payload:
                    await self._edit_guild(payload, what)
                return
            self.report.warn(f"{what}: HTTP {exc.status} {exc.text}")

    async def _settings_channels(self) -> None:
        """Channel-referencing settings, and Community, once channels exist."""
        g = self.snap["guild"]
        payload: dict[str, Any] = {}
        for key in (
            "afk_channel_id",
            "system_channel_id",
            "rules_channel_id",
            "public_updates_channel_id",
            "safety_alerts_channel_id",
        ):
            if g.get(key):
                new = self.maps.channel.get(int(g[key]))
                if new:
                    payload[key] = str(new)
        want_community = "COMMUNITY" in g.get("features", [])
        have_community = "COMMUNITY" in self.target.get("features", [])
        if (
            want_community
            and not have_community
            and payload.get("rules_channel_id")
            and payload.get("public_updates_channel_id")
        ):
            payload["features"] = sorted(set(self.target.get("features", [])) | {"COMMUNITY"})
            # Community requires these minimums.
            payload.setdefault("verification_level", max(1, int(g.get("verification_level", 1))))
            payload.setdefault("explicit_content_filter", 2)
        if payload:
            await self._edit_guild(payload, "channel settings / community")

    # ================================================================== roles
    def _identity_roles(self) -> None:
        for r in self.snap["roles"]:
            if str(r["id"]) in self.target_roles:
                self.maps.role[int(r["id"])] = int(r["id"])
        self.maps.role[self.src] = self.dst

    async def _roles(self) -> None:
        self.maps.role[self.src] = self.dst
        if self.same_guild:
            self._identity_roles()
        everyone = next((r for r in self.snap["roles"] if int(r["id"]) == self.src), None)
        if everyone and not self.same_guild and not self.opt.dry_run:
            ev_perms = str(everyone.get("permissions", "0"))
            if ev_perms != self.target_roles[str(self.dst)]["permissions"]:
                await self._try(
                    self.api.edit_role(self.dst, self.dst, {"permissions": ev_perms}, REASON), "@everyone permissions"
                )

        # Bot-managed roles appear when the bot is re-invited; map them if already present.
        for r in self.snap["roles"]:
            bot_id = (r.get("tags") or {}).get("bot_id")
            if r.get("managed") and int(r["id"]) not in self.maps.role:
                match = next(
                    (t for t in self.target_roles.values() if bot_id and (t.get("tags") or {}).get("bot_id") == bot_id),
                    None,
                )
                if match:
                    await self._remember("role", int(r["id"]), int(match["id"]))

        for r in P.roles_to_create(self.snap["roles"], self.src):
            old = int(r["id"])
            if old in self.maps.role:
                continue
            payload = P.role_payload(r)
            if r.get("icon") and self.tier >= 2:
                data = await self._asset_bytes("role_icon", r["icon"])
                if data:
                    payload["icon"] = A.data_uri(data)
            if self.opt.dry_run:
                log.info("[dry] create role %r", r["name"])
                self.maps.role[old] = self._fake_id()
                self.report.bump("roles")
                continue
            try:
                new = await self.api.create_role(self.dst, payload, REASON)
            except discord.HTTPException as exc:
                if "icon" in payload:
                    payload.pop("icon")
                    try:
                        new = await self.api.create_role(self.dst, payload, REASON)
                    except discord.HTTPException as exc2:
                        self.report.warn(f"role {r['name']!r}: HTTP {exc2.status} {exc2.text}")
                        continue
                else:
                    self.report.warn(f"role {r['name']!r}: HTTP {exc.status} {exc.text}")
                    continue
            await self._remember("role", old, int(new["id"]))
            self.report.bump("roles")

        await self._role_positions()

    async def _role_positions(self) -> None:
        """Roles are created top-down, so they already land in the right relative order. This
        pass tidies exact positions in a fresh server. In the original server we leave the
        existing hierarchy alone and just say where the new roles ended up."""
        if self.opt.dry_run:
            return
        if self.same_guild:
            if not self.report.created.get("roles"):
                return
            self.report.manual.append(
                "Recreated roles were added at the bottom of the role list (in their original relative "
                "order). Drag them into place in Server Settings -> Roles."
            )
            return
        roles = {r["id"]: r for r in await self.api.roles(self.dst)}
        me = await self.api.member(self.dst, self.client.user.id)
        top = max((roles[r]["position"] for r in me.get("roles", []) if r in roles), default=0)
        ordered = sorted(
            [
                r
                for r in self.snap["roles"]
                if int(r["id"]) != self.src and not r.get("managed") and int(r["id"]) in self.maps.role
            ],
            key=lambda r: (r.get("position", 0), int(r["id"])),
        )
        if len(ordered) >= top:
            self.report.manual.append(
                "Move the DiscordSquared bot's role to the top of the role list, then re-run with --job "
                "to fix role ordering."
            )
            return
        positions = [{"id": str(self.maps.role[int(r["id"])]), "position": i} for i, r in enumerate(ordered, 1)]
        await self._try(self.api.role_positions(self.dst, positions, REASON), "role ordering")

    # ================================================================== expressions
    async def _emojis(self) -> None:
        existing = {}
        if self.same_guild:
            existing = {int(e["id"]) for e in await self.api.emojis(self.dst)}
        full = {"static": False, "animated": False}
        for e in self.snap.get("emojis", []):
            old = int(e["id"])
            if old in self.maps.emoji:
                continue
            if old in existing:
                self.maps.emoji[old] = old
                continue
            kind = "animated" if e.get("animated") else "static"
            if full[kind]:
                continue
            data = await self._asset_bytes("emoji", e["id"])
            if not data:
                self.report.warn(f"emoji :{e['name']}: image not in backup")
                continue
            roles = [str(self.maps.role[int(r)]) for r in e.get("roles", []) if int(r) in self.maps.role]
            if self.opt.dry_run:
                self.maps.emoji[old] = self._fake_id()
                self.report.bump("emojis")
                continue
            try:
                new = await self.api.create_emoji(
                    self.dst, {"name": e["name"], "image": A.data_uri(data), "roles": roles}, REASON
                )
            except discord.HTTPException as exc:
                if exc.code == 30008:
                    full[kind] = True
                    self.report.warn(f"{kind} emoji slots full at this boost level; remaining {kind} emojis skipped")
                else:
                    self.report.warn(f"emoji :{e['name']}: HTTP {exc.status} {exc.text}")
                continue
            await self._remember("emoji", old, int(new["id"]))
            self.report.bump("emojis")

    async def _stickers(self) -> None:
        existing = set()
        if self.same_guild:
            existing = {int(s["id"]) for s in await self.api.stickers(self.dst)}
        for s in self.snap.get("stickers", []):
            old = int(s["id"])
            if old in existing or await self._mapped("sticker", old):
                continue
            if s.get("format_type") == 3:
                self.report.warn(f"sticker {s['name']!r} is Lottie (Discord-only format); can't be re-uploaded")
                continue
            data = await self._asset_bytes("sticker", s["id"])
            if not data:
                self.report.warn(f"sticker {s['name']!r}: image not in backup")
                continue
            if self.opt.dry_run:
                self.report.bump("stickers")
                continue
            ext = "gif" if s.get("format_type") == 4 else "png"
            try:
                new = await self.api.create_sticker(
                    self.dst,
                    s["name"],
                    s.get("description") or "",
                    s.get("tags") or "⭐",
                    data,
                    f"sticker.{ext}",
                    REASON,
                )
            except discord.HTTPException as exc:
                if exc.code == 30039:
                    self.report.warn("sticker slots full at this boost level; remaining stickers skipped")
                    return
                self.report.warn(f"sticker {s['name']!r}: HTTP {exc.status} {exc.text}")
                continue
            await self._remember("sticker", old, int(new["id"]))
            self.report.bump("stickers")

    async def _mapped(self, kind: str, old: int) -> bool:
        if self.job_id is None or self.opt.dry_run:
            return False
        return await self.db.map_get(self.job_id, kind, old) is not None

    async def _sounds(self) -> None:
        existing = set()
        if self.same_guild:
            existing = {int(s["sound_id"]) for s in await self.api.soundboard(self.dst)}
        for s in self.snap.get("soundboard", []):
            old = int(s["sound_id"])
            if old in existing or await self._mapped("sound", old):
                continue
            data = await self._asset_bytes("sound", s["sound_id"])
            if not data:
                self.report.warn(f"sound {s['name']!r}: audio not in backup")
                continue
            payload: dict[str, Any] = {"name": s["name"], "sound": A.data_uri(data), "volume": s.get("volume", 1)}
            if s.get("emoji_id") and int(s["emoji_id"]) in self.maps.emoji:
                payload["emoji_id"] = str(self.maps.emoji[int(s["emoji_id"])])
            elif s.get("emoji_name"):
                payload["emoji_name"] = s["emoji_name"]
            if self.opt.dry_run:
                self.report.bump("sounds")
                continue
            try:
                new = await self.api.create_sound(self.dst, payload, REASON)
            except discord.HTTPException as exc:
                self.report.warn(f"sound {s['name']!r}: HTTP {exc.status} {exc.text}")
                continue
            await self._remember("sound", old, int(new["sound_id"]))
            self.report.bump("sounds")

    # ================================================================== channels
    def _wanted_channels(self) -> list[dict]:
        chans = self.snap["channels"]
        if not self.opt.channel_filter:
            return chans
        wanted = set(self.opt.channel_filter)
        # Bring along the categories of selected channels so they land in the right place.
        for c in chans:
            if int(c["id"]) in wanted and c.get("parent_id"):
                wanted.add(int(c["parent_id"]))
        return [c for c in chans if int(c["id"]) in wanted]

    def _identity_channels(self) -> None:
        for c in self.snap["channels"]:
            if int(c["id"]) in self.target_channels:
                self.maps.channel[int(c["id"])] = int(c["id"])

    async def _channels(self) -> None:
        if self.same_guild:
            self._identity_channels()
        cats, rest = P.ordered_channels(self._wanted_channels())
        await self._create_channels(cats)
        normal = [c for c in rest if int(c["type"]) not in P.COMMUNITY_ONLY_TYPES]
        community_only = [c for c in rest if int(c["type"]) in P.COMMUNITY_ONLY_TYPES]
        await self._create_channels(normal)
        if "settings" in self.opt.components:
            await self._settings_channels()
        await self._create_channels(community_only)
        await self._channel_positions()

    async def _create_channels(self, chans: list[dict]) -> None:
        community = "COMMUNITY" in self.target.get("features", [])
        for ch in chans:
            old = int(ch["id"])
            if old in self.maps.channel:
                continue
            payload, notes = P.channel_payload(
                ch, self.maps, old_guild=self.src, new_guild=self.dst, tier=self.tier, community=community
            )
            for n in notes:
                self.report.warn(f"#{ch['name']}: {n}")
            if self.opt.dry_run:
                log.info("[dry] create channel #%s (type %s)", ch["name"], payload["type"])
                self.maps.channel[old] = self._fake_id()
                self.report.bump("channels")
                continue
            new = await self._create_channel_resilient(ch, payload)
            if not new:
                continue
            await self._remember("channel", old, int(new["id"]))
            self.target_channels[int(new["id"])] = new
            self.report.bump("channels")
            await self._map_tags(ch, new)
            flags = int(ch.get("flags", 0)) & (1 << 4)  # REQUIRE_TAG on forums
            if flags:
                await self._try(self.api.edit_channel(int(new["id"]), {"flags": flags}, REASON), "forum flags")

    async def _create_channel_resilient(self, ch: dict, payload: dict) -> dict | None:
        try:
            return await self.api.create_channel(self.dst, payload, REASON)
        except discord.HTTPException as exc:
            first = exc
        # Common failure: member overwrites for users not in this server. Retry with roles only.
        if any(o["type"] == 1 for o in payload.get("permission_overwrites", [])):
            payload = {
                **payload,
                "permission_overwrites": [o for o in payload["permission_overwrites"] if o["type"] == 0],
            }
            try:
                created = await self.api.create_channel(self.dst, payload, REASON)
                self.report.warn(f"#{ch['name']}: per-member permission overwrites dropped (members not present)")
                return created
            except discord.HTTPException as exc:
                first = exc
        self.report.warn(f"#{ch['name']}: could not create: HTTP {first.status} {first.text}")
        return None

    async def _map_tags(self, old_ch: dict, new_ch: dict) -> None:
        new_by_name = {t["name"]: int(t["id"]) for t in new_ch.get("available_tags", []) or []}
        for t in old_ch.get("available_tags", []) or []:
            if t["name"] in new_by_name:
                await self._remember("tag", int(t["id"]), new_by_name[t["name"]])

    async def _channel_positions(self) -> None:
        if self.opt.dry_run:
            return
        cats, rest = P.ordered_channels(self._wanted_channels())
        positions = []
        for c in cats + rest:
            new = self.maps.channel.get(int(c["id"]))
            if new and new > 0:
                item: dict[str, Any] = {"id": str(new), "position": c.get("position", 0)}
                if c.get("parent_id") and int(c["parent_id"]) in self.maps.channel:
                    item["parent_id"] = str(self.maps.channel[int(c["parent_id"])])
                positions.append(item)
        if positions:
            await self._try(self.api.channel_positions(self.dst, positions, REASON), "channel ordering")

    # ================================================================== misc server config
    async def _automod(self) -> None:
        for rule in self.snap.get("automod", []):
            old = int(rule["id"])
            if await self._mapped("automod", old):
                continue
            actions = []
            for a in rule.get("actions", []):
                a = {"type": a["type"], "metadata": dict(a.get("metadata") or {})}
                if a["metadata"].get("channel_id"):
                    new = self.maps.channel.get(int(a["metadata"]["channel_id"]))
                    if not new:
                        continue
                    a["metadata"]["channel_id"] = str(new)
                actions.append(a)
            payload = {
                "name": rule["name"],
                "event_type": rule["event_type"],
                "trigger_type": rule["trigger_type"],
                "trigger_metadata": rule.get("trigger_metadata") or {},
                "actions": actions,
                "enabled": rule.get("enabled", True),
                "exempt_roles": [
                    str(self.maps.role[int(r)]) for r in rule.get("exempt_roles", []) if int(r) in self.maps.role
                ],
                "exempt_channels": [
                    str(self.maps.channel[int(c)])
                    for c in rule.get("exempt_channels", [])
                    if int(c) in self.maps.channel
                ],
            }
            if self.opt.dry_run:
                self.report.bump("automod")
                continue
            try:
                new = await self.api.create_automod_rule(self.dst, payload, REASON)
            except discord.HTTPException as exc:
                self.report.warn(f"automod rule {rule['name']!r}: HTTP {exc.status} {exc.text}")
                continue
            await self._remember("automod", old, int(new["id"]))
            self.report.bump("automod")

    async def _events(self) -> None:
        now = datetime.now(timezone.utc)
        for ev in self.snap.get("scheduled_events", []):
            old = int(ev["id"])
            if ev.get("status") != 1 or await self._mapped("event", old):
                continue
            start = datetime.fromisoformat(ev["scheduled_start_time"].replace("Z", "+00:00"))
            if start <= now:
                continue
            payload: dict[str, Any] = {
                k: ev[k]
                for k in (
                    "name",
                    "description",
                    "scheduled_start_time",
                    "scheduled_end_time",
                    "entity_type",
                    "entity_metadata",
                    "recurrence_rule",
                )
                if ev.get(k)
            }
            payload["privacy_level"] = 2
            if ev.get("channel_id"):
                new = self.maps.channel.get(int(ev["channel_id"]))
                if not new:
                    continue
                payload["channel_id"] = str(new)
            img = await self._asset_bytes("event_cover", ev.get("image"))
            if img:
                payload["image"] = A.data_uri(img)
            if self.opt.dry_run:
                self.report.bump("events")
                continue
            try:
                new_ev = await self.api.create_scheduled_event(self.dst, payload, REASON)
            except discord.HTTPException as exc:
                self.report.warn(f"event {ev['name']!r}: HTTP {exc.status} {exc.text}")
                continue
            await self._remember("event", old, int(new_ev["id"]))
            self.report.bump("events")

    def _emoji_ref(self, emoji_id: Any, emoji_name: Any) -> dict:
        if emoji_id and int(emoji_id) in self.maps.emoji:
            return {"emoji_id": str(self.maps.emoji[int(emoji_id)])}
        if emoji_name and not emoji_id:
            return {"emoji_name": emoji_name}
        return {}

    async def _welcome(self) -> None:
        ws = self.snap.get("welcome_screen")
        if not ws:
            return
        chans = []
        for wc in ws.get("welcome_channels", []):
            new = self.maps.channel.get(int(wc["channel_id"]))
            if new:
                chans.append(
                    {
                        "channel_id": str(new),
                        "description": wc.get("description", ""),
                        **self._emoji_ref(wc.get("emoji_id"), wc.get("emoji_name")),
                    }
                )
        payload = {
            "description": ws.get("description"),
            "welcome_channels": chans,
            "enabled": "WELCOME_SCREEN_ENABLED" in self.snap["guild"].get("features", []),
        }
        if self.opt.dry_run:
            return
        await self._try(self.api.edit_welcome_screen(self.dst, payload, REASON), "welcome screen")

    async def _onboarding(self) -> None:
        ob = self.snap.get("onboarding")
        if not ob or not ob.get("prompts"):
            return
        prompts = []
        for p in ob["prompts"]:
            opts = []
            for o in p.get("options", []):
                opt = {
                    "title": o.get("title"),
                    "description": o.get("description"),
                    "channel_ids": [
                        str(self.maps.channel[int(c)]) for c in o.get("channel_ids", []) if int(c) in self.maps.channel
                    ],
                    "role_ids": [
                        str(self.maps.role[int(r)]) for r in o.get("role_ids", []) if int(r) in self.maps.role
                    ],
                }
                em = o.get("emoji") or {}
                opt.update(self._emoji_ref(em.get("id"), em.get("name")))
                if opt["channel_ids"] or opt["role_ids"]:
                    opts.append(opt)
            if opts:
                prompts.append(
                    {
                        "title": p["title"],
                        "options": opts,
                        "single_select": p.get("single_select"),
                        "required": p.get("required"),
                        "in_onboarding": p.get("in_onboarding"),
                        "type": p.get("type", 0),
                    }
                )
        payload = {
            "prompts": prompts,
            "default_channel_ids": [
                str(self.maps.channel[int(c)]) for c in ob.get("default_channel_ids", []) if int(c) in self.maps.channel
            ],
            "enabled": ob.get("enabled", False),
            "mode": ob.get("mode", 0),
        }
        if self.opt.dry_run:
            return
        await self._try(self.api.edit_onboarding(self.dst, payload, REASON), "onboarding")

    # ================================================================== people
    async def _bans(self) -> None:
        bans = self.snap.get("bans")
        if bans is None:
            self.report.warn("snapshot has no ban list (bot lacked Ban Members at backup time)")
            return
        ids = [int(b["user_id"]) for b in bans]
        if self.opt.dry_run:
            self.report.bump("bans", len(ids))
            return
        for i in range(0, len(ids), 200):
            chunk = ids[i : i + 200]
            try:
                res = await self.api.bulk_ban(self.dst, chunk, REASON + " (ban list)")
                self.report.bump("bans", len(res.get("banned_users", [])))
            except discord.HTTPException as exc:
                self.report.warn(f"bulk ban batch {i // 200}: HTTP {exc.status} {exc.text}")

    def _role_is_privileged(self, old_role_id: int) -> bool:
        r = next((r for r in self.snap["roles"] if int(r["id"]) == old_role_id), None)
        return bool(r) and P.is_privileged(r.get("permissions", 0))

    async def _member_roles(self) -> None:
        history = await self.db.member_roles_as_of(self.src, self.cutoff)
        if not history:
            self.report.warn("no member role history in archive (enable the Server Members intent)")
            return
        managed = {int(r["id"]) for r in self.snap["roles"] if r.get("managed")}
        privileged_holders: list[str] = []
        after = 0
        while True:
            page = await self.api.members_page(self.dst, after)
            if not page:
                break
            for m in page:
                uid = int(m["user"]["id"])
                rec = history.get(uid)
                if rec:
                    await self._apply_member(m, rec, managed, privileged_holders)
            after = max(int(m["user"]["id"]) for m in page)
            if len(page) < 1000:
                break
        if privileged_holders:
            self.report.manual.append(
                "These members previously held roles with moderation/admin permissions. They were NOT "
                "auto-granted (re-run with --include-privileged-roles, or grant by hand after review): "
                + ", ".join(privileged_holders[:100])
                + (" …" if len(privileged_holders) > 100 else "")
            )

    async def _apply_member(self, member: dict, rec: dict, managed: set[int], privileged_holders: list[str]) -> bool:
        current = {int(r) for r in member.get("roles", [])}
        add = set()
        held_priv = False
        for old in rec["roles"]:
            if old in managed or old not in self.maps.role:
                continue
            if self._role_is_privileged(old) and not self.opt.include_privileged_roles:
                held_priv = True
                continue
            add.add(self.maps.role[old])
        if held_priv:
            privileged_holders.append(f"{rec.get('username') or member['user']['id']} ({member['user']['id']})")
        add -= current
        payload: dict[str, Any] = {}
        if add:
            payload["roles"] = [str(r) for r in current | add]
        if self.opt.restore_nicknames and rec.get("nick") and member.get("nick") != rec["nick"]:
            payload["nick"] = rec["nick"]
        if not payload:
            return False
        if self.opt.dry_run:
            self.report.bump("members_updated")
            return True
        try:
            await self.api.edit_member(self.dst, int(member["user"]["id"]), payload, REASON)
            self.report.bump("members_updated")
            return True
        except discord.HTTPException as exc:
            self.report.warn(f"member {member['user']['id']}: HTTP {exc.status} {exc.text}")
            return False

    # ================================================================== messages
    async def _messages(self) -> None:
        wanted = self._wanted_channels()
        text_like = [c for c in wanted if int(c["type"]) in A.MESSAGE_CHANNEL_TYPES | A.FORUM_TYPES]
        self._nicks = {
            uid: rec.get("nick") for uid, rec in (await self.db.member_roles_as_of(self.src, self.cutoff)).items()
        }

        async def one(ch: dict) -> None:
            async with self._ch_sem:
                try:
                    await self._replay_channel_tree(ch)
                except discord.HTTPException as exc:
                    self.report.warn(f"#{ch['name']}: message replay stopped: HTTP {exc.status} {exc.text}")

        await asyncio.gather(*(one(c) for c in text_like))

    async def _webhook(self, channel_id: int) -> discord.Webhook | None:
        async with self._wh_lock:
            if channel_id in self._webhooks:
                return self._webhooks[channel_id]
            try:
                hooks = await self.api.channel_webhooks(channel_id)
                mine = next(
                    (
                        h
                        for h in hooks
                        if h.get("name") == WEBHOOK_NAME
                        and h.get("token")
                        and (h.get("user") or {}).get("id") == str(self.client.user.id)
                    ),
                    None,
                )
                if not mine:
                    mine = await self.api.create_webhook(channel_id, WEBHOOK_NAME, REASON)
            except discord.HTTPException as exc:
                self.report.warn(f"channel {channel_id}: cannot create webhook: HTTP {exc.status} {exc.text}")
                return None
            wh = discord.Webhook.partial(int(mine["id"]), mine["token"], client=self.client)
            self._webhooks[channel_id] = wh
            return wh

    def _channel_is_new(self, old_id: int) -> bool:
        new = self.maps.channel.get(old_id)
        return new is not None and new != old_id

    async def _replay_channel_tree(self, ch: dict) -> None:
        old = int(ch["id"])
        new = self.maps.channel.get(old)
        if new is None:
            self.report.warn(f"#{ch['name']}: channel not restored, skipping its messages")
            return
        existing = not self._channel_is_new(old)
        if existing and self.opt.existing_channel_messages == "none":
            return
        ctype = int(ch["type"])
        if ctype not in A.FORUM_TYPES:
            await self._replay(old, new, parent_new=new, thread_new=None, existing=existing)
        threads = await self.db.threads_of([old])
        for t in threads:
            await self._replay_thread(ch, t, new, existing)

    async def _replay_thread(self, parent: dict, t: dict, parent_new: int, parent_existing: bool) -> None:
        old_t = int(t["id"])
        thread_new = self.maps.channel.get(old_t)
        done_last, done = (0, False) if self.opt.dry_run else await self.db.progress_get(self.job_id, old_t)
        if done:
            return
        meta = t.get("thread_metadata") or {}
        is_forum = int(parent["type"]) in A.FORUM_TYPES
        if thread_new is None and self.same_guild and await self._thread_exists(old_t):
            thread_new = old_t
            self.maps.channel[old_t] = old_t
        if thread_new is None:
            if is_forum:
                # Forum posts are created by the first webhook send (thread_name=...).
                thread_new = None
            else:
                starter_new = None
                if not self.opt.dry_run:
                    starter_new = await self.db.map_get(self.job_id, "message", old_t)
                if self.opt.dry_run:
                    thread_new = self._fake_id()
                else:
                    try:
                        body = {
                            "name": t["name"][:100],
                            "auto_archive_duration": meta.get("auto_archive_duration", 10080),
                        }
                        if starter_new:
                            created = await self.api.create_thread_from_message(parent_new, starter_new, body, REASON)
                        else:
                            body["type"] = int(t.get("type", 11))
                            if body["type"] == 12:
                                body["invitable"] = meta.get("invitable", True)
                            created = await self.api.create_thread(parent_new, body, REASON)
                    except discord.HTTPException as exc:
                        self.report.warn(f"thread {t['name']!r}: HTTP {exc.status} {exc.text}")
                        return
                    thread_new = int(created["id"])
                    await self._remember("channel", old_t, thread_new)
                    self.report.bump("threads")
        await self._replay(
            old_t,
            parent_new,
            parent_new=parent_new,
            thread_new=thread_new,
            existing=parent_existing and thread_new == old_t,
            forum_thread=t if is_forum else None,
        )
        thread_new = self.maps.channel.get(old_t, thread_new)
        if thread_new and thread_new > 0 and not self.opt.dry_run and (meta.get("archived") or meta.get("locked")):
            await self._try(
                self.api.edit_channel(
                    thread_new, {"archived": bool(meta.get("archived")), "locked": bool(meta.get("locked"))}, REASON
                ),
                f"archive thread {t['name']!r}",
            )

    async def _thread_exists(self, thread_id: int) -> bool:
        try:
            await self.api.get_channel(thread_id)
            return True
        except discord.NotFound:
            return False
        except discord.HTTPException:
            return False

    async def _attachment_infos(self, msg: dict) -> list[P.AttachmentInfo]:
        atts = list(msg.get("attachments", []))
        for snap in msg.get("message_snapshots") or []:
            atts.extend((snap.get("message") or {}).get("attachments", []))
        out = []
        for a in atts:
            row = await self.db.get_attachment(int(a["id"]))
            if row is None:
                out.append(P.AttachmentInfo(a.get("filename", "file"), a.get("size", 0), "missing"))
            else:
                out.append(P.AttachmentInfo(row["filename"], row["size"] or 0, row["status"], row["sha256"]))
        return out

    async def _reply_context(self, msg: dict) -> tuple[str, str, str | None] | None:
        ref = msg.get("referenced_message")
        mref = msg.get("message_reference") or {}
        if mref.get("type", 0) != 0 or not mref.get("message_id"):
            return None
        if ref is None:
            ref = await self.db.get_message(int(mref["message_id"]))
        if ref is None:
            return ("a deleted message", "", None)
        link = None
        if not self.opt.dry_run:
            new_id = await self.db.map_get(self.job_id, "message", int(ref["id"]))
            new_ch = self.maps.channel.get(int(ref["channel_id"]))
            if new_id and new_ch:
                link = f"https://discord.com/channels/{self.dst}/{new_ch}/{new_id}"
        who = P.display_name(ref.get("author", {}), self._nicks.get(int(ref.get("author", {}).get("id", 0))))
        return (who, ref.get("content") or "", link)

    async def _replay(
        self,
        old_channel: int,
        webhook_channel: int,
        *,
        parent_new: int,
        thread_new: int | None,
        existing: bool,
        forum_thread: dict | None = None,
    ) -> None:
        if existing and self.opt.existing_channel_messages == "none":
            return
        start, done = (0, False) if self.opt.dry_run else await self.db.progress_get(self.job_id, old_channel)
        if done:
            return
        wh = None if self.opt.dry_run else await self._webhook(webhook_channel)
        if wh is None and not self.opt.dry_run:
            return
        last_day = None
        if start:
            last_day = P.snowflake_time(start).date()
        async for msg, pinned, deleted_at in self.db.iter_messages(old_channel, after_id=start):
            mid = int(msg["id"])
            if existing:
                # In a channel that still exists, only bring back what was removed.
                if self.opt.existing_channel_messages == "deleted" and not deleted_at:
                    continue
            if not P.should_replay(int(msg.get("type", 0)), deleted_at, self.opt.deleted_policy, self.cutoff):
                self.report.messages_skipped += 1
                continue
            day = P.snowflake_time(mid).date()
            if self.opt.timestamps == "daily" and day != last_day and not self.opt.dry_run:
                # Forum posts don't exist until the first webhook send creates them.
                if forum_thread is None or thread_new is not None:
                    await self._divider(wh, day, thread_new)
            last_day = day
            outs = P.render_message(
                msg,
                maps=self.maps,
                attachments=await self._attachment_infos(msg),
                filesize_limit=self.filesize_limit,
                reply=await self._reply_context(msg),
                inline_timestamp=self.opt.timestamps == "inline",
            )
            if not outs:
                self.report.messages_skipped += 1
                continue
            if self.opt.dry_run:
                self.report.messages_sent += 1
                continue
            author = msg.get("author", {})
            name = P.webhook_username(P.display_name(author, self._nicks.get(int(author.get("id", 0)))))
            avatar = A.avatar_url(author)
            first_new: int | None = None
            for out in outs:
                sent = await self._send(wh, out, name, avatar, thread_new, forum_thread)
                if sent is None:
                    break
                if first_new is None:
                    first_new = sent.id
                if forum_thread is not None and thread_new is None:
                    thread_new = sent.channel.id
                    await self._remember("channel", int(forum_thread["id"]), thread_new)
                    self.report.bump("threads")
            if first_new:
                await self.db.map_put(self.job_id, "message", mid, first_new)
                if pinned:
                    await self._try(self.api.pin(thread_new or webhook_channel, first_new, REASON), "pin")
                self.report.messages_sent += 1
            await self.db.progress_set(self.job_id, old_channel, mid)
        if forum_thread is not None and thread_new is None and not self.opt.dry_run:
            # Forum post whose messages are all gone: still create the post so the thread exists.
            out = P.Outgoing(content="-# *(original post content not available in the backup)*")
            sent = await self._send(wh, out, "DiscordSquared", None, None, forum_thread)
            if sent:
                await self._remember("channel", int(forum_thread["id"]), sent.channel.id)
        if not self.opt.dry_run:
            await self._mark_done(old_channel)

    async def _mark_done(self, old_channel: int) -> None:
        last, _ = await self.db.progress_get(self.job_id, old_channel)
        await self.db.progress_set(self.job_id, old_channel, last, done=True)

    async def _divider(self, wh: discord.Webhook, day, thread_new: int | None) -> None:
        ts = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())
        kwargs: dict[str, Any] = {}
        if thread_new:
            kwargs["thread"] = discord.Object(thread_new)
        try:
            await wh.send(
                f"-# ── <t:{ts}:D> ──",
                username="📅",
                wait=True,
                silent=True,
                allowed_mentions=discord.AllowedMentions.none(),
                **kwargs,
            )
        except discord.HTTPException as exc:
            self.report.warn(f"date divider: HTTP {exc.status}")

    async def _send(
        self,
        wh: discord.Webhook,
        out: P.Outgoing,
        name: str,
        avatar: str | None,
        thread_new: int | None,
        forum_thread: dict | None,
    ) -> discord.WebhookMessage | None:
        files = []
        for f in out.files:
            try:
                data = self.blobs.read(f.sha256)
            except FileNotFoundError:
                self.report.warn(f"blob missing for {f.filename}; run `dsq verify`")
                continue
            files.append(discord.File(io.BytesIO(data), filename=f.filename, spoiler=f.spoiler))
        kwargs: dict[str, Any] = {
            "content": out.content or None,
            "username": name,
            "wait": True,
            "silent": True,
            "allowed_mentions": discord.AllowedMentions.none(),
        }
        if avatar:
            kwargs["avatar_url"] = avatar
        if files:
            kwargs["files"] = files
        if out.embeds:
            kwargs["embeds"] = [discord.Embed.from_dict(e) for e in out.embeds]
        if thread_new:
            kwargs["thread"] = discord.Object(thread_new)
        elif forum_thread is not None:
            kwargs["thread_name"] = forum_thread["name"][:100]
            tags = [
                discord.Object(self.maps.tag[int(t)])
                for t in forum_thread.get("applied_tags", [])
                if int(t) in self.maps.tag
            ]
            if tags:
                kwargs["applied_tags"] = tags
        for attempt in range(3):
            try:
                return await wh.send(**kwargs)
            except discord.HTTPException as exc:
                if exc.status == 400 and "embeds" in kwargs and attempt == 0:
                    kwargs.pop("embeds")  # a malformed legacy embed shouldn't lose the message
                    continue
                if exc.status == 400 and "avatar_url" in kwargs and attempt <= 1:
                    kwargs.pop("avatar_url")
                    continue
                if exc.status >= 500 and attempt < 2:
                    await asyncio.sleep(2**attempt)
                    for f in files:
                        f.reset()
                    continue
                self.report.warn(f"message send failed: HTTP {exc.status} {exc.text}")
                return None
        return None

    # ================================================================== helpers
    async def _try(self, coro, what: str) -> Any:
        try:
            return await coro
        except discord.HTTPException as exc:
            self.report.warn(f"{what}: HTTP {exc.status} {exc.text}")
            return None

    def _manual_followups(self) -> None:
        bots = self.snap.get("bots") or []
        present = {(r.get("tags") or {}).get("bot_id") for r in self.target_roles.values()}
        for b in bots:
            if b["id"] == str(self.client.user.id) or b["id"] in present:
                continue
            managed = next((r for r in self.snap["roles"] if (r.get("tags") or {}).get("bot_id") == b["id"]), None)
            perms = managed.get("permissions", "0") if managed else "0"
            self.report.manual.append(
                f"Re-invite bot {b.get('username')} ({b['id']}): {P.bot_invite_url(b['id'], perms, self.dst)}"
                " — its own settings/data live on the bot's servers and must be reconfigured there."
            )
        if not self.same_guild:
            self.report.manual.append(
                f"Members have to rejoin on their own. Export the old member list to reach out to them: "
                f"dsq members --guild {self.src} --include-left --csv members.csv"
            )
        hooks = self.snap.get("webhooks") or []
        incoming = [h for h in hooks if h.get("type") == 1]
        if incoming:
            self.report.manual.append(
                f"{len(incoming)} incoming webhook(s) existed (e.g. "
                + ", ".join(repr(h.get("name")) for h in incoming[:10])
                + "). Webhook URLs can't be restored; whoever uses them needs new URLs."
            )
        if "VANITY_URL" in self.snap["guild"].get("features", []) and self.snap["guild"].get("vanity_url_code"):
            self.report.manual.append(
                f"Vanity invite was discord.gg/{self.snap['guild']['vanity_url_code']}; reclaim it in Server "
                "Settings (needs boost level 3)."
            )
