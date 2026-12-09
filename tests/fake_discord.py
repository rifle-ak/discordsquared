"""In-memory stand-in for the subset of the Discord REST API the engines use."""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import discord

BOT_ID = 999_000_000_000_000_001
_ids = itertools.count(1_300_000_000_000_000_000)


def nid() -> int:
    return next(_ids)


def _forbidden() -> discord.Forbidden:
    resp = SimpleNamespace(status=403, reason="Forbidden")
    return discord.Forbidden(resp, {"code": 50013, "message": "Missing Permissions"})


@dataclass
class Guild:
    id: int
    name: str
    tier: int = 0
    features: list[str] = field(default_factory=list)
    roles: dict[int, dict] = field(default_factory=dict)
    channels: dict[int, dict] = field(default_factory=dict)  # includes threads
    messages: dict[int, list[dict]] = field(default_factory=dict)
    members: dict[int, dict] = field(default_factory=dict)
    emojis: dict[int, dict] = field(default_factory=dict)
    bans: list[dict] = field(default_factory=list)
    pins: dict[int, list[int]] = field(default_factory=dict)
    settings: dict[str, Any] = field(default_factory=dict)


class FakeApi:
    def __init__(self) -> None:
        self.guilds: dict[int, Guild] = {}
        self.calls: list[tuple] = []
        self.hook_store: dict[int, list[dict]] = {}

    # ------------------------------------------------------------ helpers
    def add_guild(self, gid: int, name: str, **kw) -> Guild:
        g = Guild(gid, name, **kw)
        g.roles[gid] = {"id": str(gid), "name": "@everyone", "permissions": "1024", "position": 0}
        admin = nid()
        g.roles[admin] = {
            "id": str(admin),
            "name": "DSQ",
            "permissions": str(1 << 3),
            "position": 50,
            "managed": True,
            "tags": {"bot_id": str(BOT_ID)},
        }
        g.members[BOT_ID] = {"user": {"id": str(BOT_ID), "username": "dsq", "bot": True}, "roles": [str(admin)]}
        self.guilds[gid] = g
        return g

    def _guild_of_channel(self, cid: int) -> Guild:
        for g in self.guilds.values():
            if cid in g.channels:
                return g
        raise discord.NotFound(SimpleNamespace(status=404, reason="nf"), "Unknown Channel")

    # ------------------------------------------------------------ reads
    async def guild(self, gid):
        g = self.guilds[gid]
        return {
            "id": str(gid),
            "name": g.name,
            "premium_tier": g.tier,
            "features": g.features,
            "owner_id": "1",
            **g.settings,
        }

    async def roles(self, gid):
        return list(self.guilds[gid].roles.values())

    async def channels(self, gid):
        return [c for c in self.guilds[gid].channels.values() if c["type"] not in (10, 11, 12)]

    async def emojis(self, gid):
        return list(self.guilds[gid].emojis.values())

    async def stickers(self, gid):
        return []

    async def soundboard(self, gid):
        return []

    async def automod_rules(self, gid):
        return []

    async def scheduled_events(self, gid):
        return []

    async def welcome_screen(self, gid):
        return None

    async def onboarding(self, gid):
        return None

    async def webhooks(self, gid):
        return [
            {"id": "5", "type": 1, "name": "github", "channel_id": "1", "token": "SECRET-TOKEN"},
        ]

    async def bans_page(self, gid, after=0):
        bans = [b for b in self.guilds[gid].bans if int(b["user"]["id"]) > after]
        return bans[:1000]

    async def members_page(self, gid, after=0):
        ms = sorted(self.guilds[gid].members.values(), key=lambda m: int(m["user"]["id"]))
        return [m for m in ms if int(m["user"]["id"]) > after][:1000]

    async def messages_after(self, cid, after):
        g = self._guild_of_channel(cid)
        if g.channels[cid].get("_forbidden"):
            raise _forbidden()
        msgs = [m for m in g.messages.get(cid, []) if int(m["id"]) > after]
        return sorted(msgs, key=lambda m: int(m["id"]))[:100]

    async def pins_page(self, cid, before=None):
        g = self._guild_of_channel(cid)
        ids = g.pins.get(cid, [])
        return {
            "items": [{"pinned_at": "2024-01-01T00:00:00+00:00", "message": {"id": str(i)}} for i in ids],
            "has_more": False,
        }

    async def active_threads(self, gid):
        return [
            c
            for c in self.guilds[gid].channels.values()
            if c["type"] in (10, 11, 12) and not c["thread_metadata"]["archived"]
        ]

    async def archived_threads(self, cid, private, before):
        g = self._guild_of_channel(cid)
        want = 12 if private else 11
        ts = [
            c
            for c in g.channels.values()
            if c.get("parent_id") == str(cid) and c["type"] == want and c["thread_metadata"]["archived"]
        ]
        return {"threads": ts, "has_more": False}

    async def member(self, gid, uid):
        return self.guilds[gid].members[uid]

    async def get_channel(self, cid):
        g = self._guild_of_channel(cid)
        return g.channels[cid]

    # ------------------------------------------------------------ writes
    async def edit_guild(self, gid, payload, reason):
        self.calls.append(("edit_guild", gid, payload))
        g = self.guilds[gid]
        if "features" in payload:
            g.features = payload["features"]
        g.settings.update({k: v for k, v in payload.items() if k != "features"})
        return await self.guild(gid)

    async def create_role(self, gid, payload, reason):
        rid = nid()
        pos = 1
        for r in self.guilds[gid].roles.values():
            if int(r["id"]) != gid and not r.get("managed"):
                r["position"] += 1
        role = {"id": str(rid), "position": pos, **payload}
        self.guilds[gid].roles[rid] = role
        self.calls.append(("create_role", gid, payload["name"]))
        return role

    async def edit_role(self, gid, rid, payload, reason):
        self.guilds[gid].roles[rid].update(payload)
        return self.guilds[gid].roles[rid]

    async def role_positions(self, gid, positions, reason):
        for p in positions:
            self.guilds[gid].roles[int(p["id"])]["position"] = p["position"]
        return []

    async def create_channel(self, gid, payload, reason):
        for ow in payload.get("permission_overwrites", []):
            if ow["type"] == 0:
                assert int(ow["id"]) in self.guilds[gid].roles, "overwrite references unknown role"
            if ow["type"] == 1 and int(ow["id"]) not in self.guilds[gid].members:
                raise discord.HTTPException(SimpleNamespace(status=400, reason="bad"), "Unknown member overwrite")
        cid = nid()
        ch = {"id": str(cid), "guild_id": str(gid), **payload}
        if payload.get("available_tags"):
            ch["available_tags"] = [{"id": str(nid()), **t} for t in payload["available_tags"]]
        self.guilds[gid].channels[cid] = ch
        self.calls.append(("create_channel", gid, payload["name"], payload["type"]))
        return ch

    async def edit_channel(self, cid, payload, reason):
        g = self._guild_of_channel(cid)
        ch = g.channels[cid]
        if "archived" in payload:
            ch.setdefault("thread_metadata", {})["archived"] = payload["archived"]
        ch.update({k: v for k, v in payload.items() if k not in ("archived", "locked")})
        return ch

    async def channel_positions(self, gid, positions, reason):
        self.calls.append(("channel_positions", gid, len(positions)))

    async def create_emoji(self, gid, payload, reason):
        eid = nid()
        self.guilds[gid].emojis[eid] = {"id": str(eid), "name": payload["name"], "roles": payload["roles"]}
        return self.guilds[gid].emojis[eid]

    async def bulk_ban(self, gid, ids, reason):
        self.guilds[gid].bans.extend({"user": {"id": str(i)}} for i in ids)
        return {"banned_users": [str(i) for i in ids], "failed_users": []}

    async def edit_member(self, gid, uid, payload, reason):
        self.guilds[gid].members[uid].update(payload)
        self.calls.append(("edit_member", gid, uid, payload))

    async def create_thread(self, cid, payload, reason):
        g = self._guild_of_channel(cid)
        tid = nid()
        g.channels[tid] = {
            "id": str(tid),
            "parent_id": str(cid),
            "type": payload.get("type", 11),
            "name": payload["name"],
            "thread_metadata": {"archived": False},
        }
        return g.channels[tid]

    async def create_thread_from_message(self, cid, mid, payload, reason):
        g = self._guild_of_channel(cid)
        g.channels[mid] = {
            "id": str(mid),
            "parent_id": str(cid),
            "type": 11,
            "name": payload["name"],
            "thread_metadata": {"archived": False},
            "_from_message": True,
        }
        return g.channels[mid]

    async def pin(self, cid, mid, reason):
        g = self._guild_of_channel(cid)
        g.pins.setdefault(cid, []).append(mid)


class FakeWebhook:
    """Mimics discord.Webhook.send(wait=True) enough for the restore engine."""

    def __init__(self, api: FakeApi, channel_id: int) -> None:
        self.api = api
        self.channel_id = channel_id
        self.sent: list[dict] = []

    async def send(
        self,
        content=None,
        *,
        username=None,
        avatar_url=None,
        files=None,
        embeds=None,
        thread=None,
        thread_name=None,
        applied_tags=None,
        wait=False,
        silent=False,
        allowed_mentions=None,
        **kw,
    ):
        assert wait and silent
        assert allowed_mentions is not None and allowed_mentions.everyone is False
        assert allowed_mentions.users is False and allowed_mentions.roles is False
        g = self.api._guild_of_channel(self.channel_id)
        target = self.channel_id
        if thread is not None:
            target = thread.id
        elif thread_name is not None:
            tid = nid()
            g.channels[tid] = {
                "id": str(tid),
                "parent_id": str(self.channel_id),
                "type": 11,
                "name": thread_name,
                "applied_tags": [t.id for t in applied_tags or []],
                "thread_metadata": {"archived": False},
            }
            target = tid
        mid = nid()
        msg = {
            "id": str(mid),
            "channel_id": str(target),
            "content": content,
            "username": username,
            "files": [f.filename for f in files or []],
            "embeds": [e.to_dict() for e in embeds or []],
        }
        g.messages.setdefault(target, []).append(msg)
        self.sent.append(msg)
        return SimpleNamespace(id=mid, channel=SimpleNamespace(id=target))


def fake_client() -> Any:
    return SimpleNamespace(user=SimpleNamespace(id=BOT_ID), http=None)
