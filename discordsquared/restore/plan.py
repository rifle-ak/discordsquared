"""Pure functions used by the restore engine. No I/O here, so it's all unit-testable."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

MAX_CONTENT = 2000
MAX_FILES = 10
MAX_EMBEDS = 10

# Permission bits we refuse to hand back automatically. If the attacker had promoted
# accomplices, blindly restoring role history would re-arm them.
P_KICK = 1 << 1
P_BAN = 1 << 2
P_ADMIN = 1 << 3
P_MANAGE_CHANNELS = 1 << 4
P_MANAGE_GUILD = 1 << 5
P_MANAGE_MESSAGES = 1 << 13
P_MENTION_EVERYONE = 1 << 17
P_MANAGE_NICKNAMES = 1 << 27
P_MANAGE_ROLES = 1 << 28
P_MANAGE_WEBHOOKS = 1 << 29
P_MANAGE_EXPRESSIONS = 1 << 30
P_MANAGE_THREADS = 1 << 34
P_MODERATE = 1 << 40
PRIVILEGED = (
    P_KICK
    | P_BAN
    | P_ADMIN
    | P_MANAGE_CHANNELS
    | P_MANAGE_GUILD
    | P_MANAGE_MESSAGES
    | P_MENTION_EVERYONE
    | P_MANAGE_ROLES
    | P_MANAGE_WEBHOOKS
    | P_MANAGE_EXPRESSIONS
    | P_MANAGE_THREADS
    | P_MODERATE
)

BITRATE_BY_TIER = {0: 96000, 1: 128000, 2: 256000, 3: 384000}
COMMUNITY_ONLY_TYPES = {5: 0, 13: 2}  # announcement -> text, stage -> voice (fallbacks)

# Message types that represent real user/bot content. Everything else (joins, boosts,
# pin notices, thread-starter stubs) is system noise and isn't replayed.
REPLAYABLE_TYPES = {0, 19, 20, 23}

_CHANNEL_MENTION = re.compile(r"<#(\d{1,22})>")
_ROLE_MENTION = re.compile(r"<@&(\d{1,22})>")
_EMOJI = re.compile(r"<(a?):([A-Za-z0-9_~]{1,32}):(\d{1,22})>")
_EVERYONE = re.compile(r"@(everyone|here)")


def is_privileged(permissions: int | str) -> bool:
    return bool(int(permissions) & PRIVILEGED)


def bot_invite_url(bot_id: int | str, permissions: int | str, guild_id: int | str | None = None) -> str:
    """OAuth2 link to add a bot back with the permissions its role used to have.

    Uses the bot's user id as the application id, which is true for every bot made since
    2016-ish. For older bots the link says "unknown application": use the bot's own site."""
    url = (
        f"https://discord.com/oauth2/authorize?client_id={bot_id}&scope=bot+applications.commands"
        f"&permissions={int(permissions)}"
    )
    if guild_id:
        url += f"&guild_id={guild_id}&disable_guild_select=true"
    return url


def snowflake_time(sf: int | str) -> datetime:
    return datetime.fromtimestamp(((int(sf) >> 22) + 1420070400000) / 1000, tz=timezone.utc)


# ---------------------------------------------------------------------- ids
@dataclass
class IdMaps:
    role: dict[int, int] = field(default_factory=dict)
    channel: dict[int, int] = field(default_factory=dict)
    emoji: dict[int, int] = field(default_factory=dict)
    tag: dict[int, int] = field(default_factory=dict)


def remap_content(text: str, maps: IdMaps) -> str:
    if not text:
        return text

    def ch(m: re.Match) -> str:
        new = maps.channel.get(int(m.group(1)))
        return f"<#{new}>" if new else m.group(0)

    def role(m: re.Match) -> str:
        new = maps.role.get(int(m.group(1)))
        return f"<@&{new}>" if new else m.group(0)

    def emoji(m: re.Match) -> str:
        anim, name, eid = m.group(1), m.group(2), int(m.group(3))
        new = maps.emoji.get(eid)
        # Unknown custom emoji: emit the original tag. Discord renders it if the emoji
        # still exists anywhere the webhook can use, otherwise shows :name:.
        return f"<{anim}:{name}:{new}>" if new else m.group(0)

    text = _CHANNEL_MENTION.sub(ch, text)
    text = _ROLE_MENTION.sub(role, text)
    return _EMOJI.sub(emoji, text)


def defang_everyone(text: str) -> str:
    # allowed_mentions=none already prevents pings; this also stops the text from
    # *looking* like a ping in the replayed channel.
    return _EVERYONE.sub("@​\\1", text)


def map_overwrites(
    overwrites: list[dict], maps: IdMaps, old_guild: int, new_guild: int
) -> tuple[list[dict], list[str]]:
    out, dropped = [], []
    for ow in overwrites or []:
        oid = int(ow["id"])
        if int(ow["type"]) == 0:  # role
            if oid == old_guild:
                new = new_guild
            else:
                new = maps.role.get(oid)
            if new is None:
                dropped.append(f"role {oid}")
                continue
        else:  # member: user ids are global
            new = oid
        out.append(
            {
                "id": str(new),
                "type": int(ow["type"]),
                "allow": str(ow.get("allow", "0")),
                "deny": str(ow.get("deny", "0")),
            }
        )
    return out, dropped


# ---------------------------------------------------------------------- roles
def roles_to_create(roles: list[dict], old_guild: int) -> list[dict]:
    """Restorable roles, highest position first (Discord inserts new roles at the bottom,
    so creating top-down produces the right order)."""
    out = [r for r in roles if int(r["id"]) != old_guild and not r.get("managed")]
    return sorted(out, key=lambda r: (r.get("position", 0), int(r["id"])), reverse=True)


def role_payload(r: dict) -> dict:
    p: dict[str, Any] = {
        "name": r["name"],
        "permissions": str(r.get("permissions", "0")),
        "color": r.get("color", 0),
        "hoist": r.get("hoist", False),
        "mentionable": r.get("mentionable", False),
    }
    colors = r.get("colors")
    if colors and (colors.get("secondary_color") or colors.get("tertiary_color")):
        p["colors"] = colors
    if r.get("unicode_emoji"):
        p["unicode_emoji"] = r["unicode_emoji"]
    return p


# ---------------------------------------------------------------------- channels
def channel_payload(
    ch: dict, maps: IdMaps, *, old_guild: int, new_guild: int, tier: int, community: bool
) -> tuple[dict, list[str]]:
    notes: list[str] = []
    ctype = int(ch["type"])
    if not community and ctype in COMMUNITY_ONLY_TYPES:
        notes.append(f"type {ctype} needs a Community server; created as type {COMMUNITY_ONLY_TYPES[ctype]}")
        ctype = COMMUNITY_ONLY_TYPES[ctype]
    overwrites, dropped = map_overwrites(ch.get("permission_overwrites", []), maps, old_guild, new_guild)
    if dropped:
        notes.append(f"dropped overwrites for unmapped {', '.join(dropped)}")
    p: dict[str, Any] = {"name": ch["name"], "type": ctype, "permission_overwrites": overwrites}
    if ch.get("position") is not None:
        p["position"] = ch["position"]
    if ch.get("parent_id"):
        parent = maps.channel.get(int(ch["parent_id"]))
        if parent:
            p["parent_id"] = str(parent)
    for key in (
        "topic",
        "nsfw",
        "rate_limit_per_user",
        "user_limit",
        "rtc_region",
        "video_quality_mode",
        "default_auto_archive_duration",
        "default_thread_rate_limit_per_user",
        "default_sort_order",
        "default_forum_layout",
    ):
        if ch.get(key) is not None:
            p[key] = ch[key]
    if ch.get("bitrate"):
        p["bitrate"] = min(int(ch["bitrate"]), BITRATE_BY_TIER.get(tier, 96000))
    if ch.get("available_tags"):
        tags = []
        for t in ch["available_tags"]:
            tag = {"name": t["name"], "moderated": t.get("moderated", False)}
            if t.get("emoji_id"):
                new = maps.emoji.get(int(t["emoji_id"]))
                if new:
                    tag["emoji_id"] = str(new)
            elif t.get("emoji_name"):
                tag["emoji_name"] = t["emoji_name"]
            tags.append(tag)
        p["available_tags"] = tags
    dre = ch.get("default_reaction_emoji")
    if dre:
        if dre.get("emoji_id"):
            new = maps.emoji.get(int(dre["emoji_id"]))
            if new:
                p["default_reaction_emoji"] = {"emoji_id": str(new)}
        elif dre.get("emoji_name"):
            p["default_reaction_emoji"] = {"emoji_name": dre["emoji_name"]}
    return p, notes


def ordered_channels(channels: list[dict]) -> tuple[list[dict], list[dict]]:
    """(categories, others), each in on-screen order."""
    key = lambda c: (c.get("position", 0), int(c["id"]))  # noqa: E731
    cats = sorted([c for c in channels if int(c["type"]) == 4], key=key)
    rest = sorted([c for c in channels if int(c["type"]) != 4], key=key)
    return cats, rest


# ---------------------------------------------------------------------- messages
@dataclass
class FileRef:
    sha256: str
    filename: str
    size: int
    spoiler: bool = False


@dataclass
class Outgoing:
    content: str = ""
    files: list[FileRef] = field(default_factory=list)
    embeds: list[dict] = field(default_factory=list)


@dataclass
class AttachmentInfo:
    filename: str
    size: int
    status: str  # ok | too_large | failed | missing
    sha256: str | None = None


def display_name(author: dict, nick: str | None = None) -> str:
    return nick or author.get("global_name") or author.get("username") or "Unknown user"


_BANNED_NAME_PARTS = re.compile(r"(discord|clyde)", re.IGNORECASE)


def webhook_username(name: str) -> str:
    # Discord rejects webhook usernames containing "discord" or "clyde", and limits to 80 chars.
    name = _BANNED_NAME_PARTS.sub(lambda m: m.group(0)[:-1] + "ʼ" + m.group(0)[-1], name or "")
    name = name.strip()[:80]
    if name.lower() in ("everyone", "here", ""):
        name = "Unknown user"
    return name


def split_content(text: str, limit: int = MAX_CONTENT) -> list[str]:
    if len(text) <= limit:
        return [text]
    parts: list[str] = []
    while len(text) > limit:
        cut = text.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = text.rfind(" ", 0, limit)
        if cut < limit // 2:
            cut = limit
        parts.append(text[:cut])
        text = text[cut:].lstrip("\n")
    if text:
        parts.append(text)
    return parts


def _fmt_size(n: int) -> str:
    return f"{n / (1024 * 1024):.1f} MB"


def clean_embed(e: dict, maps: IdMaps) -> dict | None:
    """Only 'rich' embeds are re-sent. Link previews regenerate from URLs in the content."""
    if e.get("type", "rich") != "rich":
        return None
    keep = {
        k: e[k]
        for k in (
            "title",
            "description",
            "url",
            "timestamp",
            "color",
            "footer",
            "image",
            "thumbnail",
            "author",
            "fields",
        )
        if k in e
    }
    for k in ("footer", "author"):
        if k in keep:
            keep[k] = {kk: vv for kk, vv in keep[k].items() if kk in ("text", "name", "url", "icon_url")}
    for k in ("image", "thumbnail"):
        if k in keep:
            keep[k] = {"url": keep[k].get("url")} if keep[k].get("url") else None
            if keep[k] is None:
                del keep[k]
    if "description" in keep:
        keep["description"] = remap_content(keep["description"], maps)
    if "fields" in keep:
        keep["fields"] = [
            {
                "name": f.get("name", "​")[:256],
                "value": remap_content(f.get("value", "​"), maps)[:1024],
                "inline": f.get("inline", False),
            }
            for f in keep["fields"][:25]
        ]
    return keep or None


def render_message(
    msg: dict,
    *,
    maps: IdMaps,
    attachments: list[AttachmentInfo],
    filesize_limit: int,
    reply: tuple[str, str, str | None] | None = None,  # (author name, snippet, jump url)
    inline_timestamp: bool = False,
) -> list[Outgoing]:
    """Turn an archived message into one or more webhook sends."""
    lines: list[str] = []
    if reply:
        who, snippet, link = reply
        snippet = remap_content(snippet.replace("\n", " "), maps)
        snippet = (snippet[:80] + "…") if len(snippet) > 80 else snippet
        target = f"[{who}]({link})" if link else f"**{who}**"
        lines.append(
            f"-# ↪ replying to {target}: {defang_everyone(snippet)}" if snippet else f"-# ↪ replying to {target}"
        )

    body = msg.get("content") or ""
    snapshots = msg.get("message_snapshots") or []
    if snapshots and (msg.get("message_reference") or {}).get("type") == 1:
        fwd = snapshots[0].get("message", {})
        lines.append("-# ↪ forwarded message")
        if fwd.get("content"):
            lines.append("> " + fwd["content"].replace("\n", "\n> "))
    if body:
        lines.append(remap_content(defang_everyone(body), maps))

    poll = msg.get("poll")
    if poll:
        q = (poll.get("question") or {}).get("text", "Poll")
        counts = {c["id"]: c.get("count", 0) for c in ((poll.get("results") or {}).get("answer_counts") or [])}
        lines.append(f"📊 **{defang_everyone(q)}**")
        for a in poll.get("answers", []):
            text = (a.get("poll_media") or {}).get("text", "")
            lines.append(f"• {defang_everyone(text)} — {counts.get(a.get('answer_id'), 0)} vote(s)")

    for st in msg.get("sticker_items", []):
        lines.append(f"-# [sticker: {st.get('name', 'sticker')}]")

    upload: list[FileRef] = []
    for a in attachments:
        if a.status == "ok" and a.sha256 and a.size <= filesize_limit:
            upload.append(FileRef(a.sha256, a.filename, a.size, a.filename.startswith("SPOILER_")))
        else:
            why = {
                "too_large": "too large for this server's upload limit",
                "failed": "could not be downloaded at backup time",
                "missing": "not in the backup",
            }.get(a.status, a.status)
            if a.status == "ok":
                why = "too large for this server's upload limit (kept in backup)"
            lines.append(f"-# 📎 `{a.filename}` ({_fmt_size(a.size)}) not re-uploaded: {why}")

    if inline_timestamp:
        ts = int(snowflake_time(msg["id"]).timestamp())
        edited = " (edited)" if msg.get("edited_timestamp") else ""
        lines.append(f"-# <t:{ts}:f>{edited}")

    embeds = [e for e in (clean_embed(e, maps) for e in msg.get("embeds", [])) if e][:MAX_EMBEDS]

    text = "\n".join(lines).strip()
    if not text and not upload and not embeds:
        return []

    chunks = split_content(text) if text else [""]
    out = [Outgoing(content=c) for c in chunks]
    # Group files: ≤10 per message and total size ≤ the upload limit.
    groups: list[list[FileRef]] = []
    cur: list[FileRef] = []
    cur_size = 0
    for f in upload:
        if cur and (len(cur) >= MAX_FILES or cur_size + f.size > filesize_limit):
            groups.append(cur)
            cur, cur_size = [], 0
        cur.append(f)
        cur_size += f.size
    if cur:
        groups.append(cur)
    if groups:
        out[-1].files = groups[0]
        out.extend(Outgoing(files=g) for g in groups[1:])
    out[len(chunks) - 1].embeds = embeds
    return out


def should_replay(msg_type: int, deleted_at: str | None, policy: str, cutoff: str | None) -> bool:
    """policy: 'after-cutoff' (default), 'all', 'none' — controls deleted messages."""
    if msg_type not in REPLAYABLE_TYPES:
        return False
    if deleted_at is None:
        return True
    if policy == "all":
        return True
    if policy == "none":
        return False
    # after-cutoff: a message deleted *before* the incident was deleted while the server was
    # healthy (probably by its author) — respect that. Deleted after the cutoff = the incident.
    return cutoff is not None and deleted_at > cutoff
