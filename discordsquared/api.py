"""Thin raw-REST layer on top of discord.py's HTTP client.

We back up the *raw* API payloads (not discord.py objects) so nothing is lost in
translation, and we restore by sending raw payloads. discord.py still handles auth,
retries and rate-limit buckets for every call made through ``request``.
"""

from __future__ import annotations

import asyncio
import base64
import logging
from typing import Any

import aiohttp
import discord
from discord.http import Route

CDN = "https://cdn.discordapp.com"

log = logging.getLogger("dsq.api")

# Network hiccups and Discord-side 5xx (after discord.py's own retries) that are worth
# another try. 4xx responses are real answers and are never retried.
TRANSIENT_ERRORS = (aiohttp.ClientError, asyncio.TimeoutError, ConnectionError, discord.DiscordServerError)
RETRY_ATTEMPTS = 6
RETRY_BASE_DELAY = 2.0

# Text-capable channel types (messages can be read from them).
MESSAGE_CHANNEL_TYPES = {0, 2, 5, 13}  # text, voice (text-in-voice), announcement, stage
THREAD_TYPES = {10, 11, 12}  # announcement thread, public thread, private thread
THREAD_PARENT_TYPES = {0, 5, 15, 16}  # text, announcement, forum, media
CATEGORY = 4
FORUM_TYPES = {15, 16}


def _mime_for(data: bytes) -> str:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data[:4] == b"OggS":
        return "audio/ogg"
    if data[:3] == b"ID3" or data[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
        return "audio/mpeg"
    return "application/octet-stream"


def data_uri(data: bytes) -> str:
    return f"data:{_mime_for(data)};base64,{base64.b64encode(data).decode()}"


class Api:
    def __init__(self, http: discord.http.HTTPClient) -> None:
        self.http = http

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: dict | None = None,
        reason: str | None = None,
        **ids: Any,
    ) -> Any:
        kwargs: dict[str, Any] = {}
        if json is not None:
            kwargs["json"] = json
        if params:
            kwargs["params"] = params
        if reason:
            kwargs["reason"] = reason
        # Dropped connections are routine on long runs. discord.py only retries them for the
        # macOS/Windows error codes, not Linux's ECONNRESET (104), so retry here. POST is
        # left alone: if the request reached Discord, repeating it would create a duplicate.
        attempts = 1 if method == "POST" else RETRY_ATTEMPTS
        for attempt in range(attempts):
            try:
                return await self.http.request(Route(method, path, **ids), **kwargs)
            except TRANSIENT_ERRORS as exc:
                if attempt == attempts - 1:
                    raise
                delay = RETRY_BASE_DELAY * 2**attempt
                log.warning("%s %s: %s; retrying in %ss", method, path, exc.__class__.__name__, delay)
                await asyncio.sleep(delay)
        raise AssertionError("unreachable")

    # ---------------------------------------------------------------- reads
    async def guild(self, guild_id: int) -> dict:
        return await self.request("GET", "/guilds/{guild_id}", guild_id=guild_id, params={"with_counts": "true"})

    async def channels(self, guild_id: int) -> list[dict]:
        return await self.request("GET", "/guilds/{guild_id}/channels", guild_id=guild_id)

    async def roles(self, guild_id: int) -> list[dict]:
        return await self.request("GET", "/guilds/{guild_id}/roles", guild_id=guild_id)

    async def emojis(self, guild_id: int) -> list[dict]:
        return await self.request("GET", "/guilds/{guild_id}/emojis", guild_id=guild_id)

    async def stickers(self, guild_id: int) -> list[dict]:
        return await self.request("GET", "/guilds/{guild_id}/stickers", guild_id=guild_id)

    async def soundboard(self, guild_id: int) -> list[dict]:
        data = await self.request("GET", "/guilds/{guild_id}/soundboard-sounds", guild_id=guild_id)
        return data.get("items", []) if isinstance(data, dict) else data

    async def automod_rules(self, guild_id: int) -> list[dict]:
        return await self.request("GET", "/guilds/{guild_id}/auto-moderation/rules", guild_id=guild_id)

    async def scheduled_events(self, guild_id: int) -> list[dict]:
        return await self.request("GET", "/guilds/{guild_id}/scheduled-events", guild_id=guild_id)

    async def welcome_screen(self, guild_id: int) -> dict:
        return await self.request("GET", "/guilds/{guild_id}/welcome-screen", guild_id=guild_id)

    async def onboarding(self, guild_id: int) -> dict:
        return await self.request("GET", "/guilds/{guild_id}/onboarding", guild_id=guild_id)

    async def webhooks(self, guild_id: int) -> list[dict]:
        return await self.request("GET", "/guilds/{guild_id}/webhooks", guild_id=guild_id)

    async def bans_page(self, guild_id: int, after: int = 0) -> list[dict]:
        params = {"limit": 1000}
        if after:
            params["after"] = after
        return await self.request("GET", "/guilds/{guild_id}/bans", guild_id=guild_id, params=params)

    async def members_page(self, guild_id: int, after: int = 0) -> list[dict]:
        return await self.request(
            "GET", "/guilds/{guild_id}/members", guild_id=guild_id, params={"limit": 1000, "after": after}
        )

    async def messages_after(self, channel_id: int, after: int) -> list[dict]:
        # after=0 is a valid snowflake meaning "from the very beginning of the channel".
        msgs = await self.request(
            "GET", "/channels/{channel_id}/messages", channel_id=channel_id, params={"limit": 100, "after": after}
        )
        return sorted(msgs, key=lambda m: int(m["id"]))

    async def pins_page(self, channel_id: int, before: str | None = None) -> dict:
        params: dict[str, Any] = {"limit": 50}
        if before:
            params["before"] = before
        return await self.request("GET", "/channels/{channel_id}/messages/pins", channel_id=channel_id, params=params)

    async def active_threads(self, guild_id: int) -> list[dict]:
        data = await self.request("GET", "/guilds/{guild_id}/threads/active", guild_id=guild_id)
        return data.get("threads", [])

    async def archived_threads(self, channel_id: int, private: bool, before: str | None) -> dict:
        kind = "private" if private else "public"
        params: dict[str, Any] = {"limit": 100}
        if before:
            params["before"] = before
        return await self.request(
            "GET", f"/channels/{{channel_id}}/threads/archived/{kind}", channel_id=channel_id, params=params
        )

    async def get_channel(self, channel_id: int) -> dict:
        return await self.request("GET", "/channels/{channel_id}", channel_id=channel_id)

    async def member(self, guild_id: int, user_id: int) -> dict:
        return await self.request("GET", "/guilds/{guild_id}/members/{user_id}", guild_id=guild_id, user_id=user_id)

    async def user(self, user_id: int) -> dict:
        return await self.request("GET", "/users/{user_id}", user_id=user_id)

    # ---------------------------------------------------------------- writes
    async def edit_guild(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request("PATCH", "/guilds/{guild_id}", guild_id=guild_id, json=payload, reason=reason)

    async def create_role(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request("POST", "/guilds/{guild_id}/roles", guild_id=guild_id, json=payload, reason=reason)

    async def edit_role(self, guild_id: int, role_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "PATCH",
            "/guilds/{guild_id}/roles/{role_id}",
            guild_id=guild_id,
            role_id=role_id,
            json=payload,
            reason=reason,
        )

    async def role_positions(self, guild_id: int, positions: list[dict], reason: str) -> list[dict]:
        return await self.request("PATCH", "/guilds/{guild_id}/roles", guild_id=guild_id, json=positions, reason=reason)

    async def create_channel(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request("POST", "/guilds/{guild_id}/channels", guild_id=guild_id, json=payload, reason=reason)

    async def edit_channel(self, channel_id: int, payload: dict, reason: str) -> dict:
        return await self.request("PATCH", "/channels/{channel_id}", channel_id=channel_id, json=payload, reason=reason)

    async def channel_positions(self, guild_id: int, positions: list[dict], reason: str) -> None:
        await self.request("PATCH", "/guilds/{guild_id}/channels", guild_id=guild_id, json=positions, reason=reason)

    async def create_emoji(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request("POST", "/guilds/{guild_id}/emojis", guild_id=guild_id, json=payload, reason=reason)

    async def create_sticker(
        self, guild_id: int, name: str, description: str, tags: str, data: bytes, filename: str, reason: str
    ) -> dict:
        import io

        file = discord.File(io.BytesIO(data), filename=filename)
        return await self.http.create_guild_sticker(
            guild_id, {"name": name, "description": description, "tags": tags}, file, reason
        )

    async def create_sound(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "POST", "/guilds/{guild_id}/soundboard-sounds", guild_id=guild_id, json=payload, reason=reason
        )

    async def create_automod_rule(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "POST", "/guilds/{guild_id}/auto-moderation/rules", guild_id=guild_id, json=payload, reason=reason
        )

    async def create_scheduled_event(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "POST", "/guilds/{guild_id}/scheduled-events", guild_id=guild_id, json=payload, reason=reason
        )

    async def edit_welcome_screen(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "PATCH", "/guilds/{guild_id}/welcome-screen", guild_id=guild_id, json=payload, reason=reason
        )

    async def edit_onboarding(self, guild_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "PUT", "/guilds/{guild_id}/onboarding", guild_id=guild_id, json=payload, reason=reason
        )

    async def bulk_ban(self, guild_id: int, user_ids: list[int], reason: str) -> dict:
        return await self.request(
            "POST",
            "/guilds/{guild_id}/bulk-ban",
            guild_id=guild_id,
            json={"user_ids": [str(u) for u in user_ids], "delete_message_seconds": 0},
            reason=reason,
        )

    async def add_member_role(self, guild_id: int, user_id: int, role_id: int, reason: str) -> None:
        await self.request(
            "PUT",
            "/guilds/{guild_id}/members/{user_id}/roles/{role_id}",
            guild_id=guild_id,
            user_id=user_id,
            role_id=role_id,
            reason=reason,
        )

    async def edit_member(self, guild_id: int, user_id: int, payload: dict, reason: str) -> None:
        await self.request(
            "PATCH",
            "/guilds/{guild_id}/members/{user_id}",
            guild_id=guild_id,
            user_id=user_id,
            json=payload,
            reason=reason,
        )

    async def create_webhook(self, channel_id: int, name: str, reason: str) -> dict:
        return await self.request(
            "POST", "/channels/{channel_id}/webhooks", channel_id=channel_id, json={"name": name}, reason=reason
        )

    async def channel_webhooks(self, channel_id: int) -> list[dict]:
        return await self.request("GET", "/channels/{channel_id}/webhooks", channel_id=channel_id)

    async def create_thread(self, channel_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "POST", "/channels/{channel_id}/threads", channel_id=channel_id, json=payload, reason=reason
        )

    async def create_thread_from_message(self, channel_id: int, message_id: int, payload: dict, reason: str) -> dict:
        return await self.request(
            "POST",
            "/channels/{channel_id}/messages/{message_id}/threads",
            channel_id=channel_id,
            message_id=message_id,
            json=payload,
            reason=reason,
        )

    async def pin(self, channel_id: int, message_id: int, reason: str) -> None:
        await self.request(
            "PUT",
            "/channels/{channel_id}/messages/pins/{message_id}",
            channel_id=channel_id,
            message_id=message_id,
            reason=reason,
        )

    async def send_message(self, channel_id: int, payload: dict) -> dict:
        return await self.request("POST", "/channels/{channel_id}/messages", channel_id=channel_id, json=payload)


# ------------------------------------------------------------------- CDN URLs
def _ext(h: str) -> str:
    return "gif" if h.startswith("a_") else "png"


def guild_image_url(kind: str, guild_id: int | str, h: str) -> str:
    folder = {"icon": "icons", "banner": "banners", "splash": "splashes", "discovery_splash": "discovery-splashes"}[
        kind
    ]
    return f"{CDN}/{folder}/{guild_id}/{h}.{_ext(h)}?size=4096"


def role_icon_url(role_id: int | str, h: str) -> str:
    return f"{CDN}/role-icons/{role_id}/{h}.png?size=256"


def emoji_url(emoji_id: int | str, animated: bool) -> str:
    return f"{CDN}/emojis/{emoji_id}.{'gif' if animated else 'png'}"


def sticker_url(sticker_id: int | str, format_type: int) -> str | None:
    # 1=PNG 2=APNG 3=LOTTIE 4=GIF. Lottie stickers can't be uploaded by normal guilds.
    if format_type in (1, 2):
        return f"{CDN}/stickers/{sticker_id}.png"
    if format_type == 4:
        return f"https://media.discordapp.net/stickers/{sticker_id}.gif"
    return None


def sound_url(sound_id: int | str) -> str:
    return f"{CDN}/soundboard-sounds/{sound_id}"


def event_cover_url(event_id: int | str, h: str) -> str:
    return f"{CDN}/guild-events/{event_id}/{h}.png?size=4096"


def avatar_url(user: dict, guild_id: int | str | None = None, member_avatar: str | None = None) -> str | None:
    if member_avatar and guild_id:
        return f"{CDN}/guilds/{guild_id}/users/{user['id']}/avatars/{member_avatar}.{_ext(member_avatar)}?size=256"
    h = user.get("avatar")
    if h:
        return f"{CDN}/avatars/{user['id']}/{h}.{_ext(h)}?size=256"
    # Default avatar index for new-style usernames.
    try:
        idx = (int(user["id"]) >> 22) % 6
    except (KeyError, ValueError):
        idx = 0
    return f"{CDN}/embed/avatars/{idx}.png"
