"""SQLite archive. Append-mostly: nothing a server admin does on Discord deletes data here.

- Structure snapshots are immutable and deduplicated by hash, so a sweep that runs *after*
  a malicious wipe never overwrites the good snapshot from before it.
- Messages are never removed; deletions and edits are recorded alongside the original.
- Member role assignments are kept as a history, so mass role-stripping can be undone.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from collections.abc import AsyncIterator, Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiosqlite

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    guild_id INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    summary TEXT NOT NULL,
    data BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS snapshots_guild ON snapshots(guild_id, id);

CREATE TABLE IF NOT EXISTS channels (
    channel_id INTEGER PRIMARY KEY,
    guild_id INTEGER NOT NULL,
    parent_id INTEGER,
    kind TEXT NOT NULL,              -- 'channel' or 'thread'
    data TEXT NOT NULL,              -- latest raw API payload
    last_message_id INTEGER NOT NULL DEFAULT 0,
    first_seen_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    gone INTEGER NOT NULL DEFAULT 0  -- 1 once Discord says it no longer exists
);
CREATE INDEX IF NOT EXISTS channels_parent ON channels(parent_id);
CREATE INDEX IF NOT EXISTS channels_guild ON channels(guild_id);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY,
    channel_id INTEGER NOT NULL,
    guild_id INTEGER NOT NULL,
    author_id INTEGER,
    data TEXT NOT NULL,
    pinned INTEGER NOT NULL DEFAULT 0,
    deleted_at TEXT
);
CREATE INDEX IF NOT EXISTS messages_channel ON messages(channel_id, id);

CREATE TABLE IF NOT EXISTS attachments (
    id INTEGER PRIMARY KEY,
    message_id INTEGER NOT NULL,
    filename TEXT NOT NULL,
    size INTEGER,
    content_type TEXT,
    sha256 TEXT,
    status TEXT NOT NULL,            -- ok | too_large | failed
    error TEXT
);
CREATE INDEX IF NOT EXISTS attachments_message ON attachments(message_id);

CREATE TABLE IF NOT EXISTS assets (
    kind TEXT NOT NULL,              -- guild_icon, emoji, sticker, sound, role_icon, embed_media, ...
    ref TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    PRIMARY KEY (kind, ref)
);

-- Roster: everyone who has been a member since the backup started. Rows are never removed
-- when someone leaves or is kicked; left_at is set instead, so a mass kick doesn't erase who
-- was in the community.
CREATE TABLE IF NOT EXISTS members (
    guild_id INTEGER NOT NULL,
    user_id INTEGER NOT NULL,
    username TEXT,
    global_name TEXT,
    nick TEXT,
    is_bot INTEGER NOT NULL DEFAULT 0,
    avatar TEXT,
    joined_at TEXT,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    left_at TEXT,
    PRIMARY KEY (guild_id, user_id)
);

CREATE TABLE IF NOT EXISTS member_roles (
    guild_id INTEGER NOT NULL,
    user_id INTEGER NOT NULL,
    recorded_at TEXT NOT NULL,
    roles TEXT NOT NULL,             -- JSON list of role ids (excluding @everyone)
    nick TEXT,
    is_bot INTEGER NOT NULL DEFAULT 0,
    username TEXT
);
CREATE INDEX IF NOT EXISTS member_roles_lookup ON member_roles(guild_id, user_id, recorded_at);

CREATE TABLE IF NOT EXISTS restore_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_guild_id INTEGER NOT NULL,
    target_guild_id INTEGER NOT NULL,
    snapshot_id INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    options TEXT NOT NULL,
    status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS restore_map (
    job_id INTEGER NOT NULL,
    kind TEXT NOT NULL,              -- role, channel, emoji, sticker, message, tag, ...
    old_id INTEGER NOT NULL,
    new_id INTEGER NOT NULL,
    PRIMARY KEY (job_id, kind, old_id)
);

CREATE TABLE IF NOT EXISTS restore_progress (
    job_id INTEGER NOT NULL,
    channel_id INTEGER NOT NULL,     -- old channel/thread id
    last_message_id INTEGER NOT NULL DEFAULT 0,
    done INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (job_id, channel_id)
);
"""

# Keys that change on every message/activity. Excluded from the snapshot hash so the
# snapshot only changes when the *structure* changes.
VOLATILE_KEYS = frozenset(
    {
        "last_message_id",
        "last_pin_timestamp",
        "approximate_member_count",
        "approximate_presence_count",
        "member_count",
        "message_count",
        "total_message_sent",
        "premium_subscription_count",
    }
)


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _strip_volatile(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _strip_volatile(v) for k, v in obj.items() if k not in VOLATILE_KEYS}
    if isinstance(obj, list):
        return [_strip_volatile(v) for v in obj]
    return obj


def snapshot_hash(data: dict[str, Any]) -> str:
    canonical = json.dumps(_strip_volatile(data), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


class Archive:
    def __init__(self, conn: aiosqlite.Connection) -> None:
        self.conn = conn

    @classmethod
    async def open(cls, path: Path) -> Archive:
        conn = await aiosqlite.connect(path)
        conn.row_factory = aiosqlite.Row
        await conn.executescript(SCHEMA)
        # Migration for archives created before snapshot rotation existed.
        async with conn.execute("PRAGMA table_info(snapshots)") as cur:
            cols = {r[1] for r in await cur.fetchall()}
        if "protected" not in cols:
            await conn.execute("ALTER TABLE snapshots ADD COLUMN protected INTEGER NOT NULL DEFAULT 0")
        await conn.commit()
        return cls(conn)

    async def close(self) -> None:
        await self.conn.close()

    # ------------------------------------------------------------------ meta
    async def meta_get(self, key: str) -> str | None:
        async with self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)) as cur:
            row = await cur.fetchone()
        return row[0] if row else None

    async def meta_set(self, key: str, value: str) -> None:
        await self.conn.execute(
            "INSERT INTO meta(key, value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )
        await self.conn.commit()

    # ------------------------------------------------------------------ snapshots
    async def add_snapshot(self, guild_id: int, data: dict[str, Any], summary: dict[str, Any]) -> tuple[int, bool]:
        """Store a structure snapshot. Returns (snapshot_id, created_new)."""
        digest = snapshot_hash(data)
        now = utcnow()
        async with self.conn.execute(
            "SELECT id, sha256 FROM snapshots WHERE guild_id=? ORDER BY id DESC LIMIT 1", (guild_id,)
        ) as cur:
            row = await cur.fetchone()
        if row and row["sha256"] == digest:
            await self.conn.execute("UPDATE snapshots SET last_seen_at=? WHERE id=?", (now, row["id"]))
            await self.conn.commit()
            return row["id"], False
        blob = gzip.compress(json.dumps(data, separators=(",", ":")).encode())
        cur = await self.conn.execute(
            "INSERT INTO snapshots(guild_id, created_at, last_seen_at, sha256, summary, data) VALUES (?,?,?,?,?,?)",
            (guild_id, now, now, digest, json.dumps(summary), blob),
        )
        await self.conn.commit()
        return cur.lastrowid, True

    async def latest_snapshot_summary(self, guild_id: int) -> tuple[int, dict[str, Any]] | None:
        async with self.conn.execute(
            "SELECT id, summary FROM snapshots WHERE guild_id=? ORDER BY id DESC LIMIT 1", (guild_id,)
        ) as cur:
            row = await cur.fetchone()
        return (row["id"], json.loads(row["summary"])) if row else None

    async def set_protected(self, snapshot_id: int, protected: bool) -> bool:
        cur = await self.conn.execute("UPDATE snapshots SET protected=? WHERE id=?", (int(protected), snapshot_id))
        await self.conn.commit()
        return cur.rowcount > 0

    async def prune_snapshots(self, guild_id: int, keep: int) -> list[int]:
        """Keep the ``keep`` newest unprotected snapshots; delete older unprotected ones.

        Never deleted: protected snapshots (pinned by hand or by the incident detector) and
        snapshots an existing restore job points at. Returns the deleted ids."""
        if keep < 1:
            return []
        async with self.conn.execute(
            """SELECT id FROM snapshots WHERE guild_id=? AND protected=0
               AND id NOT IN (SELECT snapshot_id FROM restore_jobs)
               ORDER BY id DESC LIMIT -1 OFFSET ?""",
            (guild_id, keep),
        ) as cur:
            doomed = [r[0] for r in await cur.fetchall()]
        if doomed:
            await self.conn.executemany("DELETE FROM snapshots WHERE id=?", [(i,) for i in doomed])
            await self.conn.commit()
        return doomed

    async def list_snapshots(self, guild_id: int) -> list[dict[str, Any]]:
        async with self.conn.execute(
            "SELECT id, created_at, last_seen_at, summary, protected FROM snapshots WHERE guild_id=? ORDER BY id",
            (guild_id,),
        ) as cur:
            rows = await cur.fetchall()
        return [
            {
                "id": r["id"],
                "created_at": r["created_at"],
                "last_seen_at": r["last_seen_at"],
                "protected": bool(r["protected"]),
                "summary": json.loads(r["summary"]),
            }
            for r in rows
        ]

    async def get_snapshot(self, guild_id: int, snapshot_id: int | None = None) -> tuple[int, str, dict[str, Any]]:
        if snapshot_id is None:
            sql, args = (
                "SELECT id, last_seen_at, data FROM snapshots WHERE guild_id=? ORDER BY id DESC LIMIT 1",
                (guild_id,),
            )
        else:
            sql, args = (
                "SELECT id, last_seen_at, data FROM snapshots WHERE guild_id=? AND id=?",
                (guild_id, snapshot_id),
            )
        async with self.conn.execute(sql, args) as cur:
            row = await cur.fetchone()
        if row is None:
            raise LookupError(f"no snapshot {snapshot_id or '(latest)'} for guild {guild_id}")
        return row["id"], row["last_seen_at"], json.loads(gzip.decompress(row["data"]))

    async def snapshot_id_before(self, guild_id: int, before: str) -> int:
        """Latest snapshot whose structure was first seen at or before ``before`` (ISO UTC)."""
        async with self.conn.execute(
            "SELECT id FROM snapshots WHERE guild_id=? AND created_at<=? ORDER BY id DESC LIMIT 1", (guild_id, before)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            raise LookupError(f"no snapshot of guild {guild_id} taken before {before}")
        return row[0]

    async def known_guilds(self) -> list[int]:
        async with self.conn.execute("SELECT DISTINCT guild_id FROM snapshots ORDER BY guild_id") as cur:
            return [r[0] for r in await cur.fetchall()]

    # ------------------------------------------------------------------ channels / threads
    async def upsert_channel(self, guild_id: int, raw: dict[str, Any], kind: str) -> None:
        now = utcnow()
        cid = int(raw["id"])
        parent = int(raw["parent_id"]) if raw.get("parent_id") else None
        await self.conn.execute(
            """INSERT INTO channels(channel_id, guild_id, parent_id, kind, data, first_seen_at, updated_at)
               VALUES (?,?,?,?,?,?,?)
               ON CONFLICT(channel_id) DO UPDATE SET parent_id=excluded.parent_id, data=excluded.data,
                   updated_at=excluded.updated_at, gone=0""",
            (cid, guild_id, parent, kind, json.dumps(raw), now, now),
        )
        await self.conn.commit()

    async def mark_channel_gone(self, channel_id: int) -> None:
        await self.conn.execute("UPDATE channels SET gone=1, updated_at=? WHERE channel_id=?", (utcnow(), channel_id))
        await self.conn.commit()

    async def channel_cursor(self, channel_id: int) -> int:
        async with self.conn.execute("SELECT last_message_id FROM channels WHERE channel_id=?", (channel_id,)) as cur:
            row = await cur.fetchone()
        return row[0] if row else 0

    async def set_channel_cursor(self, channel_id: int, message_id: int) -> None:
        await self.conn.execute(
            "UPDATE channels SET last_message_id=MAX(last_message_id, ?) WHERE channel_id=?", (message_id, channel_id)
        )
        await self.conn.commit()

    async def threads_of(self, parent_ids: Iterable[int]) -> list[dict[str, Any]]:
        ids = list(parent_ids)
        if not ids:
            return []
        out: list[dict[str, Any]] = []
        for i in range(0, len(ids), 500):
            chunk = ids[i : i + 500]
            marks = ",".join("?" * len(chunk))
            async with self.conn.execute(
                f"SELECT data FROM channels WHERE kind='thread' AND parent_id IN ({marks}) ORDER BY channel_id",
                chunk,
            ) as cur:
                out.extend(json.loads(r[0]) for r in await cur.fetchall())
        return out

    async def incomplete_threads(self, guild_id: int) -> list[dict[str, Any]]:
        async with self.conn.execute(
            """SELECT data FROM channels WHERE guild_id=? AND kind='thread' AND gone=0
               AND last_message_id < CAST(COALESCE(json_extract(data, '$.last_message_id'), 0) AS INTEGER)""",
            (guild_id,),
        ) as cur:
            return [json.loads(r[0]) for r in await cur.fetchall()]

    async def get_channel(self, channel_id: int) -> dict[str, Any] | None:
        async with self.conn.execute("SELECT data FROM channels WHERE channel_id=?", (channel_id,)) as cur:
            row = await cur.fetchone()
        return json.loads(row[0]) if row else None

    # ------------------------------------------------------------------ messages
    async def upsert_messages(self, guild_id: int, messages: list[dict[str, Any]]) -> None:
        if not messages:
            return
        rows = [
            (
                int(m["id"]),
                int(m["channel_id"]),
                guild_id,
                int(m["author"]["id"]) if m.get("author") else None,
                json.dumps(m),
                1 if m.get("pinned") else 0,
            )
            for m in messages
        ]
        # Keep any edit history we recorded earlier when the sweep re-sees a message.
        await self.conn.executemany(
            """INSERT INTO messages(id, channel_id, guild_id, author_id, data, pinned) VALUES (?,?,?,?,?,?)
               ON CONFLICT(id) DO UPDATE SET
                 data = CASE WHEN json_extract(messages.data, '$._dsq_history') IS NULL THEN excluded.data
                        ELSE json_set(excluded.data, '$._dsq_history', json(json_extract(messages.data, '$._dsq_history')))
                        END,
                 pinned = MAX(messages.pinned, excluded.pinned)""",
            rows,
        )
        await self.conn.commit()

    async def get_message(self, message_id: int) -> dict[str, Any] | None:
        async with self.conn.execute("SELECT data FROM messages WHERE id=?", (message_id,)) as cur:
            row = await cur.fetchone()
        return json.loads(row[0]) if row else None

    async def has_message(self, message_id: int) -> bool:
        async with self.conn.execute("SELECT 1 FROM messages WHERE id=?", (message_id,)) as cur:
            return await cur.fetchone() is not None

    async def apply_edit(self, message_id: int, new_fields: dict[str, Any]) -> bool:
        """Merge an edit into a stored message, keeping the previous content in _dsq_history."""
        async with self.conn.execute("SELECT data FROM messages WHERE id=?", (message_id,)) as cur:
            row = await cur.fetchone()
        if row is None:
            return False
        data = json.loads(row[0])
        if "content" in new_fields and new_fields["content"] != data.get("content"):
            history = data.setdefault("_dsq_history", [])
            history.append({"content": data.get("content"), "edited_timestamp": data.get("edited_timestamp")})
        for key, value in new_fields.items():
            if key != "_dsq_history":
                data[key] = value
        await self.conn.execute("UPDATE messages SET data=? WHERE id=?", (json.dumps(data), message_id))
        await self.conn.commit()
        return True

    async def mark_deleted(self, message_ids: Iterable[int]) -> None:
        now = utcnow()
        await self.conn.executemany(
            "UPDATE messages SET deleted_at=? WHERE id=? AND deleted_at IS NULL", [(now, i) for i in message_ids]
        )
        await self.conn.commit()

    async def set_pins(self, channel_id: int, pinned_ids: set[int]) -> None:
        # Pins are a "latest known" flag; we only ever add, never clear, so an attacker
        # unpinning everything doesn't erase which messages used to be pinned.
        await self.conn.executemany(
            "UPDATE messages SET pinned=1 WHERE id=? AND channel_id=?", [(i, channel_id) for i in pinned_ids]
        )
        await self.conn.commit()

    async def iter_messages(
        self, channel_id: int, after_id: int = 0, batch: int = 500
    ) -> AsyncIterator[tuple[dict[str, Any], bool, str | None]]:
        """Yields (raw message, pinned, deleted_at) in chronological order."""
        cursor = after_id
        while True:
            async with self.conn.execute(
                "SELECT id, data, pinned, deleted_at FROM messages WHERE channel_id=? AND id>? ORDER BY id LIMIT ?",
                (channel_id, cursor, batch),
            ) as cur:
                rows = await cur.fetchall()
            if not rows:
                return
            for r in rows:
                yield json.loads(r["data"]), bool(r["pinned"]), r["deleted_at"]
            cursor = rows[-1]["id"]

    async def count_messages(self, channel_id: int | None = None, guild_id: int | None = None) -> int:
        if channel_id is not None:
            sql, args = "SELECT COUNT(*) FROM messages WHERE channel_id=?", (channel_id,)
        else:
            sql, args = "SELECT COUNT(*) FROM messages WHERE guild_id=?", (guild_id,)
        async with self.conn.execute(sql, args) as cur:
            return (await cur.fetchone())[0]

    # ------------------------------------------------------------------ attachments / assets
    async def attachment_done(self, attachment_id: int) -> bool:
        async with self.conn.execute("SELECT status FROM attachments WHERE id=?", (attachment_id,)) as cur:
            row = await cur.fetchone()
        return row is not None and row[0] in ("ok", "too_large")

    async def record_attachment(
        self, att: dict[str, Any], message_id: int, *, sha256: str | None, status: str, error: str | None = None
    ) -> None:
        await self.conn.execute(
            """INSERT INTO attachments(id, message_id, filename, size, content_type, sha256, status, error)
               VALUES (?,?,?,?,?,?,?,?)
               ON CONFLICT(id) DO UPDATE SET sha256=excluded.sha256, status=excluded.status, error=excluded.error""",
            (
                int(att["id"]),
                message_id,
                att.get("filename", "file"),
                att.get("size"),
                att.get("content_type"),
                sha256,
                status,
                error,
            ),
        )
        await self.conn.commit()

    async def get_attachment(self, attachment_id: int) -> dict[str, Any] | None:
        async with self.conn.execute("SELECT * FROM attachments WHERE id=?", (attachment_id,)) as cur:
            row = await cur.fetchone()
        return dict(row) if row else None

    async def get_asset(self, kind: str, ref: str) -> str | None:
        async with self.conn.execute("SELECT sha256 FROM assets WHERE kind=? AND ref=?", (kind, ref)) as cur:
            row = await cur.fetchone()
        return row[0] if row else None

    async def put_asset(self, kind: str, ref: str, sha256: str) -> None:
        await self.conn.execute(
            "INSERT INTO assets(kind, ref, sha256) VALUES (?,?,?) ON CONFLICT(kind, ref) DO UPDATE SET sha256=excluded.sha256",
            (kind, ref, sha256),
        )
        await self.conn.commit()

    async def all_blob_hashes(self) -> AsyncIterator[str]:
        async with self.conn.execute(
            "SELECT sha256 FROM attachments WHERE sha256 IS NOT NULL UNION SELECT sha256 FROM assets"
        ) as cur:
            async for row in cur:
                yield row[0]

    async def forget_user(self, user_id: int) -> tuple[int, list[str]]:
        """Remove a user's messages, attachments and role history. Returns (messages removed,
        blob hashes that are no longer referenced by anything and can be deleted)."""
        async with self.conn.execute(
            "SELECT a.sha256 FROM attachments a JOIN messages m ON a.message_id = m.id "
            "WHERE m.author_id=? AND a.sha256 IS NOT NULL",
            (user_id,),
        ) as cur:
            candidates = {r[0] for r in await cur.fetchall()}
        await self.conn.execute(
            "DELETE FROM attachments WHERE message_id IN (SELECT id FROM messages WHERE author_id=?)", (user_id,)
        )
        cur = await self.conn.execute("DELETE FROM messages WHERE author_id=?", (user_id,))
        removed = cur.rowcount
        await self.conn.execute("DELETE FROM member_roles WHERE user_id=?", (user_id,))
        await self.conn.execute("DELETE FROM members WHERE user_id=?", (user_id,))
        await self.conn.commit()
        orphans = []
        for sha in candidates:
            async with self.conn.execute(
                "SELECT 1 FROM attachments WHERE sha256=? UNION SELECT 1 FROM assets WHERE sha256=? LIMIT 1",
                (sha, sha),
            ) as c:
                if await c.fetchone() is None:
                    orphans.append(sha)
        return removed, orphans

    # ------------------------------------------------------------------ members
    async def record_member_roles(
        self, guild_id: int, user_id: int, roles: list[int], nick: str | None, is_bot: bool, username: str | None
    ) -> bool:
        """Append a history row if the member's roles/nick changed. Returns True if recorded."""
        roles_json = json.dumps(sorted(roles))
        async with self.conn.execute(
            "SELECT roles, nick FROM member_roles WHERE guild_id=? AND user_id=? ORDER BY recorded_at DESC, rowid DESC LIMIT 1",
            (guild_id, user_id),
        ) as cur:
            row = await cur.fetchone()
        if row and row["roles"] == roles_json and row["nick"] == nick:
            return False
        await self.conn.execute(
            "INSERT INTO member_roles(guild_id, user_id, recorded_at, roles, nick, is_bot, username) VALUES (?,?,?,?,?,?,?)",
            (guild_id, user_id, utcnow(), roles_json, nick, int(is_bot), username),
        )
        return True

    async def upsert_members(self, guild_id: int, members: list[dict[str, Any]]) -> None:
        """Record members from API/gateway member payloads (each has a ``user`` object)."""
        now = utcnow()
        rows = []
        for m in members:
            u = m.get("user") or {}
            if not u.get("id"):
                continue
            rows.append(
                (
                    guild_id,
                    int(u["id"]),
                    u.get("username"),
                    u.get("global_name"),
                    m.get("nick"),
                    int(bool(u.get("bot"))),
                    u.get("avatar"),
                    m.get("joined_at"),
                    now,
                    now,
                )
            )
        await self.conn.executemany(
            """INSERT INTO members(guild_id, user_id, username, global_name, nick, is_bot, avatar, joined_at,
                                   first_seen_at, last_seen_at)
               VALUES (?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(guild_id, user_id) DO UPDATE SET
                 username=COALESCE(excluded.username, members.username),
                 global_name=COALESCE(excluded.global_name, members.global_name),
                 nick=excluded.nick, is_bot=excluded.is_bot,
                 avatar=COALESCE(excluded.avatar, members.avatar),
                 joined_at=COALESCE(excluded.joined_at, members.joined_at),
                 last_seen_at=excluded.last_seen_at, left_at=NULL""",
            rows,
        )
        await self.conn.commit()

    async def mark_member_left(self, guild_id: int, user_id: int) -> None:
        await self.conn.execute(
            "UPDATE members SET left_at=? WHERE guild_id=? AND user_id=? AND left_at IS NULL",
            (utcnow(), guild_id, user_id),
        )
        await self.conn.commit()

    async def mark_unseen_members_left(self, guild_id: int, sweep_started: str) -> int:
        """After a *complete* member sweep: anyone not seen during it has left."""
        cur = await self.conn.execute(
            "UPDATE members SET left_at=? WHERE guild_id=? AND left_at IS NULL AND last_seen_at < ?",
            (utcnow(), guild_id, sweep_started),
        )
        await self.conn.commit()
        return cur.rowcount

    async def list_members(
        self, guild_id: int, *, include_left: bool = False, bots: bool | None = None
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM members WHERE guild_id=?"
        args: list[Any] = [guild_id]
        if not include_left:
            sql += " AND left_at IS NULL"
        if bots is not None:
            sql += " AND is_bot=?"
            args.append(int(bots))
        sql += " ORDER BY is_bot DESC, LOWER(COALESCE(username, '')), user_id"
        async with self.conn.execute(sql, args) as cur:
            return [dict(r) for r in await cur.fetchall()]

    async def commit(self) -> None:
        await self.conn.commit()

    async def member_roles_as_of(self, guild_id: int, as_of: str | None) -> dict[int, dict[str, Any]]:
        """Latest known roles per user at or before ``as_of`` (ISO time). None = latest."""
        as_of = as_of or "9999"
        sql = """
            SELECT m.user_id, m.roles, m.nick, m.is_bot, m.username FROM member_roles m
            JOIN (SELECT user_id, MAX(rowid) AS rid FROM member_roles
                  WHERE guild_id=? AND recorded_at<=? GROUP BY user_id) latest
              ON m.rowid = latest.rid
        """
        out: dict[int, dict[str, Any]] = {}
        async with self.conn.execute(sql, (guild_id, as_of)) as cur:
            async for r in cur:
                out[r["user_id"]] = {
                    "roles": [int(x) for x in json.loads(r["roles"])],
                    "nick": r["nick"],
                    "is_bot": bool(r["is_bot"]),
                    "username": r["username"],
                }
        return out

    async def member_roles_for(self, guild_id: int, user_id: int, as_of: str | None) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT roles, nick, username FROM member_roles WHERE guild_id=? AND user_id=? AND recorded_at<=? "
            "ORDER BY recorded_at DESC, rowid DESC LIMIT 1",
            (guild_id, user_id, as_of or "9999"),
        ) as cur:
            row = await cur.fetchone()
        if not row:
            return None
        return {"roles": [int(x) for x in json.loads(row["roles"])], "nick": row["nick"], "username": row["username"]}

    # ------------------------------------------------------------------ restore bookkeeping
    async def create_job(self, source: int, target: int, snapshot_id: int, options: dict[str, Any]) -> int:
        cur = await self.conn.execute(
            "INSERT INTO restore_jobs(source_guild_id, target_guild_id, snapshot_id, created_at, options, status) "
            "VALUES (?,?,?,?,?,?)",
            (source, target, snapshot_id, utcnow(), json.dumps(options), "running"),
        )
        await self.conn.commit()
        return cur.lastrowid

    async def get_job(self, job_id: int) -> dict[str, Any] | None:
        async with self.conn.execute("SELECT * FROM restore_jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        if not row:
            return None
        job = dict(row)
        job["options"] = json.loads(job["options"])
        return job

    async def set_job_status(self, job_id: int, status: str) -> None:
        await self.conn.execute("UPDATE restore_jobs SET status=? WHERE id=?", (status, job_id))
        await self.conn.commit()

    async def map_put(self, job_id: int, kind: str, old_id: int, new_id: int) -> None:
        await self.conn.execute(
            "INSERT INTO restore_map(job_id, kind, old_id, new_id) VALUES (?,?,?,?) "
            "ON CONFLICT(job_id, kind, old_id) DO UPDATE SET new_id=excluded.new_id",
            (job_id, kind, old_id, new_id),
        )
        await self.conn.commit()

    async def map_load(self, job_id: int, kind: str) -> dict[int, int]:
        async with self.conn.execute(
            "SELECT old_id, new_id FROM restore_map WHERE job_id=? AND kind=?", (job_id, kind)
        ) as cur:
            return {r[0]: r[1] for r in await cur.fetchall()}

    async def map_get(self, job_id: int, kind: str, old_id: int) -> int | None:
        async with self.conn.execute(
            "SELECT new_id FROM restore_map WHERE job_id=? AND kind=? AND old_id=?", (job_id, kind, old_id)
        ) as cur:
            row = await cur.fetchone()
        return row[0] if row else None

    async def progress_get(self, job_id: int, channel_id: int) -> tuple[int, bool]:
        async with self.conn.execute(
            "SELECT last_message_id, done FROM restore_progress WHERE job_id=? AND channel_id=?", (job_id, channel_id)
        ) as cur:
            row = await cur.fetchone()
        return (row[0], bool(row[1])) if row else (0, False)

    async def progress_set(self, job_id: int, channel_id: int, last_message_id: int, done: bool = False) -> None:
        await self.conn.execute(
            "INSERT INTO restore_progress(job_id, channel_id, last_message_id, done) VALUES (?,?,?,?) "
            "ON CONFLICT(job_id, channel_id) DO UPDATE SET last_message_id=excluded.last_message_id, done=excluded.done",
            (job_id, channel_id, last_message_id, int(done)),
        )
        await self.conn.commit()
