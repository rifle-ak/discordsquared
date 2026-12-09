"""Member roster, bot list and their exports."""

import asyncio
import csv
import io
import os
import stat

import pytest

from discordsquared import cli, exports
from discordsquared.db import Archive
from discordsquared.restore import plan as P


def member(uid, username, *, bot=False, nick=None, global_name=None):
    return {
        "user": {"id": str(uid), "username": username, "global_name": global_name, "bot": bot},
        "nick": nick,
        "joined_at": "2024-01-01T00:00:00+00:00",
        "roles": [],
    }


@pytest.fixture
async def db(tmp_path):
    a = await Archive.open(tmp_path / "a.db")
    yield a
    await a.close()


async def test_roster_tracks_leavers_and_rejoiners(db):
    await db.upsert_members(1, [member(10, "alice"), member(11, "bob"), member(12, "mee6", bot=True)])
    await db.conn.execute("UPDATE members SET last_seen_at='2024-01-01T00:00:00+00:00'")
    await db.commit()
    # Next full pass only sees alice and the bot: bob left (or was kicked).
    await db.upsert_members(1, [member(10, "alice"), member(12, "mee6", bot=True)])
    assert await db.mark_unseen_members_left(1, "2025-01-01T00:00:00+00:00") == 1
    present = {m["username"] for m in await db.list_members(1)}
    everyone = {m["username"] for m in await db.list_members(1, include_left=True)}
    assert present == {"alice", "mee6"} and everyone == {"alice", "bob", "mee6"}
    assert [m["username"] for m in await db.list_members(1, include_left=True, bots=True)] == ["mee6"]
    # Bob comes back: no longer marked as left, first_seen kept.
    await db.upsert_members(1, [member(11, "bob")])
    bob = next(m for m in await db.list_members(1) if m["username"] == "bob")
    assert bob["left_at"] is None


async def test_gateway_payload_without_names_keeps_old_ones(db):
    await db.upsert_members(1, [member(10, "alice", global_name="Alice")])
    await db.upsert_members(1, [{"user": {"id": "10"}, "nick": "Ally"}])  # partial update
    m = (await db.list_members(1))[0]
    assert (m["username"], m["global_name"], m["nick"]) == ("alice", "Alice", "Ally")


async def test_forget_user_removes_roster_entry(db):
    await db.upsert_members(1, [member(10, "alice"), member(11, "bob")])
    await db.forget_user(10)
    assert [m["username"] for m in await db.list_members(1, include_left=True)] == ["bob"]


def test_csv_neutralises_formulas():
    rows = [
        {
            "user_id": 10,
            "username": '=HYPERLINK("http://evil")',
            "global_name": "+1",
            "nick": "@x",
            "is_bot": 0,
            "joined_at": None,
            "first_seen_at": "a",
            "last_seen_at": "b",
            "left_at": None,
        }
    ]
    out = list(csv.reader(io.StringIO(exports.members_csv(rows, {10: [5]}, {5: "-Mods"}))))
    assert out[0] == exports.MEMBER_COLUMNS
    assert out[1][1].startswith("'=") and out[1][2] == "'+1" and out[1][3] == "'@x" and out[1][5] == "'-Mods"


def test_bot_list_includes_kicked_bots_with_permissions():
    snap = {
        "roles": [{"id": "7", "name": "Carl", "permissions": str(1 << 3), "tags": {"bot_id": "300"}}],
        "bots": [{"id": "300", "username": "carl"}, {"id": "301", "username": "dyno"}],
    }
    roster = [{"user_id": 300, "username": "carl", "global_name": None, "left_at": "2026-01-01"}]
    bots = {b["id"]: b for b in exports.bot_list(roster, snap, 999)}
    assert bots["300"]["left_at"] == "2026-01-01" and bots["300"]["has_admin"]
    assert "permissions=8" in bots["300"]["invite_url"] and "guild_id=999" in bots["300"]["invite_url"]
    assert bots["301"]["permissions"] == "0"


def test_invite_url():
    assert P.bot_invite_url(5, "2048") == (
        "https://discord.com/oauth2/authorize?client_id=5&scope=bot+applications.commands&permissions=2048"
    )


def test_cli_members_csv_is_private(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DSQ_DATA_DIR", str(tmp_path))

    async def seed():
        a = await Archive.open(tmp_path / "archive.sqlite3")
        await a.upsert_members(1, [member(10, "alice"), member(12, "carl", bot=True)])
        await a.record_member_roles(1, 10, [5], None, False, "alice")
        await a.commit()
        await a.close()

    asyncio.run(seed())
    out = tmp_path / "members.csv"
    assert cli.main(["members", "--guild", "1", "--csv", str(out)]) == 0
    assert stat.S_IMODE(os.stat(out).st_mode) == 0o600
    rows = list(csv.DictReader(out.open()))
    assert {r["username"] for r in rows} == {"alice", "carl"}
    assert cli.main(["bots", "--guild", "1"]) == 0
    assert "client_id=12" in capsys.readouterr().out
