"""Back up a fake server, wipe/lose it, restore into a brand-new server, then resume."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from fake_discord import FakeApi, FakeWebhook, fake_client, nid

from discordsquared.backup import BackupEngine
from discordsquared.blobs import BlobStore
from discordsquared.db import Archive
from discordsquared.restore.engine import RestoreEngine, RestoreOptions

SRC, DST = 111_000_000_000_000_001, 222_000_000_000_000_002
ALICE, BOB, CAROL = 400_000_000_000_000_001, 400_000_000_000_000_002, 400_000_000_000_000_003


def sf(day: int, n: int = 0) -> int:
    ms = int(datetime(2024, 3, day, 12, tzinfo=timezone.utc).timestamp() * 1000) - 1420070400000
    return (ms << 22) + n


def msg(mid, cid, author, content="", **kw):
    return {
        "id": str(mid),
        "channel_id": str(cid),
        "type": 0,
        "content": content,
        "author": {"id": str(author), "username": f"user{author % 10}"},
        "attachments": [],
        "embeds": [],
        **kw,
    }


@pytest.fixture
async def world(tmp_path):
    api = FakeApi()
    src = api.add_guild(SRC, "Big Community")
    mods, members = nid(), nid()
    src.roles[mods] = {"id": str(mods), "name": "Mods", "permissions": str(1 << 2), "position": 3}
    src.roles[members] = {"id": str(members), "name": "Members", "permissions": "0", "position": 2}

    cat, rules, general, news, forum = nid(), nid(), nid(), nid(), nid()
    wave = nid()
    src.emojis[wave] = {"id": str(wave), "name": "wave", "roles": [str(members)], "animated": False}
    src.channels[cat] = {"id": str(cat), "type": 4, "name": "Info", "position": 0}
    src.channels[rules] = {
        "id": str(rules),
        "type": 0,
        "name": "rules",
        "parent_id": str(cat),
        "position": 0,
        "permission_overwrites": [
            {"id": str(SRC), "type": 0, "allow": "0", "deny": "2048"},
            {"id": str(mods), "type": 0, "allow": "2048", "deny": "0"},
        ],
    }
    src.channels[general] = {
        "id": str(general),
        "type": 0,
        "name": "general",
        "position": 1,
        "permission_overwrites": [{"id": str(CAROL), "type": 1, "allow": "0", "deny": "2048"}],
    }
    src.channels[news] = {"id": str(news), "type": 5, "name": "announcements", "position": 2}
    wip_tag = nid()
    src.channels[forum] = {
        "id": str(forum),
        "type": 15,
        "name": "art",
        "position": 3,
        "available_tags": [{"id": str(wip_tag), "name": "wip", "moderated": False}],
    }

    m1, m2, m3, m4, join, gone_old, gone_new = (sf(1, 1), sf(1, 2), sf(2, 3), sf(2, 4), sf(2, 5), sf(3, 6), sf(3, 7))
    att = nid()
    src.messages[general] = [
        msg(m1, general, ALICE, f"read <#{rules}> @everyone <@&{members}> <:wave:{wave}>"),
        msg(m2, general, BOB, "agreed", message_reference={"type": 0, "message_id": str(m1)}),
        msg(
            m3,
            general,
            ALICE,
            "pic",
            attachments=[
                {
                    "id": str(att),
                    "filename": "cat.png",
                    "size": 3,
                    "url": "https://cdn.discordapp.com/attachments/x/cat.png",
                }
            ],
        ),
        msg(m4, general, BOB, "thread starter"),
        {**msg(join, general, CAROL), "type": 7},
        msg(gone_old, general, CAROL, "user deleted this themselves"),
        msg(gone_new, general, ALICE, "wiped by the attacker"),
    ]
    src.pins[general] = [m1]
    src.channels[m4] = {
        "id": str(m4),
        "type": 11,
        "name": "side chat",
        "parent_id": str(general),
        "last_message_id": str(sf(4, 1)),
        "thread_metadata": {"archived": True, "locked": False, "auto_archive_duration": 1440},
    }
    src.messages[m4] = [msg(sf(4, 1), m4, ALICE, "in thread")]

    post = sf(5, 1)
    src.channels[post] = {
        "id": str(post),
        "type": 11,
        "name": "my drawing",
        "parent_id": str(forum),
        "applied_tags": [str(wip_tag)],
        "last_message_id": str(sf(5, 2)),
        "thread_metadata": {"archived": False},
    }
    src.messages[post] = [msg(post, post, BOB, "look at this"), msg(sf(5, 2), post, ALICE, "nice")]
    for cid, ms in src.messages.items():
        if cid in src.channels and src.channels[cid]["type"] in (0, 5):
            src.channels[cid]["last_message_id"] = ms[-1]["id"]

    src.members[ALICE] = {
        "user": {"id": str(ALICE), "username": "alice"},
        "roles": [str(mods), str(members)],
        "nick": "Ally",
    }
    src.members[BOB] = {"user": {"id": str(BOB), "username": "bob"}, "roles": [str(members)]}
    src.bans = [{"user": {"id": "666", "username": "spammer"}, "reason": "spam"}]

    archive = await Archive.open(tmp_path / "a.db")
    blobs = BlobStore(tmp_path / "blobs")

    async def fake_download(session, url, *, max_bytes, attempts=4):
        return blobs.put_bytes(b"PNG" if "cat" in url else b"x")

    blobs.download = fake_download  # type: ignore[method-assign]
    ids = dict(
        mods=mods,
        members=members,
        cat=cat,
        rules=rules,
        general=general,
        news=news,
        forum=forum,
        m1=m1,
        m2=m2,
        m4=m4,
        gone_old=gone_old,
        gone_new=gone_new,
        post=post,
        wip=wip_tag,
    )
    yield api, archive, blobs, ids
    await archive.close()


async def backup(api, archive, blobs):
    eng = BackupEngine(api, archive, blobs, None, max_attachment_bytes=10_000_000)
    return await eng.run(SRC)


def restorer(api, archive, blobs, opts, job_id=None, target=DST):
    eng = RestoreEngine(
        fake_client(),
        archive,
        blobs,
        source_guild=SRC,
        target_guild=target,
        snapshot_id=None,
        options=opts,
        job_id=job_id,
    )
    eng.api = api
    hooks: dict[int, FakeWebhook] = {}

    async def webhook(cid):
        return hooks.setdefault(cid, FakeWebhook(api, cid))

    eng._webhook = webhook  # type: ignore[method-assign]
    return eng, hooks


async def test_backup_captures_everything(world):
    api, archive, blobs, ids = world
    report = await backup(api, archive, blobs)
    assert report["snapshot_new"]
    assert report["messages"]["new_messages"] == 10
    _, _, snap = await archive.get_snapshot(SRC)
    assert "SECRET-TOKEN" not in str(snap), "webhook tokens must never be archived"
    assert snap["bans"][0]["user_id"] == "666"
    async with archive.conn.execute("SELECT status, sha256 FROM attachments") as cur:
        rows = await cur.fetchall()
    assert [r[0] for r in rows] == ["ok"] and blobs.read(rows[0][1]) == b"PNG"
    # Second run: nothing new, snapshot deduplicated, unchanged channels not re-fetched.
    report2 = await backup(api, archive, blobs)
    assert not report2["snapshot_new"]
    assert report2["messages"]["new_messages"] == 0


async def test_restore_into_new_server_and_resume(world):
    api, archive, blobs, ids = world
    await backup(api, archive, blobs)
    # Alice deleted her own message long ago; the attacker wiped another after the snapshot.
    await archive.conn.execute("UPDATE messages SET deleted_at='2000-01-01' WHERE id=?", (ids["gone_old"],))
    await archive.conn.execute("UPDATE messages SET deleted_at='2999-01-01' WHERE id=?", (ids["gone_new"],))
    await archive.commit()

    dst = api.add_guild(DST, "Rebuilt")
    dst.members[ALICE] = {"user": {"id": str(ALICE), "username": "alice"}, "roles": []}

    eng, hooks = restorer(api, archive, blobs, RestoreOptions())
    report = await eng.run()

    # Roles: recreated, privileged one too (the role itself is fine; *granting* it is gated).
    names = {r["name"]: r for r in dst.roles.values()}
    assert {"Mods", "Members"} <= names.keys()
    assert names["Mods"]["position"] > names["Members"]["position"]

    # Channels: announcement fell back to text (target isn't Community), overwrites remapped.
    by_name = {c["name"]: c for c in dst.channels.values() if c.get("type") not in (10, 11, 12)}
    assert by_name["announcements"]["type"] == 0
    rules_ow = {o["id"] for o in by_name["rules"]["permission_overwrites"]}
    assert rules_ow == {str(DST), names["Mods"]["id"]}
    assert by_name["general"]["permission_overwrites"] == []  # Carol isn't in the new server
    assert by_name["rules"]["parent_id"] == by_name["Info"]["id"]
    assert any("per-member" in w for w in report.warnings)

    # Messages in #general, in order, with remaps and no pings.
    new_general = int(by_name["general"]["id"])
    sent = [m for m in dst.messages[new_general] if m["username"] != "📅"]
    contents = [m["content"] or "" for m in sent]
    assert f"<#{by_name['rules']['id']}>" in contents[0]
    assert f"<@&{names['Members']['id']}>" in contents[0]
    assert "@everyone" not in contents[0]
    new_wave = next(e for e in dst.emojis.values() if e["name"] == "wave")
    assert f"<:wave:{new_wave['id']}>" in contents[0]
    assert new_wave["roles"] == [names["Members"]["id"]]
    assert f"<#{by_name['rules']['id']}>" in contents[1]  # reply snippet is remapped too
    assert contents[1].startswith("-# ↪ replying to [Ally](https://discord.com/channels/")
    assert sent[2]["files"] == ["cat.png"]
    assert not any("deleted this themselves" in c for c in contents)
    assert any("wiped by the attacker" in c for c in contents)
    assert not any(m["content"] == "" and not m["files"] for m in sent)  # join message skipped
    assert sent[0]["username"] == "Ally"  # nickname as of the snapshot
    assert any(m["username"] == "📅" for m in dst.messages[new_general])  # day dividers

    # Pin restored on the new copy of m1.
    assert int(sent[0]["id"]) in dst.pins[new_general]

    # Thread created from the replayed starter message, then archived like the original.
    new_m4 = int(sent[3]["id"])
    assert dst.channels[new_m4].get("_from_message")
    assert dst.messages[new_m4][-1]["content"].startswith("in thread")
    assert dst.channels[new_m4]["thread_metadata"]["archived"] is True

    # Forum post recreated with its tag; starter + reply both present.
    posts = [c for c in dst.channels.values() if c.get("name") == "my drawing"]
    assert len(posts) == 1
    post_id = int(posts[0]["id"])
    new_tag = by_name["art"]["available_tags"][0]["id"]
    assert posts[0]["applied_tags"] == [int(new_tag)]
    assert [m["content"].split("\n")[0] for m in dst.messages[post_id] if m["username"] != "📅"] == [
        "look at this",
        "nice",
    ]

    # Bans restored; Alice gets Members but not the privileged Mods role.
    assert any(b["user"]["id"] == "666" for b in dst.bans)
    alice_roles = set(dst.members[ALICE]["roles"])
    assert names["Members"]["id"] in alice_roles and names["Mods"]["id"] not in alice_roles
    assert any("moderation/admin" in m for m in report.manual)

    # Resume the same job: nothing is duplicated.
    before_channels, before_roles = len(dst.channels), len(dst.roles)
    before_msgs = sum(len(v) for v in dst.messages.values())
    eng2, _ = restorer(api, archive, blobs, RestoreOptions(), job_id=eng.job_id)
    r2 = await eng2.run()
    assert len(dst.channels) == before_channels
    assert len(dst.roles) == before_roles
    assert sum(len(v) for v in dst.messages.values()) == before_msgs
    assert r2.messages_sent == 0


async def test_same_server_only_restores_missing(world):
    api, archive, blobs, ids = world
    await backup(api, archive, blobs)
    src = api.guilds[SRC]
    # Attacker deletes #rules and purges one message from #general, after the incident started.
    del src.channels[ids["rules"]]
    await archive.conn.execute("UPDATE messages SET deleted_at='2999-01-01T00:00:00+00:00' WHERE id=?", (ids["m2"],))
    await archive.commit()
    calls_before = len(api.calls)

    opts = RestoreOptions(components={"roles", "channels", "messages"}, before="2998-01-01T00:00:00+00:00")
    eng, hooks = restorer(api, archive, blobs, opts, target=SRC)
    await eng.run()
    created = [c for c in api.calls[calls_before:] if c[0] in ("create_channel", "create_role")]
    assert created == [("create_channel", SRC, "rules", 0)], created
    # #general still exists: only the purged message comes back.
    replayed = [m for m in src.messages[ids["general"]] if "username" in m and m["username"] != "📅"]
    assert len(replayed) == 1 and "agreed" in replayed[0]["content"]


async def test_dry_run_changes_nothing(world):
    api, archive, blobs, _ = world
    await backup(api, archive, blobs)
    api.add_guild(DST, "Rebuilt")
    calls_before = len(api.calls)
    eng, hooks = restorer(api, archive, blobs, RestoreOptions(dry_run=True))
    report = await eng.run()
    assert len(api.calls) == calls_before
    assert not hooks
    assert report.created.get("channels", 0) >= 5 and report.messages_sent > 0
    assert await archive.get_job(1) is None


async def test_refuses_without_admin(world):
    api, archive, blobs, _ = world
    await backup(api, archive, blobs)
    dst = api.add_guild(DST, "Rebuilt")
    for r in dst.roles.values():
        if r.get("managed"):
            r["permissions"] = "0"
    eng, _ = restorer(api, archive, blobs, RestoreOptions())
    with pytest.raises(PermissionError):
        await eng.run()


async def test_forbidden_channel_does_not_abort_backup(world):
    api, archive, blobs, ids = world
    api.guilds[SRC].channels[ids["news"]]["_forbidden"] = True
    api.guilds[SRC].messages[ids["news"]] = [msg(sf(9), ids["news"], ALICE, "secret")]
    api.guilds[SRC].channels[ids["news"]]["last_message_id"] = str(sf(9))
    report = await backup(api, archive, blobs)
    assert report["messages"]["forbidden"] == 1
    assert report["messages"]["new_messages"] == 10


async def test_rotation_never_loses_pre_incident_snapshot(world):
    api, archive, blobs, ids = world
    eng = BackupEngine(api, archive, blobs, None, max_attachment_bytes=10_000_000, keep_snapshots=2)
    src = api.guilds[SRC]
    for i in range(3):  # healthy growth: a few structure changes over time
        cid = nid()
        src.channels[cid] = {"id": str(cid), "type": 0, "name": f"extra{i}", "position": 10 + i}
        await eng.run(SRC, messages=False)
    good = (await archive.list_snapshots(SRC))[-1]["id"]
    assert len(await archive.list_snapshots(SRC)) == 2

    # Nuke: most channels deleted, then several more 12-hour backups run before anyone notices.
    for cid in [c for c in src.channels if src.channels[c]["type"] != 11][:7]:
        del src.channels[cid]
    report = await eng.run(SRC, messages=False)
    assert any("protected" in e for e in report["errors"])
    for i in range(4):
        cid = nid()
        src.channels[cid] = {"id": str(cid), "type": 0, "name": f"spam{i}", "position": 30 + i}
        await eng.run(SRC, messages=False)

    snaps = await archive.list_snapshots(SRC)
    assert good in [s["id"] for s in snaps]
    assert [s["protected"] for s in snaps if s["id"] == good] == [True]
    assert len([s for s in snaps if not s["protected"]]) == 2


async def test_backup_keeps_full_roster_after_mass_kick(world):
    api, archive, blobs, ids = world
    await backup(api, archive, blobs)
    del api.guilds[SRC].members[BOB]  # kicked
    await archive.conn.execute("UPDATE members SET last_seen_at='2000-01-01T00:00:00+00:00'")
    await archive.commit()
    report = await backup(api, archive, blobs)
    assert report["members_left_since_last_pass"] == 1
    everyone = {m["username"]: m for m in await archive.list_members(SRC, include_left=True)}
    assert {"alice", "bob", "dsq"} <= everyone.keys()
    assert everyone["bob"]["left_at"] and not everyone["alice"]["left_at"]


async def test_backup_writes_progress_status(world, tmp_path):
    import json

    api, archive, blobs, _ = world
    eng = BackupEngine(api, archive, blobs, None, max_attachment_bytes=10_000_000, status_dir=tmp_path)
    await eng.run(SRC)
    status = json.loads((tmp_path / f"status-{SRC}.json").read_text())
    assert status["phase"] == "done"
    assert status["messages_this_pass"] == 10 and status["files_this_pass"] == 1
    assert status["channels_done"] == status["channels_total"] > 0


async def test_network_error_in_one_channel_does_not_abort_pass(world):
    import aiohttp

    api, archive, blobs, ids = world
    real = api.messages_after

    async def flaky(cid, after):
        if cid == ids["general"]:
            raise aiohttp.ClientOSError(104, "Connection reset by peer")
        return await real(cid, after)

    api.messages_after = flaky
    report = await backup(api, archive, blobs)
    assert report["incomplete"] and report["messages"]["failed"] == 1
    assert report["messages"]["new_messages"] == 3  # the thread and forum post still got archived
    # Connection is back: the retry pass picks up #general.
    api.messages_after = real
    report = await backup(api, archive, blobs)
    assert "incomplete" not in report and report["messages"]["new_messages"] == 7
