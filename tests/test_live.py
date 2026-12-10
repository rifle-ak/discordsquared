"""Live gateway capture and the mass-deletion alarm."""

import json

import pytest

from discordsquared.blobs import BlobStore
from discordsquared.bot import Daemon, make_client
from discordsquared.config import Settings
from discordsquared.db import Archive

GID = 123


@pytest.fixture
async def daemon(tmp_path):
    archive = await Archive.open(tmp_path / "a.db")
    settings = Settings(data_dir=tmp_path, guilds=[GID])
    d = Daemon(make_client(live=True), settings, archive, BlobStore(tmp_path / "b"))

    class Engine:
        async def store_messages(self, gid, batch):
            await archive.upsert_messages(gid, batch)

    d.engine = Engine()
    yield d, archive
    await d.close()
    await archive.close()


async def _drain(d):
    import asyncio

    while d._tasks:
        await asyncio.gather(*list(d._tasks), return_exceptions=True)


async def test_live_create_edit_delete(daemon):
    d, archive = daemon
    m = {
        "id": "500",
        "channel_id": "9",
        "guild_id": str(GID),
        "content": "hi",
        "author": {"id": "1"},
        "member": {"nick": "x"},
    }
    await d.on_socket_raw_receive(json.dumps({"op": 0, "t": "MESSAGE_CREATE", "d": m}))
    await _drain(d)
    assert (await archive.get_message(500))["content"] == "hi"
    await d.on_socket_raw_receive(
        json.dumps(
            {
                "op": 0,
                "t": "MESSAGE_UPDATE",
                "d": {"id": "500", "channel_id": "9", "guild_id": str(GID), "content": "edited"},
            }
        )
    )
    await _drain(d)
    got = await archive.get_message(500)
    assert got["content"] == "edited" and got["_dsq_history"][0]["content"] == "hi"
    assert "member" not in got and "guild_id" not in got
    await d.on_socket_raw_receive(
        json.dumps({"op": 0, "t": "MESSAGE_DELETE", "d": {"id": "500", "channel_id": "9", "guild_id": str(GID)}})
    )
    await _drain(d)
    rows = [r async for r in archive.iter_messages(9)]
    assert rows[0][2] is not None  # flagged deleted, content kept


async def test_other_guilds_ignored(daemon):
    d, archive = daemon
    m = {"id": "501", "channel_id": "9", "guild_id": "999", "content": "x", "author": {"id": "1"}}
    await d.on_socket_raw_receive(json.dumps({"op": 0, "t": "MESSAGE_CREATE", "d": m}))
    await _drain(d)
    assert await archive.get_message(501) is None


async def test_nuke_alarm_fires_once(daemon, caplog):
    d, _ = daemon
    for i in range(12):
        d._track_deletes(GID, 50, f"channel #{i}")
    alarms = [r for r in caplog.records if r.levelname == "CRITICAL"]
    assert len(alarms) == 1 and "mass deletion" in alarms[0].getMessage()


def test_alert_webhook_must_be_discord(tmp_path):
    with pytest.raises(ValueError):
        Daemon(make_client(live=True), Settings(data_dir=tmp_path), None, None, alert_webhook="https://evil.example/x")


async def test_live_join_leave_updates_roster(daemon):
    d, archive = daemon
    u = {"id": "42", "username": "newbie"}
    await d.on_socket_raw_receive(
        json.dumps({"op": 0, "t": "GUILD_MEMBER_ADD", "d": {"guild_id": str(GID), "user": u, "roles": []}})
    )
    await _drain(d)
    assert [m["username"] for m in await archive.list_members(GID)] == ["newbie"]
    await d.on_socket_raw_receive(
        json.dumps({"op": 0, "t": "GUILD_MEMBER_REMOVE", "d": {"guild_id": str(GID), "user": u}})
    )
    await _drain(d)
    assert await archive.list_members(GID) == []
    assert len(await archive.list_members(GID, include_left=True)) == 1


async def test_temporary_channel_deletes_do_not_trip_alarm(daemon, caplog):
    import time

    d, _ = daemon
    fresh = (int(time.time() * 1000) - 60_000 - 1420070400000) << 22  # created a minute ago
    for i in range(30):
        await d._channel_delete(GID, {"id": str(fresh + i), "name": f"temp-{i}"})
    await _drain(d)
    assert not [r for r in caplog.records if r.levelname == "CRITICAL"]
