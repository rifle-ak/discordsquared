import pytest

from discordsquared.blobs import BlobStore, is_allowed_url
from discordsquared.db import Archive


@pytest.fixture
async def db(tmp_path):
    a = await Archive.open(tmp_path / "a.db")
    yield a
    await a.close()


def test_blobstore_dedupe_and_verify(tmp_path):
    b = BlobStore(tmp_path / "blobs")
    x = b.put_bytes(b"hello")
    y = b.put_bytes(b"hello")
    assert x == y and b.exists(x.sha256) and b.read(x.sha256) == b"hello" and b.verify(x.sha256)
    with pytest.raises(ValueError):
        b.path_for("../../etc/passwd")


def test_url_allowlist():
    assert is_allowed_url("https://cdn.discordapp.com/attachments/1/2/a.png?ex=1")
    assert is_allowed_url("https://media.discordapp.net/stickers/1.gif")
    assert not is_allowed_url("http://cdn.discordapp.com/x")
    assert not is_allowed_url("https://evil.com/cdn.discordapp.com")
    assert not is_allowed_url("https://cdn.discordapp.com.evil.com/x")
    assert not is_allowed_url("https://cdn.discordapp.com:8443/x")
    assert not is_allowed_url("file:///etc/passwd")


async def test_snapshot_dedupe_ignores_volatile(db):
    data = {"guild": {"id": "1", "approximate_member_count": 5}, "channels": [{"id": "2", "last_message_id": "9"}]}
    sid, new = await db.add_snapshot(1, data, {})
    assert new
    data["guild"]["approximate_member_count"] = 6
    data["channels"][0]["last_message_id"] = "10"
    sid2, new2 = await db.add_snapshot(1, data, {})
    assert sid2 == sid and not new2
    data["channels"].append({"id": "3"})
    sid3, new3 = await db.add_snapshot(1, data, {})
    assert new3 and sid3 != sid
    # Old snapshot is still there, untouched.
    _, _, old = await db.get_snapshot(1, sid)
    assert len(old["channels"]) == 1


async def test_edit_history_survives_resweep(db):
    m = {"id": "100", "channel_id": "5", "content": "original", "author": {"id": "1"}}
    await db.upsert_messages(1, [m])
    await db.apply_edit(100, {"content": "vandalised", "edited_timestamp": "x"})
    await db.upsert_messages(1, [{**m, "content": "vandalised"}])  # a later sweep sees the new content
    got = await db.get_message(100)
    assert got["content"] == "vandalised"
    assert got["_dsq_history"] == [{"content": "original", "edited_timestamp": None}]


async def test_deletes_are_flags_not_removals(db):
    await db.upsert_messages(1, [{"id": "100", "channel_id": "5", "content": "x", "author": {"id": "1"}}])
    await db.mark_deleted([100])
    rows = [r async for r in db.iter_messages(5)]
    assert len(rows) == 1 and rows[0][2] is not None


async def test_member_role_history_as_of(db):
    await db.record_member_roles(1, 42, [10, 11], None, False, "u")
    await db.commit()
    await db.conn.execute("UPDATE member_roles SET recorded_at='2024-01-01T00:00:00+00:00'")
    await db.commit()
    # Attacker strips roles later.
    assert await db.record_member_roles(1, 42, [], None, False, "u")
    assert not await db.record_member_roles(1, 42, [], None, False, "u")  # unchanged -> no row
    await db.commit()
    before = await db.member_roles_as_of(1, "2024-06-01T00:00:00+00:00")
    assert before[42]["roles"] == [10, 11]
    latest = await db.member_roles_as_of(1, None)
    assert latest[42]["roles"] == []
    one = await db.member_roles_for(1, 42, "2024-06-01T00:00:00+00:00")
    assert one["roles"] == [10, 11]


async def test_snapshot_before(db):
    a, _ = await db.add_snapshot(1, {"v": 1}, {})
    await db.conn.execute("UPDATE snapshots SET created_at='2024-01-01T00:00:00+00:00' WHERE id=?", (a,))
    b, _ = await db.add_snapshot(1, {"v": 2}, {})
    await db.conn.execute("UPDATE snapshots SET created_at='2024-02-01T00:00:00+00:00' WHERE id=?", (b,))
    await db.commit()
    assert await db.snapshot_id_before(1, "2024-01-15T00:00:00+00:00") == a
    assert await db.snapshot_id_before(1, "2024-03-01T00:00:00+00:00") == b
    with pytest.raises(LookupError):
        await db.snapshot_id_before(1, "2023-01-01T00:00:00+00:00")


async def test_forget_user_keeps_shared_blobs(db):
    m1 = {"id": "1", "channel_id": "5", "author": {"id": "7"}}
    m2 = {"id": "2", "channel_id": "5", "author": {"id": "8"}}
    await db.upsert_messages(1, [m1, m2])
    await db.record_attachment({"id": "10", "filename": "a"}, 1, sha256="a" * 64, status="ok")
    await db.record_attachment({"id": "11", "filename": "b"}, 1, sha256="b" * 64, status="ok")
    await db.record_attachment({"id": "12", "filename": "b"}, 2, sha256="b" * 64, status="ok")  # same file
    await db.record_member_roles(1, 7, [3], None, False, "u")
    await db.commit()
    removed, orphans = await db.forget_user(7)
    assert removed == 1
    assert orphans == ["a" * 64]  # "b" is still used by user 8's message
    assert await db.get_message(1) is None and await db.get_message(2) is not None
    assert await db.member_roles_for(1, 7, None) is None
