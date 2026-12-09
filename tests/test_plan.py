from discordsquared.restore import plan as P


def maps():
    return P.IdMaps(role={10: 110}, channel={20: 120}, emoji={30: 130})


def test_remap_content_mentions_and_emoji():
    out = P.remap_content("hi <#20> <@&10> <:wave:30> <a:dance:31> <#99> <@5>", maps())
    assert out == "hi <#120> <@&110> <:wave:130> <a:dance:31> <#99> <@5>"


def test_defang_everyone():
    assert "@everyone" not in P.defang_everyone("hey @everyone and @here")


def test_overwrites_mapping_and_drop():
    ows = [
        {"id": "1", "type": 0, "allow": "0", "deny": "2048"},  # @everyone of old guild 1
        {"id": "10", "type": 0, "allow": "1024", "deny": "0"},
        {"id": "11", "type": 0, "allow": "1", "deny": "0"},  # unmapped
        {"id": "555", "type": 1, "allow": "1", "deny": "0"},  # member: unchanged id
    ]
    out, dropped = P.map_overwrites(ows, maps(), old_guild=1, new_guild=2)
    assert [o["id"] for o in out] == ["2", "110", "555"]
    assert dropped == ["role 11"]


def test_roles_to_create_order_skips_managed_and_everyone():
    roles = [
        {"id": "1", "name": "@everyone", "position": 0},
        {"id": "2", "name": "low", "position": 1},
        {"id": "3", "name": "high", "position": 5},
        {"id": "4", "name": "botrole", "position": 3, "managed": True},
    ]
    assert [r["name"] for r in P.roles_to_create(roles, 1)] == ["high", "low"]


def test_channel_payload_fallback_and_bitrate():
    ch = {"id": "50", "name": "news", "type": 5, "parent_id": "20", "position": 3}
    p, notes = P.channel_payload(ch, maps(), old_guild=1, new_guild=2, tier=0, community=False)
    assert p["type"] == 0 and p["parent_id"] == "120" and notes
    v = {"id": "51", "name": "vc", "type": 2, "bitrate": 384000}
    p, _ = P.channel_payload(v, maps(), old_guild=1, new_guild=2, tier=1, community=True)
    assert p["bitrate"] == 128000


def test_forum_tags_emoji_mapping():
    ch = {
        "id": "60",
        "name": "art",
        "type": 15,
        "available_tags": [
            {"id": "7", "name": "wip", "emoji_id": "30"},
            {"id": "8", "name": "done", "emoji_name": "✅"},
        ],
        "default_reaction_emoji": {"emoji_id": "30", "emoji_name": None},
    }
    p, _ = P.channel_payload(ch, maps(), old_guild=1, new_guild=2, tier=0, community=True)
    assert p["available_tags"][0]["emoji_id"] == "130"
    assert p["available_tags"][1]["emoji_name"] == "✅"
    assert p["default_reaction_emoji"] == {"emoji_id": "130"}


def test_split_content_respects_limit():
    text = ("line\n" * 1000).strip()
    parts = P.split_content(text)
    assert all(len(x) <= 2000 for x in parts)
    assert "".join(p.replace("\n", "") for p in parts) == text.replace("\n", "")


def test_webhook_username_rules():
    assert "discord" not in P.webhook_username("Discord Mod").lower()
    assert "clyde" not in P.webhook_username("clyde").lower()
    assert len(P.webhook_username("x" * 200)) == 80
    assert P.webhook_username("  ") == "Unknown user"
    assert P.webhook_username("everyone") == "Unknown user"


def _msg(**kw):
    base = {"id": str(1 << 40), "type": 0, "content": "", "author": {"id": "1", "username": "u"}}
    base.update(kw)
    return base


def test_render_files_grouping_and_too_large():
    atts = [P.AttachmentInfo(f"f{i}.png", 1_000_000, "ok", f"{i:064x}") for i in range(12)]
    atts.append(P.AttachmentInfo("huge.mp4", 200_000_000, "ok", "f" * 64))
    atts.append(P.AttachmentInfo("gone.zip", 5, "failed"))
    outs = P.render_message(_msg(content="hello"), maps=maps(), attachments=atts, filesize_limit=10 * 1024 * 1024)
    files = [f for o in outs for f in o.files]
    assert len(files) == 12
    assert all(len(o.files) <= 10 for o in outs)
    assert all(sum(f.size for f in o.files) <= 10 * 1024 * 1024 for o in outs)
    assert "huge.mp4" in outs[0].content and "gone.zip" in outs[0].content


def test_render_reply_poll_sticker_embed():
    msg = _msg(
        content="answer",
        sticker_items=[{"id": "1", "name": "blob"}],
        poll={
            "question": {"text": "Best?"},
            "answers": [{"answer_id": 1, "poll_media": {"text": "A"}}],
            "results": {"answer_counts": [{"id": 1, "count": 4}]},
        },
        embeds=[{"type": "rich", "title": "t", "description": "<#20>"}, {"type": "link", "url": "x"}],
    )
    outs = P.render_message(
        msg,
        maps=maps(),
        attachments=[],
        filesize_limit=10,
        reply=("Bob", "original text", "https://discord.com/channels/1/2/3"),
    )
    c = outs[0].content
    assert c.startswith("-# ↪ replying to [Bob](https://discord.com/channels/1/2/3)")
    assert "📊 **Best?**" in c and "4 vote(s)" in c and "[sticker: blob]" in c
    assert outs[0].embeds == [{"title": "t", "description": "<#120>"}]


def test_render_empty_returns_nothing():
    assert P.render_message(_msg(), maps=maps(), attachments=[], filesize_limit=10) == []


def test_should_replay_policies():
    assert P.should_replay(0, None, "after-cutoff", "2024")
    assert not P.should_replay(7, None, "all", None)  # member-join system message
    assert not P.should_replay(0, "2023-01-01", "after-cutoff", "2024-01-01")
    assert P.should_replay(0, "2024-06-01", "after-cutoff", "2024-01-01")
    assert P.should_replay(0, "2023-01-01", "all", "2024-01-01")
    assert not P.should_replay(0, "2024-06-01", "none", "2024-01-01")


def test_privileged():
    assert P.is_privileged(str(1 << 3))
    assert P.is_privileged(1 << 2)
    assert not P.is_privileged(1024 | 2048)
