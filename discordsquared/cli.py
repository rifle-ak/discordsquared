"""Command-line interface: ``dsq <command>``. Restores can only be started from here, never from
inside Discord, so a compromised Discord account can't trigger or abuse them."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import shutil
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiohttp
import discord

from . import api as A
from . import exports
from .backup import BackupEngine
from .blobs import BlobStore
from .bot import Daemon, make_client
from .config import ConfigError, Settings, load_token
from .db import Archive
from .restore.engine import ALL_COMPONENTS, RestoreEngine, RestoreOptions

log = logging.getLogger("dsq")


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
    )
    logging.getLogger("discord").setLevel(logging.INFO if verbose else logging.WARNING)


async def _open(settings: Settings) -> tuple[Archive, BlobStore]:
    settings.ensure_dirs()
    return await Archive.open(settings.db_path), BlobStore(settings.blob_dir)


async def _with_rest_client(fn) -> Any:
    """Log in over REST only (no gateway). Enough for one-shot backup and restore."""
    client = make_client(live=False)
    try:
        await client.login(load_token())
        return await fn(client)
    finally:
        await client.close()


# ---------------------------------------------------------------------- commands
async def cmd_backup(args, settings: Settings) -> int:
    archive, blobs = await _open(settings)
    guilds = args.guild or settings.guilds
    if not guilds:
        print("No guild given (use --guild or DSQ_GUILDS).", file=sys.stderr)
        return 2

    async def go(client: discord.Client) -> int:
        async with aiohttp.ClientSession(headers={"User-Agent": "DiscordSquared-Backup"}) as session:
            engine = BackupEngine(
                A.Api(client.http),
                archive,
                blobs,
                session,
                max_attachment_bytes=settings.max_attachment_bytes,
                download_concurrency=settings.download_concurrency,
                channel_concurrency=settings.channel_concurrency,
                keep_snapshots=settings.keep_snapshots,
                status_dir=settings.data_dir,
                progress_every=settings.progress_seconds,
            )
            for gid in guilds:
                report = await engine.run(
                    gid,
                    messages=not args.no_messages,
                    members=not args.no_members,
                    full_thread_scan=args.full_thread_scan,
                )
                print(json.dumps(report, indent=2))
        return 0

    try:
        return await _with_rest_client(go)
    finally:
        await archive.close()


async def cmd_run(args, settings: Settings) -> int:
    if not settings.guilds:
        print("Set DSQ_GUILDS to the guild id(s) to protect.", file=sys.stderr)
        return 2
    archive, blobs = await _open(settings)
    client = make_client(live=True)
    daemon = Daemon(
        client,
        settings,
        archive,
        blobs,
        role_restore_jobs=args.role_restore_job,
        alert_webhook=os.environ.get("DSQ_ALERT_WEBHOOK") or None,
    )
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass
    runner = asyncio.create_task(client.start(load_token()))
    waiter = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({runner, waiter}, return_when=asyncio.FIRST_COMPLETED)
        if runner.done() and runner.exception():
            raise runner.exception()
    finally:
        await daemon.close()
        await client.close()
        await archive.close()
    return 0


async def cmd_snapshots(args, settings: Settings) -> int:
    archive, _ = await _open(settings)
    try:
        guilds = [args.guild] if args.guild else await archive.known_guilds()
        for gid in guilds:
            snaps = await archive.list_snapshots(gid)
            print(
                f"Guild {gid}: {len(snaps)} snapshot(s), {await archive.count_messages(guild_id=gid)} messages archived"
            )
            print(
                f"  {'id':>5}  {'first seen':<25} {'last seen':<25} {'chan':>5} {'roles':>5} {'emoji':>5} "
                f"{'bans':>6}  name"
            )
            prev = None
            for s in snaps:
                sm = s["summary"]
                flag = "   [protected]" if s["protected"] else ""
                if prev and prev["channels"] and sm["channels"] < prev["channels"] * 0.8:
                    flag += "   <-- channel count dropped >20%"
                if prev and prev["roles"] and sm["roles"] < prev["roles"] * 0.8:
                    flag += "   <-- role count dropped >20%"
                print(
                    f"  {s['id']:>5}  {s['created_at']:<25} {s['last_seen_at']:<25} {sm['channels']:>5} "
                    f"{sm['roles']:>5} {sm['emojis']:>5} {str(sm.get('bans')):>6}  {sm.get('name')}{flag}"
                )
                prev = sm
    finally:
        await archive.close()
    return 0


async def cmd_channels(args, settings: Settings) -> int:
    archive, _ = await _open(settings)
    try:
        sid, when, snap = await archive.get_snapshot(args.guild, args.snapshot)
        print(f"Snapshot {sid} (last seen {when})")
        names = {int(c["id"]): c["name"] for c in snap["channels"]}
        for c in sorted(snap["channels"], key=lambda c: (c.get("parent_id") or "", c.get("position", 0))):
            if int(c["type"]) == 4:
                continue
            parent = names.get(int(c["parent_id"])) if c.get("parent_id") else "-"
            threads = await archive.threads_of([int(c["id"])])
            msgs = await archive.count_messages(channel_id=int(c["id"]))
            print(
                f"  {c['id']:>20}  type={c['type']:<2}  msgs={msgs:<8} threads={len(threads):<5} "
                f"[{parent}] #{c['name']}"
            )
    finally:
        await archive.close()
    return 0


async def cmd_diff(args, settings: Settings) -> int:
    archive, _ = await _open(settings)
    try:
        _, _, a = await archive.get_snapshot(args.guild, args.a)
        _, _, b = await archive.get_snapshot(args.guild, args.b)
    finally:
        await archive.close()
    for key, label in (("channels", "channel"), ("roles", "role"), ("emojis", "emoji"), ("stickers", "sticker")):
        old = {x["id"]: x for x in a.get(key) or []}
        new = {x["id"]: x for x in b.get(key) or []}
        for i in old.keys() - new.keys():
            print(f"- {label} removed: {old[i].get('name')} ({i})")
        for i in new.keys() - old.keys():
            print(f"+ {label} added:   {new[i].get('name')} ({i})")
        for i in old.keys() & new.keys():
            if old[i].get("name") != new[i].get("name"):
                print(f"~ {label} renamed: {old[i].get('name')} -> {new[i].get('name')} ({i})")
            if key == "roles" and old[i].get("permissions") != new[i].get("permissions"):
                print(f"~ role permissions changed: {new[i].get('name')} ({i})")
    ob = {x["user_id"] for x in a.get("bans") or []}
    nb = {x["user_id"] for x in b.get("bans") or []}
    if ob - nb:
        print(f"- {len(ob - nb)} ban(s) lifted")
    if nb - ob:
        print(f"+ {len(nb - ob)} ban(s) added")
    return 0


def _iso_utc(text: str) -> str:
    try:
        dt = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not an ISO date/time: {text!r}") from exc
    if dt.tzinfo is None:
        raise argparse.ArgumentTypeError("include a timezone, e.g. 2026-12-01T18:30Z or 2026-12-01T13:30-05:00")
    # Same format the archive stores, so string comparison in SQL is chronological.
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def _parse_components(only: str | None, skip: str | None, channel_filter: bool) -> set[str]:
    if only:
        comps = {c.strip() for c in only.split(",") if c.strip()}
    elif channel_filter:
        comps = {"channels", "messages"}
    else:
        comps = set(ALL_COMPONENTS)
    if skip:
        comps -= {c.strip() for c in skip.split(",")}
    bad = comps - set(ALL_COMPONENTS)
    if bad:
        raise SystemExit(f"unknown component(s): {', '.join(sorted(bad))}. Valid: {', '.join(ALL_COMPONENTS)}")
    return comps


async def cmd_restore(args, settings: Settings) -> int:
    archive, blobs = await _open(settings)
    resume = None
    if args.job:
        resume = await archive.get_job(args.job)
        if not resume:
            print(f"No restore job {args.job}", file=sys.stderr)
            return 2
        if resume["source_guild_id"] != args.source or resume["target_guild_id"] != args.target:
            print("--job belongs to a different source/target pair", file=sys.stderr)
            return 2
    if resume:
        o = resume["options"]
        opts = RestoreOptions(
            components=set(o["components"]),
            channel_filter=set(o["channel_filter"]) if o.get("channel_filter") else None,
            before=o.get("before"),
            deleted_policy=o["deleted_policy"],
            existing_channel_messages=o["existing_channel_messages"],
            timestamps=o["timestamps"],
            include_privileged_roles=o["include_privileged_roles"],
            restore_nicknames=o["restore_nicknames"],
            dry_run=False,
        )
        snapshot = resume["snapshot_id"]
    else:
        opts = RestoreOptions(
            components=_parse_components(args.only, args.skip, bool(args.channel)),
            channel_filter=set(args.channel) if args.channel else None,
            before=args.before,
            deleted_policy=args.deleted_policy,
            existing_channel_messages=args.existing_channel_messages,
            timestamps=args.timestamps,
            include_privileged_roles=args.include_privileged_roles,
            restore_nicknames=args.restore_nicknames,
            dry_run=args.dry_run,
        )
        snapshot = args.snapshot
        if snapshot is None and args.before:
            try:
                snapshot = await archive.snapshot_id_before(args.source, args.before)
            except LookupError as exc:
                print(exc, file=sys.stderr)
                return 2

    sid, when, snap = await archive.get_snapshot(args.source, snapshot)
    print(f"Source:    {snap['guild'].get('name')} ({args.source}), snapshot {sid} (last seen {when})")
    if opts.before:
        print(f"Incident:  {opts.before} (messages deleted after this come back; roles as of this time)")
    elif opts.deleted_policy == "after-cutoff":
        print(
            f"Note:      no --before given, so only messages deleted after {when} come back and roles are "
            "taken as of then.\n           If the damage started earlier, re-run with --before <incident time>."
        )
    print(
        f"Target:    guild {args.target}{'  (same server: only missing things are recreated)' if args.source == args.target else ''}"
    )
    print(f"Restoring: {', '.join(sorted(opts.components))}")
    if opts.channel_filter:
        print(f"Channels:  {', '.join(map(str, sorted(opts.channel_filter)))}")
    if resume:
        print(f"Resuming job {args.job}")

    async def go(client: discord.Client) -> int:
        if not opts.dry_run and not args.yes:
            target = await A.Api(client.http).guild(args.target)
            print(f"\nThis will create roles/channels/messages in '{target['name']}'. It never deletes anything.")
            answer = await asyncio.to_thread(input, f"Type the target server name ({target['name']}) to proceed: ")
            if answer.strip() != target["name"]:
                print("Aborted.")
                return 1
        engine = RestoreEngine(
            client,
            archive,
            blobs,
            source_guild=args.source,
            target_guild=args.target,
            snapshot_id=sid,
            options=opts,
            job_id=args.job,
            channel_concurrency=args.channel_concurrency,
        )
        try:
            report = await engine.run()
        except PermissionError as exc:
            print(f"\n{exc}", file=sys.stderr)
            return 3
        except (KeyboardInterrupt, asyncio.CancelledError):
            if engine.job_id:
                print(
                    f"\nInterrupted. Resume with: dsq restore --source {args.source} --target {args.target} "
                    f"--job {engine.job_id}"
                )
            raise
        print("\n=== Restore report ===")
        if engine.job_id:
            print(f"Job id: {engine.job_id}  (re-run with --job {engine.job_id} to resume / retry)")
        print("Created:", json.dumps(report.created))
        print(f"Messages replayed: {report.messages_sent}, skipped: {report.messages_skipped}")
        if report.warnings:
            print(f"\nWarnings ({len(report.warnings)}):")
            for w in report.warnings[:200]:
                print("  -", w)
            if len(report.warnings) > 200:
                print(f"  … and {len(report.warnings) - 200} more (see log)")
        if report.manual:
            print("\nManual follow-ups:")
            for m in report.manual:
                print("  *", m)
        if engine.job_id and "member_roles" in opts.components:
            print(
                f"\nTip: run the daemon with --role-restore-job {engine.job_id} so members who rejoin "
                "get their roles back automatically."
            )
        return 0

    try:
        return await _with_rest_client(go)
    finally:
        await archive.close()


async def cmd_verify(args, settings: Settings) -> int:
    archive, blobs = await _open(settings)
    bad = missing = ok = 0
    try:
        async for sha in archive.all_blob_hashes():
            if not blobs.exists(sha):
                missing += 1
                print(f"missing: {sha}")
            elif not blobs.verify(sha):
                bad += 1
                print(f"CORRUPT: {sha}")
            else:
                ok += 1
    finally:
        await archive.close()
    print(f"ok={ok} missing={missing} corrupt={bad}")
    return 1 if (bad or missing) else 0


async def cmd_export_attachment(args, settings: Settings) -> int:
    archive, blobs = await _open(settings)
    try:
        row = await archive.get_attachment(args.id)
    finally:
        await archive.close()
    if not row or not row["sha256"]:
        print(f"Attachment {args.id} not stored (status: {row['status'] if row else 'unknown'})", file=sys.stderr)
        return 1
    out = Path(args.out)
    if out.is_dir():
        # Strip any path components from the original name.
        out = out / Path(row["filename"]).name
    shutil.copyfile(blobs.path_for(row["sha256"]), out)
    print(f"wrote {out}")
    return 0


async def cmd_forget_user(args, settings: Settings) -> int:
    archive, blobs = await _open(settings)
    try:
        if not args.yes:
            answer = await asyncio.to_thread(
                input, f"Permanently delete all archived messages and files of user {args.user}? Type 'forget': "
            )
            if answer.strip() != "forget":
                print("Aborted.")
                return 1
        removed, orphans = await archive.forget_user(args.user)
        for sha in orphans:
            blobs.path_for(sha).unlink(missing_ok=True)
        print(f"Removed {removed} message(s) and {len(orphans)} file(s) for user {args.user}.")
        print(
            "Their role history is gone too. Ban-list entries inside snapshots are kept (needed to keep them banned)."
        )
    finally:
        await archive.close()
    return 0


async def cmd_protect(args, settings: Settings) -> int:
    archive, _ = await _open(settings)
    try:
        ok = await archive.set_protected(args.snapshot, args.cmd == "protect")
    finally:
        await archive.close()
    if not ok:
        print(f"No snapshot {args.snapshot}", file=sys.stderr)
        return 1
    state = "protected from rotation" if args.cmd == "protect" else "back in normal rotation"
    print(f"Snapshot {args.snapshot} is {state}.")
    return 0


async def _latest_snapshot(archive: Archive, guild: int) -> dict | None:
    try:
        return (await archive.get_snapshot(guild))[2]
    except LookupError:
        return None


async def cmd_members(args, settings: Settings) -> int:
    archive, _ = await _open(settings)
    try:
        bots = True if args.bots_only else (False if args.humans_only else None)
        members = await archive.list_members(args.guild, include_left=args.include_left, bots=bots)
        roles = {uid: rec["roles"] for uid, rec in (await archive.member_roles_as_of(args.guild, None)).items()}
        names = exports.role_names(await _latest_snapshot(archive, args.guild))
    finally:
        await archive.close()
    if not members:
        print("No members recorded yet. Run a backup with the Server Members intent enabled.", file=sys.stderr)
        return 1
    if args.csv:
        exports.write_private(Path(args.csv), exports.members_csv(members, roles, names))
        print(f"Wrote {len(members)} member(s) to {args.csv} (readable only by you).")
        return 0
    present = sum(1 for m in members if not m["left_at"])
    print(f"{len(members)} member(s) ({present} currently in the server)")
    for m in members:
        tag = " [bot]" if m["is_bot"] else ""
        gone = f"  (left {m['left_at']})" if m["left_at"] else ""
        shown = m["global_name"] or ""
        print(f"  {m['user_id']:>20}  {m['username'] or '?':<32} {shown:<32}{tag}{gone}")
    return 0


async def cmd_bots(args, settings: Settings) -> int:
    archive, _ = await _open(settings)
    try:
        roster = await archive.list_members(args.guild, include_left=True, bots=True)
        snap = await _latest_snapshot(archive, args.guild)
    finally:
        await archive.close()
    bots = exports.bot_list(roster, snap, args.target)
    if not bots:
        print("No bots recorded yet. Run a backup with the Server Members intent enabled.", file=sys.stderr)
        return 1
    print(f"{len(bots)} bot(s). Links grant the permissions each bot's role had in the backup.")
    print("Each bot's own settings (levels, tickets, custom commands...) live on that bot's servers.\n")
    for b in bots:
        status = f"left/kicked {b['left_at']}" if b["left_at"] else "in server"
        admin = "  [Administrator]" if b["has_admin"] else ""
        print(f"{b['username'] or '?'} ({b['id']}), {status}{admin}")
        print(f"  {b['invite_url']}")
    return 0


async def cmd_status(args, settings: Settings) -> int:
    files = sorted(settings.data_dir.glob("status-*.json"))
    if not files:
        print("No backup has run yet.")
        return 1
    for f in files:
        s = json.loads(f.read_text())
        line = f"guild {s['guild_id']}: {s['phase']}"
        if s.get("percent") is not None:
            line += f" ~{s['percent']}%"
            line += f", {s['eta']} left" if s.get("eta") else ", estimating time left"
        if s.get("detail"):
            line += f" ({s['detail']})"
        print(line)
        print(
            f"  this pass: {s['messages_this_pass']:,} messages, {s['files_this_pass']:,} files, "
            f"{s['channels_done']}/{s['channels_total']} channels+threads   (updated {s['updated_at']})"
        )
    return 0


# ---------------------------------------------------------------------- parser
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="dsq", description="DiscordSquared: back up and restore Discord servers")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    b = sub.add_parser("backup", help="run one incremental backup pass now")
    b.add_argument("--guild", type=int, action="append", help="guild id (repeatable; default DSQ_GUILDS)")
    b.add_argument("--no-messages", action="store_true", help="structure only")
    b.add_argument("--no-members", action="store_true", help="skip member role history")
    b.add_argument("--full-thread-scan", action="store_true", help="re-walk every archived thread")

    r = sub.add_parser("run", help="daemon: scheduled backups + live capture + alarms")
    r.add_argument(
        "--role-restore-job",
        type=int,
        action="append",
        default=[],
        help="restore job id whose target server should give returning members their roles back",
    )

    s = sub.add_parser("snapshots", help="list structure snapshots")
    s.add_argument("--guild", type=int)

    c = sub.add_parser("channels", help="list channels in a snapshot (to pick --channel ids)")
    c.add_argument("--guild", type=int, required=True)
    c.add_argument("--snapshot", type=int)

    d = sub.add_parser("diff", help="show what changed between two snapshots")
    d.add_argument("--guild", type=int, required=True)
    d.add_argument("a", type=int)
    d.add_argument("b", type=int)

    rs = sub.add_parser("restore", help="restore a snapshot into a server")
    rs.add_argument("--source", type=int, required=True, help="guild id the backup came from")
    rs.add_argument("--target", type=int, required=True, help="guild id to restore into (same or new server)")
    rs.add_argument("--snapshot", type=int, help="snapshot id (default: latest). Pick one from BEFORE the incident")
    rs.add_argument("--job", type=int, help="resume an earlier restore job")
    rs.add_argument("--only", help=f"comma list of components: {','.join(ALL_COMPONENTS)}")
    rs.add_argument("--skip", help="comma list of components to skip")
    rs.add_argument(
        "--channel",
        type=int,
        action="append",
        help="restore only this channel (old id, repeatable); implies --only channels,messages",
    )
    rs.add_argument(
        "--before",
        type=_iso_utc,
        help="incident time, e.g. 2026-12-01T18:30Z. Picks the last snapshot taken before it, brings back "
        "messages deleted after it, and restores member roles as they were then",
    )
    rs.add_argument(
        "--deleted-policy",
        choices=["after-cutoff", "all", "none"],
        default="after-cutoff",
        help="which deleted messages to bring back (default: those deleted after --before)",
    )
    rs.add_argument(
        "--existing-channel-messages",
        choices=["deleted", "all", "none"],
        default="deleted",
        help="for channels that still exist: replay only deleted messages (default), all, or none",
    )
    rs.add_argument(
        "--timestamps",
        choices=["daily", "inline", "none"],
        default="daily",
        help="how to show original dates (default: a divider per day)",
    )
    rs.add_argument(
        "--include-privileged-roles",
        action="store_true",
        help="also re-grant roles with admin/mod permissions (off by default for safety)",
    )
    rs.add_argument("--restore-nicknames", action="store_true")
    rs.add_argument("--channel-concurrency", type=int, default=3)
    rs.add_argument("--dry-run", action="store_true", help="show what would happen; change nothing")
    rs.add_argument("--yes", action="store_true", help="skip the confirmation prompt")

    sub.add_parser("verify", help="check every stored file against its hash")

    e = sub.add_parser("export-attachment", help="copy an archived attachment out of the blob store")
    e.add_argument("--id", type=int, required=True)
    e.add_argument("--out", required=True)
    sub.add_parser("status", help="show progress of the current/last backup pass")

    mb = sub.add_parser("members", help="show or export the member roster (usernames, IDs, roles)")
    mb.add_argument("--guild", type=int, required=True)
    mb.add_argument("--include-left", action="store_true", help="include people who left or were kicked")
    who = mb.add_mutually_exclusive_group()
    who.add_argument("--bots-only", action="store_true")
    who.add_argument("--humans-only", action="store_true")
    mb.add_argument("--csv", help="write a CSV file instead of printing")

    bt = sub.add_parser("bots", help="list every bot the server has had, with re-invite links")
    bt.add_argument("--guild", type=int, required=True)
    bt.add_argument("--target", type=int, help="new server id, to pre-select it in the invite links")

    for name, text in (
        ("protect", "keep a snapshot forever (exempt from rotation)"),
        ("unprotect", "put a protected snapshot back into normal rotation"),
    ):
        pp = sub.add_parser(name, help=text)
        pp.add_argument("snapshot", type=int)

    f = sub.add_parser("forget-user", help="delete one user's messages and files from the archive (privacy request)")
    f.add_argument("--user", type=int, required=True)
    f.add_argument("--yes", action="store_true")
    return p


COMMANDS = {
    "forget-user": cmd_forget_user,
    "members": cmd_members,
    "status": cmd_status,
    "bots": cmd_bots,
    "protect": cmd_protect,
    "unprotect": cmd_protect,
    "backup": cmd_backup,
    "run": cmd_run,
    "snapshots": cmd_snapshots,
    "channels": cmd_channels,
    "diff": cmd_diff,
    "restore": cmd_restore,
    "verify": cmd_verify,
    "export-attachment": cmd_export_attachment,
}


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _setup_logging(args.verbose)
    try:
        settings = Settings.from_env()
        return asyncio.run(COMMANDS[args.cmd](args, settings))
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    except discord.LoginFailure:
        print("Discord rejected the bot token.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
