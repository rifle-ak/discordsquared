# DiscordSquared

Disaster recovery for Discord servers. It keeps a continuous, append-only backup of a server
(structure, settings, messages, images, videos, emojis, stickers, member roles, bans) and
can restore it either back into the same server or into a brand-new one.

It's built for the "rogue owner/admin nukes the server" scenario on large community servers:

- **Nothing done in Discord can delete the archive.** Deleted messages are flagged, not removed.
  Edits keep the previous text. Snapshots are immutable. Role changes are kept as history.
- **Live capture.** The daemon records messages, edits and deletes as they happen, so you lose
  close to nothing, even if the bot gets kicked mid-attack.
- **Nuke alarm.** Mass deletion of channels, roles or messages triggers a critical log entry and,
  optionally, a post to a Discord webhook in a *different* server.
- **Restores are additive and resumable.** A restore never deletes anything. Every created object
  is recorded, so if the restore is interrupted, `--job N` continues where it stopped.
- **Restores can only be started from the command line.** There are no slash commands. A
  compromised Discord account can't trigger or abuse a restore.

## What gets restored, and what Discord makes impossible

| Thing | Restored? | Notes |
|---|---|---|
| Categories, text/voice/forum/media/stage/announcement channels | ✅ | Order, topics, slowmode, NSFW, forum tags, default reactions, all permission overwrites (remapped to the new role IDs) |
| Roles | ✅ | Name, color, permissions, hoist, mentionable, icon (icon needs boost level 2) |
| Server settings | ✅ | Name, icon, banner/splash (if boosted), verification, notification and content-filter levels, system/rules/AFK channels, Community |
| Emojis, stickers, soundboard | ✅ | Up to the target server's boost-level slot limits. Animated Lottie stickers are archived but skipped on restore (normal servers can't upload that format) |
| Messages | ✅ *as webhook messages* | Each message is posted with the original author's name and avatar. See below |
| Attachments (images, video, files) | ✅ | Downloaded at backup time (Discord's file links expire). Re-uploaded if under the target's upload limit (10 MB unboosted, 50 MB at level 2, 100 MB at level 3). Larger files stay in the archive and get a note in the channel |
| Threads and forum posts | ✅ | Including archived and private ones, applied tags, archived/locked state |
| Pins | ✅ | |
| Replies | ✅ *as a quote line* | Webhooks can't send real replies, so you get `↪ replying to Name: …` with a jump link |
| Automod rules, scheduled events, welcome screen, onboarding | ✅ best effort | Events only if they're still in the future |
| Bans | ✅ | |
| Member roles | ✅ | For members already in the target server, plus automatically when they join (daemon `--role-restore-job`) |
| Members themselves | ❌ (list kept ✅) | Bots can't add users to a server, so people have to rejoin through an invite. The full member list (IDs, usernames, display names, nicknames, roles, join dates) is backed up, including people who later left or got kicked, so you know who to reach out to. Their roles come back automatically when they rejoin |
| Other bots | ❌ (list kept ✅) | Bots must be re-invited by a human. `dsq bots` lists every bot the server has had, kicked ones included, with invite links carrying their old permissions. Their settings live on *their* servers |
| Original message timestamps and authorship | ❌ | Discord sets the time and author of every new message. Original dates are shown as day dividers (or `--timestamps inline`) |
| Reactions, poll votes, message components (buttons) | ❌ | Archived, not replayable. Poll results are shown as text |
| Webhook URLs, invite links, vanity URL | ❌ | URLs change. The report lists what existed |
| Server boosts, server ID, channel IDs | ❌ | New server means new IDs. Mentions inside restored messages are rewritten to the new IDs |

## How it protects you from a malicious owner

The archive only helps if the attacker can't reach it. Get these right:

1. **The bot application must not be owned by the server owner.** Whoever owns the app in the
   Discord Developer Portal can reset its token. Create it under a
   [Developer Team](https://discord.com/developers/teams) run by people you trust.
2. **Run it on a machine the server's admins don't have access to**, and copy `DSQ_DATA_DIR`
   off-site (`restic` or `rclone` to encrypted storage) on a schedule.
3. **Give the bot a role at the top of the role list with Administrator.** That's the only way it
   can see every private channel. An attacker can still kick it, but everything archived up to
   that moment is safe, and live capture means "that moment" is current.

## Setup

### 1. Create the bot

1. <https://discord.com/developers/applications> → New Application (under your Team).
2. **Bot** tab → turn on **Server Members Intent** and **Message Content Intent**.
   Without Message Content, Discord sends empty message text. Without Server Members, role
   history isn't recorded.
3. Copy the token. Treat it like a password.
4. Invite it with Administrator (permission integer `8`):
   `https://discord.com/oauth2/authorize?client_id=YOUR_APP_ID&scope=bot&permissions=8`
5. Drag its role to the top of the server's role list.

### 2. Install

Python 3.10+.

```bash
git clone https://github.com/rifle-ak/discordsquared && cd discordsquared
```

```bash
python3 -m venv .venv && . .venv/bin/activate && pip install -e .
```

Put the token in a file only the service user can read:

```bash
install -m 600 /dev/null ~/.dsq-token && nano ~/.dsq-token
```

Configure with environment variables (see `.env.example`):

```bash
export DSQ_TOKEN_FILE=~/.dsq-token
export DSQ_DATA_DIR=/srv/dsq-data
export DSQ_GUILDS=123456789012345678
```

### 3. Run it

By default the daemon runs a full backup pass every 12 hours and keeps 2 structure snapshots in
rotation. Live capture records messages, edits and deletes the whole time in between, so the
12-hour gap only applies to server *structure* (channels, roles, settings).

The first pass archives the whole history. On a large server that takes hours (Discord returns
100 messages per request). It's resumable, so just restart it if it's interrupted.

```bash
dsq run
```

Optional: get alerted somewhere the attacker can't delete it.

```bash
export DSQ_ALERT_WEBHOOK=https://discord.com/api/webhooks/...   # a channel in a different server
```

Example systemd unit (`/etc/systemd/system/dsq.service`):

```ini
[Unit]
Description=DiscordSquared backup daemon
After=network-online.target

[Service]
User=dsq
WorkingDirectory=/opt/discordsquared
Environment=DSQ_TOKEN_FILE=/etc/dsq/token
Environment=DSQ_DATA_DIR=/srv/dsq-data
Environment=DSQ_GUILDS=123456789012345678
ExecStart=/opt/discordsquared/.venv/bin/dsq run
Restart=always
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=/srv/dsq-data

[Install]
WantedBy=multi-user.target
```

## Running on Pterodactyl (generic Python egg)

The generic Python egg runs one `.py` file and installs from `requirements.txt`. Use `run.py`,
which reads its settings from a `.env` file in the server's root folder.

**Create the server:**

| Panel field | Value |
|---|---|
| Docker image | Python 3.13 (3.10 or newer works) |
| Git Repo Address | `https://github.com/rifle-ak/discordsquared` |
| Git Branch | `main` |
| User Uploaded Files | `0` (off) |
| Auto Update | `0` (off) recommended: you choose when new code runs |
| App py file | `run.py` |
| Requirements file | `requirements.txt` |
| Additional Python packages | leave empty |
| Git Username / Access Token | leave empty (the repo is public) |
| Allocation (port) | anything; the bot only makes outgoing connections and nothing listens on it |
| Disk | generous: every attachment ever posted is stored. Raise it as the archive grows |
| Memory | start at 1 GB and adjust from what the panel graph shows |

**Then, in the File Manager, create `.env` in the root folder:**

```ini
DISCORD_TOKEN=your-bot-token
DSQ_GUILDS=123456789012345678
# Optional:
# DSQ_ALERT_WEBHOOK=https://discord.com/api/webhooks/...
# DSQ_INTERVAL_MINUTES=720
# DSQ_KEEP_SNAPSHOTS=2
```

`run.py` sets `.env` to owner-only permissions on start. Data goes to `data/` in the same folder.
Start the server and the console shows `DiscordSquared started: dsq run`.

The egg's "startup done" text defaults to a placeholder, so the panel may show *Starting*
forever even though the bot is running fine. If you're a panel admin, set the egg's
Configuration → Start Configuration to `{"done": "DiscordSquared started"}`.

**Running other commands (restore, members export, …):** the panel can only run the startup
file, so put the command in `.env` and restart:

```ini
DSQ_COMMAND=restore --source OLD_ID --target NEW_ID --before 2026-12-01T18:30Z --dry-run
```

Read the output in the console. For the real restore, remove `--dry-run`, restart, and type the
server name into the console when it asks. When it finishes, delete the `DSQ_COMMAND` line (or
set it back to `run`) and restart to resume backups. While a one-off command runs, the backup
daemon isn't running.

**Who can get at it:** anyone with File Manager or console access to this Pterodactyl server can
read the token and the archive, and can start a restore. So can the host's admins. Only give
panel access to people you'd trust with the whole server's history, and **not** to the person
this protects against.

**Off-site copy:** if your host offers Pterodactyl's *Backups* tab (ideally stored on S3), use it.
The database is written to constantly, so a backup taken while the server runs can catch it
mid-write. For a guaranteed-clean copy, stop the server, take the backup, then start it again.
Live capture pauses for those few minutes.

## Restoring

Always start with `--dry-run`. It shows what would be created and changes nothing.

### Find the right point in time

```bash
dsq snapshots --guild OLD_ID
```

A new snapshot is only stored when the structure actually changes, and drops of more than 20% in
channels or roles are flagged. To see exactly what changed between two snapshots:

```bash
dsq diff --guild OLD_ID 41 42
```

The key option is **`--before <incident time>`**. It picks the last snapshot from before the
incident, brings back messages deleted *after* that time (messages people deleted themselves
earlier stay deleted), and restores member roles as they were at that moment.

### Scenario: the whole server was deleted

1. Create a new server and invite the bot with Administrator (step 4 above). Move its role to the top.
2. Restore:

```bash
dsq restore --source OLD_ID --target NEW_ID --before 2026-12-01T18:30Z --dry-run
```

```bash
dsq restore --source OLD_ID --target NEW_ID --before 2026-12-01T18:30Z
```

3. Keep members' roles coming back as people rejoin (use the job ID printed by the restore):

```bash
dsq run --role-restore-job 7
```

4. Work through the "Manual follow-ups" in the report: bot invite links, webhooks, vanity URL.
5. Get people back. Export the old member list and contact them wherever your community also
   lives (website, socials, other servers):

```bash
dsq members --guild OLD_ID --include-left --csv members.csv
```

```bash
dsq bots --guild OLD_ID --target NEW_ID
```

### Scenario: some channels were deleted

Same server. Only missing things are recreated:

```bash
dsq restore --source GUILD_ID --target GUILD_ID --before 2026-12-01T18:30Z --only roles,channels,messages
```

### Scenario: one channel, into the same or a new server

```bash
dsq channels --guild OLD_ID
```

```bash
dsq restore --source OLD_ID --target TARGET_ID --channel 987654321098765432
```

### Scenario: messages purged from a channel that still exists

Channels that still exist only get back the messages that were deleted after `--before`, so you
don't get duplicates:

```bash
dsq restore --source GUILD_ID --target GUILD_ID --before 2026-12-01T18:30Z --only messages
```

### Scenario: an admin stripped everyone's roles

```bash
dsq restore --source GUILD_ID --target GUILD_ID --before 2026-12-01T18:30Z --only member_roles
```

### Safety defaults

- Restored messages never ping anyone, and `@everyone`/`@here` in old messages are defanged.
- Roles with moderation or admin permissions (ban, kick, manage server/roles/channels/messages,
  Administrator…) are **not** automatically handed back to members. The report lists who had them
  so a human can review. Use `--include-privileged-roles` to override.
- You must type the target server's name to confirm (or pass `--yes`).

### How long does a restore take?

Structure takes minutes. Messages are the slow part: Discord rate-limits webhooks per channel, so
a server with millions of messages takes **days**. Channels replay in parallel
(`--channel-concurrency`, default 3). Run it in `tmux` or as a service. If it stops, re-run with
`--job N` to continue. At most one message may be duplicated at the point it was interrupted.

## Other commands

| Command | What it does |
|---|---|
| `dsq backup --guild ID` | One backup pass now (no daemon) |
| `dsq status` | Progress and estimated time left of the running (or last) backup pass |
| `dsq verify` | Re-hash every stored file and report missing or corrupt ones |
| `dsq export-attachment --id ATTACHMENT_ID --out DIR` | Pull a file out of the archive (e.g. one too big to re-upload) |
| `dsq members --guild ID [--include-left] [--csv FILE]` | Show or export the member list. The CSV has ID, username, display name, nickname, roles, join date, and when they left |
| `dsq bots --guild ID [--target NEW_ID]` | Every bot the server has had, with re-invite links (pre-filled for the new server with `--target`) |
| `dsq protect ID` / `dsq unprotect ID` | Exempt a snapshot from rotation, or put it back |
| `dsq forget-user --user ID` | Delete one person's messages, files and role history from the archive (privacy requests) |

## Backup schedule and rotation

| Setting | Default | Meaning |
|---|---|---|
| `DSQ_INTERVAL_MINUTES` | `720` (12 h) | Time between full backup passes |
| `DSQ_KEEP_SNAPSHOTS` | `2` | Structure snapshots kept in rotation (`0` keeps all) |
| `DSQ_PROGRESS_SECONDS` | `60` | How often a running backup logs its progress |

### Progress and time left

A running pass logs a progress line every minute:

```
guild 1234…: [########------------] ~41.3% | 212/530 channels+threads | 1,204,331 messages | 18,220 files (41.7 GB) | ~5h 12m left
```

Before that it logs which phase it's in (members, snapshot, thread scan). The same numbers are
written to `data/status-<guild id>.json`, which you can open in Pterodactyl's File Manager, or
print with `dsq status`.

The percentage and time left are **estimates**. Discord doesn't tell bots how many messages a
channel holds, so progress is measured by how far back in time each channel has been archived
compared to its newest message. A channel that was much busier in some months than others will
make the estimate drift, so expect it to firm up as the pass goes on. The first pass is the long
one; later passes only fetch what's new and usually finish in minutes.

What rotates and what doesn't:

- **Structure snapshots rotate.** A snapshot holds channels, roles, permissions, settings, emoji
  lists and bans. A new one is only stored when something actually changed, so "2 in rotation"
  means the two most recent *different* versions of the server, not the last two runs.
- **Messages and files never rotate.** They're one incremental archive. Every pass only adds what's
  new. Rotating them out would delete history you can't get back, and keeping two full copies
  would double the disk space for every video ever posted.

The risk with a short rotation: if a server gets wrecked and nobody notices for two backup cycles,
both rotation slots would hold the damaged version. So rotation has these guards:

- If a pass sees channels or roles drop by more than 20%, the previous snapshot is **protected**
  automatically.
- When the live nuke alarm fires, the newest snapshot is protected straight away, before the next
  pass can record the damage.
- Protected snapshots are never rotated out and don't count toward `DSQ_KEEP_SNAPSHOTS`.
- Snapshots that a restore job uses are never rotated out.

`dsq snapshots` marks protected ones. Once you've dealt with an incident, put one back into
rotation with `dsq unprotect ID`. Use `dsq protect ID` to keep any known-good version forever
(say, before a big reorganisation).

## Storage

Everything lives in `DSQ_DATA_DIR`:

- `archive.sqlite3` holds messages, snapshots, history and restore jobs.
- `blobs/` holds files, named by SHA-256. The same file posted 500 times is stored once.

Plan disk space for every attachment ever posted. Cap single files with `DSQ_MAX_ATTACHMENT_MB`
(default 500). The directory is created `0700`. Put it on an encrypted disk, and copy it
off-site. A backup that lives on one disk isn't a backup.

## Privacy

The member list is personal data. CSV exports are written readable only by you, and any cell that
starts with `=`, `+`, `-` or `@` gets a `'` in front, so a username can't run as a spreadsheet
formula.

This archives your members' messages, including ones they later delete. Tell your community
(put it in the rules), restrict who can access the backup host, and use `dsq forget-user`
for deletion requests. If someone is still in the server after `forget-user`, their new
messages keep being archived.

## Development

```bash
pip install -e '.[dev]'
```

```bash
pytest
```

```bash
ruff check . && ruff format --check .
```

The tests run a full backup → restore → resume cycle against an in-memory fake of the Discord API.
They have not been run against live Discord. Do a dry run, then a real restore into a throwaway
server, before you rely on this.

## License

GPL-3.0. See `LICENSE`.
