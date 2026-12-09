"""Member roster and bot list exports."""

from __future__ import annotations

import csv
import io
import os
from pathlib import Path
from typing import Any

from .restore import plan as P

# Spreadsheet apps treat cells starting with these as formulas. A username like
# "=HYPERLINK(...)" must not turn the export into a phishing link or worse.
_FORMULA_START = ("=", "+", "-", "@", "\t", "\r")


def safe_cell(value: Any) -> str:
    text = "" if value is None else str(value)
    return "'" + text if text.startswith(_FORMULA_START) else text


MEMBER_COLUMNS = [
    "user_id",
    "username",
    "display_name",
    "server_nickname",
    "bot",
    "roles",
    "joined_at",
    "first_seen",
    "last_seen",
    "left_at",
]


def role_names(snapshot: dict | None) -> dict[int, str]:
    if not snapshot:
        return {}
    return {int(r["id"]): r["name"] for r in snapshot.get("roles", [])}


def members_csv(members: list[dict], roles_by_user: dict[int, list[int]], names: dict[int, str]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(MEMBER_COLUMNS)
    for m in members:
        roles = ", ".join(names.get(r, str(r)) for r in roles_by_user.get(m["user_id"], []))
        w.writerow(
            [
                safe_cell(v)
                for v in (
                    str(m["user_id"]),
                    m["username"],
                    m["global_name"],
                    m["nick"],
                    "yes" if m["is_bot"] else "",
                    roles,
                    m["joined_at"],
                    m["first_seen_at"],
                    m["last_seen_at"],
                    m["left_at"],
                )
            ]
        )
    return buf.getvalue()


def write_private(path: Path, text: str) -> None:
    """Write a file only the current user can read (it contains a member list)."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
        fh.write(text)


def bot_list(roster_bots: list[dict], snapshot: dict | None, target_guild: int | None) -> list[dict[str, Any]]:
    """Every bot ever seen in the server, with the permissions its role had and an invite link."""
    snap_bots = {b["id"]: b for b in (snapshot or {}).get("bots", [])}
    managed = {
        (r.get("tags") or {}).get("bot_id"): r
        for r in (snapshot or {}).get("roles", [])
        if (r.get("tags") or {}).get("bot_id")
    }
    seen: dict[str, dict[str, Any]] = {}
    for m in roster_bots:
        seen[str(m["user_id"])] = {
            "id": str(m["user_id"]),
            "username": m["username"],
            "display_name": m["global_name"],
            "left_at": m["left_at"],
        }
    for bid, b in snap_bots.items():
        seen.setdefault(
            bid, {"id": bid, "username": b.get("username"), "display_name": b.get("global_name"), "left_at": None}
        )
    out = []
    for bid, b in sorted(seen.items(), key=lambda kv: (kv[1]["username"] or "").lower()):
        role = managed.get(bid)
        perms = str(role.get("permissions", "0")) if role else "0"
        out.append(
            {
                **b,
                "permissions": perms,
                "has_admin": bool(int(perms) & P.P_ADMIN),
                "invite_url": P.bot_invite_url(bid, perms, target_guild),
            }
        )
    return out
