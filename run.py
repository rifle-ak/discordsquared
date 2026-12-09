"""Launcher for hosts that can only run a single Python file (e.g. Pterodactyl's generic egg).

Reads settings from a `.env` file next to this script, then runs the command in DSQ_COMMAND
(default: `run`, the backup daemon). Real environment variables win over `.env`.
"""

from __future__ import annotations

import os
import shlex
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load_env_file(path: Path) -> None:
    if not path.is_file():
        return
    if os.name == "posix":
        # It holds the bot token; don't leave it readable by other accounts on the box.
        os.chmod(path, 0o600)
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip().removeprefix("export ").strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        os.environ.setdefault(key, value)


def main() -> int:
    os.chdir(HERE)
    sys.path.insert(0, str(HERE))
    load_env_file(HERE / ".env")
    os.environ.setdefault("DSQ_DATA_DIR", str(HERE / "data"))
    args = shlex.split(os.environ.get("DSQ_COMMAND", "run")) + sys.argv[1:]

    from discordsquared.cli import main as cli_main

    print(f"DiscordSquared started: dsq {' '.join(args)}", flush=True)
    return cli_main(args)


if __name__ == "__main__":
    raise SystemExit(main())
