import importlib.util
import os
import stat
from pathlib import Path

spec = importlib.util.spec_from_file_location("launcher", Path(__file__).parent.parent / "run.py")
launcher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(launcher)


def test_env_file_parsing_and_permissions(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text(
        "# comment\nDISCORD_TOKEN='abc=def'\nexport DSQ_GUILDS=1,2\nDSQ_COMMAND=\"restore --dry-run\"\n"
        "ALREADY=from_file\n\nnot a setting\n"
    )
    env.chmod(0o644)
    for k in ("DISCORD_TOKEN", "DSQ_GUILDS", "DSQ_COMMAND"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("ALREADY", "from_real_env")
    launcher.load_env_file(env)
    assert os.environ["DISCORD_TOKEN"] == "abc=def"
    assert os.environ["DSQ_GUILDS"] == "1,2"
    assert os.environ["DSQ_COMMAND"] == "restore --dry-run"
    assert os.environ["ALREADY"] == "from_real_env"
    assert stat.S_IMODE(env.stat().st_mode) == 0o600
