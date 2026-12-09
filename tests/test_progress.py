import json

from discordsquared.progress import Progress, bar, format_bytes, format_duration, snowflake_seconds


def sf(seconds: float) -> int:
    return (int(seconds * 1000) - 1420070400000) << 22


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_fraction_and_eta_from_time_spans(tmp_path):
    clock = Clock()
    p = Progress(1, tmp_path / "status-1.json", clock=clock)
    base = 1_600_000_000
    # Channel A spans 1000 s of history, channel B 3000 s.
    p.add_channel(sf(base), 0, sf(base + 1000))
    p.add_channel(sf(base + 5000), 0, sf(base + 8000))
    p.set_phase("messages")
    assert p.fraction() == 0
    assert p.eta_seconds() is None  # nothing measured yet

    clock.t = 600  # ten minutes in: A finished, B a third through
    p.advance(sf(base), sf(base + 1000), 100)
    p.finish(sf(base))
    p.advance(sf(base + 5000), sf(base + 6000), 50)
    assert abs(p.fraction() - 0.5) < 1e-6
    assert abs(p.eta_seconds() - 600) < 1
    assert p.channels_done() == (1, 2)

    p.add_file(3 * 1024 * 1024)
    line = p.render()
    assert "~50.0%" in line and "1/2 channels" in line and "150 messages" in line and "~10m left" in line
    assert "3.0 MB" in line

    p.report()
    status = json.loads((tmp_path / "status-1.json").read_text())
    assert status["percent"] == 50.0 and status["eta_seconds"] == 600 and status["messages_this_pass"] == 150


def test_resumed_channel_only_counts_remaining_history():
    p = Progress(1)
    base = 1_600_000_000
    # Already archived up to base+900 of a channel whose history runs to base+1000.
    p.add_channel(sf(base), sf(base + 900), sf(base + 1000))
    p.set_phase("messages")
    p.advance(sf(base), sf(base + 950), 10)
    assert abs(p.fraction() - 0.5) < 1e-6


def test_nothing_to_do_is_not_a_divide_by_zero():
    p = Progress(1)
    p.set_phase("messages")
    assert p.fraction() == 0.0 and "estimating" in p.render()


def test_formatting():
    assert format_duration(30) == "<1m"
    assert format_duration(125) == "2m"
    assert format_duration(3 * 3600 + 7 * 60) == "3h 07m"
    assert format_duration(2 * 86400 + 5 * 3600) == "2d 5h"
    assert format_bytes(512) == "512 B" and format_bytes(1536) == "1.5 KB"
    assert bar(0.5, 10) == "[#####-----]" and bar(2, 4) == "[####]"
    assert abs(snowflake_seconds(sf(1_700_000_000)) - 1_700_000_000) < 0.01
