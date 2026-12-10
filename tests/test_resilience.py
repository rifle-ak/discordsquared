"""Dropped connections must not kill a backup pass, and must be retried soon."""

import aiohttp
import pytest

from discordsquared import api as A
from discordsquared.bot import TEMP_CHANNEL_SECONDS, channel_age_seconds, next_delay


class FlakyHttp:
    def __init__(self, failures: int):
        self.failures = failures
        self.calls = 0

    async def request(self, route, **kw):
        self.calls += 1
        if self.calls <= self.failures:
            raise aiohttp.ClientOSError(104, "Connection reset by peer")
        return {"ok": route.method}


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(A, "RETRY_BASE_DELAY", 0)


async def test_get_retries_connection_reset():
    http = FlakyHttp(failures=3)
    assert await A.Api(http).request("GET", "/channels/{channel_id}/messages", channel_id=1) == {"ok": "GET"}
    assert http.calls == 4


async def test_gives_up_after_limit():
    http = FlakyHttp(failures=100)
    with pytest.raises(aiohttp.ClientOSError):
        await A.Api(http).request("GET", "/x")
    assert http.calls == A.RETRY_ATTEMPTS


async def test_post_is_never_retried():
    # A create that reached Discord before the connection dropped would be duplicated.
    http = FlakyHttp(failures=1)
    with pytest.raises(aiohttp.ClientOSError):
        await A.Api(http).request("POST", "/guilds/{guild_id}/channels", guild_id=1, json={})
    assert http.calls == 1


def test_retry_schedule():
    day = 12 * 3600
    assert next_delay(0, day) == day
    assert [next_delay(n, day) // 60 for n in (1, 2, 3, 4)] == [10, 20, 40, 80]
    assert next_delay(20, day) == day


def test_temporary_channel_age():
    now = 1_800_000_000
    young = (int((now - 1800) * 1000) - 1420070400000) << 22
    old = (int((now - 30 * 86400) * 1000) - 1420070400000) << 22
    assert channel_age_seconds(young, now) < TEMP_CHANNEL_SECONDS < channel_age_seconds(old, now)
