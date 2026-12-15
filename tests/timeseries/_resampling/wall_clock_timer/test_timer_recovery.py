# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for recovery after successive wall clock jumps."""

import asyncio
import logging
from datetime import datetime
from unittest.mock import MagicMock

import async_solipsism
import pytest

from frequenz.sdk.timeseries._resampling._wall_clock_timer import WallClockTimer

from .util import delta, matches_re, timestamp


@pytest.fixture
def event_loop_policy() -> async_solipsism.EventLoopPolicy:
    """Return an event loop policy that uses the async solipsism event loop."""
    return async_solipsism.EventLoopPolicy()


async def test_recovers_after_successive_backward_jumps(
    datetime_mock: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    """Check that small jumps can't stop the timer accepting normal measurements."""
    caplog.set_level(logging.WARNING)
    loop = asyncio.get_running_loop()
    start = loop.time()

    def wall_now() -> datetime:
        elapsed = loop.time() - start
        # The first jump is in a full sleep, the second is in the short sleep that
        # follows. Their measured factors are about 1.087 and 1.130, respectively.
        offset = 0.5
        if elapsed >= 1.0:
            offset -= 0.08
        if elapsed >= 1.55:
            offset -= 0.01
        return timestamp(elapsed + offset)

    datetime_mock.now.side_effect = lambda _: wall_now()
    interval = delta(1.0)
    timer = WallClockTimer(interval)
    await timer.receive()
    await timer.receive()
    jump_messages = caplog.messages
    caplog.clear()

    # Once the wall clock is stable again, each tick needs exactly one sleep and
    # arrives on time. The old rule got stuck at 1.130 and kept warning.
    for tick in range(3, 7):
        info = await timer.receive()
        assert info.expected_tick_time == timestamp(tick)
        assert wall_now() == info.expected_tick_time
        (sleep,) = info.sleep_infos
        assert sleep.wall_clock_factor == 1.0
        if tick > 3:
            assert sleep.monotonic_requested_sleep == interval
    assert not caplog.messages
    assert jump_messages == [
        matches_re(r"The wall clock time drifted too much .*measured_factor=1\.1299")
    ]
