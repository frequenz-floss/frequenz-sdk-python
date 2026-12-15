# License: MIT
# Copyright © 2025 Frequenz Energy-as-a-Service GmbH

"""Tests for the ticking behavior of the WallClockTimer.

This module contains tests to verify that the `WallClockTimer` behaves correctly
under various clock conditions, such as clock drift and time jumps.

The core of the testing is done in the `test_ticking` function, which is a
parameterized test that runs multiple scenarios defined as `_TickTestCase`
instances. Each test case simulates a sequence of timer ticks, specifying how the
wall clock should be manipulated during each tick's sleep phase.

Key aspects of the testing approach:

- **Time Mocking**: We mock both the wall clock (`datetime.now`) and monotonic
  clock (`asyncio.sleep`) to have full control over time. The `TimeDriver`
  utility class orchestrates the time advancements and adjustments.

- **Simplified Time Representation**: All time values in the test cases (timestamps,
  deltas) are expressed in plain seconds (as floats). This is possible because
  the mocked wall clock starts at the Unix epoch (time 0). This convention
  greatly simplifies writing and debugging tests, as it's easier to reason
  about small numbers rather than complex `datetime` and `timedelta` objects,
  which can be especially cryptic when they are large or negative.

- **Scenario-based Testing**: Each `_TickTestCase` defines a complete scenario,
  like "constant forward drift" or "backward jump". For each tick within the
  scenario, a `_TickSpec` defines the expected `TickInfo` and any wall clock
  adjustments to be made. This allows for precise testing of the timer's logic
  for checking drift warnings and resynchronization.
"""

import logging
import re
from collections.abc import Sequence
from dataclasses import replace
from unittest.mock import AsyncMock, call

import async_solipsism
import pytest
from attr import dataclass

from frequenz.sdk.timeseries._resampling._wall_clock_timer import (
    ClocksInfo,
    TickInfo,
    WallClockTimer,
    WallClockTimerConfig,
)

from .util import (
    Adjustment,
    TimeDriver,
    approx_tick_info,
    approx_time,
    delta,
    matches_re,
    mono_now,
    timestamp,
    to_seconds,
    wall_now,
)

_logger = logging.getLogger(__name__)


@pytest.fixture
def event_loop_policy() -> async_solipsism.EventLoopPolicy:
    """Return an event loop policy that uses the async solipsism event loop."""
    return async_solipsism.EventLoopPolicy()


async def test_ready_called_twice_returns_immediately(time_driver: TimeDriver) -> None:
    """Test that calling ready() twice returns immediately the second time."""
    interval = delta(1.0)
    timer = WallClockTimer(interval, config=WallClockTimerConfig(max_sleep=interval))

    # The first call to ready() will start the timer and wait for the first tick.
    mono_start = mono_now()
    await time_driver.next_tick([Adjustment(0.9, 1.0)], timer.ready())
    mono_end = mono_now()
    assert mono_end == pytest.approx(mono_start + 1.0)

    # The second call should return immediately.
    mono_start = mono_now()
    assert await timer.ready()
    mono_end = mono_now()

    # Time should not have advanced.
    assert mono_end == pytest.approx(mono_start)


@dataclass(kw_only=True, frozen=True)
class _TickSpec:
    """Specification for one tick in a TickTestCase."""

    wall_clock_adjustments: Sequence[Adjustment]
    """The wall clock time adjustments to do while waiting for the next tick."""

    expected_tick_info: TickInfo
    """Expected TickInfo returned by the timer after the tick, if any."""

    expected_warnings: Sequence[str] = ()
    """The expected warning messages during the tick.

    Each string will be used as a regex pattern that should match the logged warning
    messages.
    """


@dataclass(kw_only=True, frozen=True)
class _TickTestCase:
    """A test case for the WallClockTimer ticking behavior."""

    id: str
    """The identifier for the test case, used in parameterized tests."""

    ticks: Sequence[_TickSpec]
    """The specifications for the ticks in this test case."""


# These cases control wall clock readings at individual wakeups. They use the full
# interval as the sleep limit so the measurements isolate drift and jump handling.
@pytest.mark.parametrize(
    "case",
    [
        # Both clocks are perfecly in sync. The timer should sleep for the full
        # interval and wake up at the expected wall clock time.
        _TickTestCase(
            id="in_sync",
            ticks=[
                # We adjust the wall clock time slightly before the timer wakes up
                # to the interval (1.0 seconds) to match the elapsed time in the
                # monotonic clock, to ensure both clocks are in sync.
                _TickSpec(  # Tick 1, 2, 3, 4, 5
                    wall_clock_adjustments=[Adjustment(0.9, 1.0 * (i + 1))],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(1.0 * (i + 1)),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(1.0 * (i + 1)),
                                monotonic_time=1.0 * (i + 1),
                                wall_clock_elapsed=delta(1.0),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                            )
                        ],
                    ),
                )
                for i in range(5)
            ],
        ),
        # A faster wall clock puts each wakeup slightly after the tick time. The
        # following sleep is shorter because there is less wall clock time left.
        _TickTestCase(
            id="constant_forward_drift_within_tolerance",
            ticks=[
                # We adjust the wall clock time slightly before the timer wakes up
                # to a bit more than the interval (1.01 seconds) to simulate a wall
                # clock forward drift.
                _TickSpec(  # Tick 1
                    wall_clock_adjustments=[Adjustment(0.9, 1.01)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(1.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(1.01),
                                monotonic_time=1.0,
                                wall_clock_elapsed=delta(1.01),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                            )
                        ],
                    ),
                ),
                *[
                    _TickSpec(  # Tick 2, 3, ..., 10
                        wall_clock_adjustments=[Adjustment(0.9, 2.01 + i)],
                        expected_tick_info=TickInfo(
                            expected_tick_time=timestamp(2.0 + i),
                            sleep_infos=[
                                ClocksInfo(
                                    wall_clock_time=timestamp(2.01 + i),
                                    monotonic_time=1.99 + i * 0.99,
                                    wall_clock_elapsed=delta(1.0),
                                    monotonic_elapsed=delta(0.99),
                                    monotonic_requested_sleep=delta(0.99),
                                )
                            ],
                        ),
                    )
                    for i in range(9)
                ],
            ],
        ),
        # A slower wall clock needs a second sleep to reach each tick. The second
        # sleep is for the remaining time, without multiplying it by the factor.
        _TickTestCase(
            id="constant_backward_drift_within_tolerance",
            ticks=[
                _TickSpec(
                    wall_clock_adjustments=[
                        Adjustment(0.9, 0.99 + i),
                        Adjustment(0.105, 1.0 + i),
                    ],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(1.0 + i),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(0.99 + i),
                                monotonic_time=1.0 + i * 1.01,
                                wall_clock_elapsed=delta(0.99),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                            ),
                            ClocksInfo(
                                wall_clock_time=timestamp(1.0 + i),
                                monotonic_time=(i + 1) * 1.01,
                                wall_clock_elapsed=delta(0.01),
                                monotonic_elapsed=delta(0.01),
                                monotonic_requested_sleep=delta(0.01),
                            ),
                        ],
                    ),
                )
                for i in range(10)
            ],
        ),
        # The drift changes enough to cause warnings, without a resync.
        _TickTestCase(
            id="erratic_drift_without_jumps",
            ticks=[
                # We adjust the wall clock time slightly before the timer wakes up
                # to a bit more than the interval (1.01 seconds) to simulate a wall
                # clock forward drift.
                _TickSpec(  # Tick 1
                    wall_clock_adjustments=[Adjustment(0.9, 1.01)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(1.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(1.01),
                                monotonic_time=1.0,
                                wall_clock_elapsed=delta(1.01),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                            )
                        ],
                    ),
                ),
                # The first sleep leaves the wall clock just short of the tick.
                _TickSpec(  # Tick 2
                    wall_clock_adjustments=[
                        Adjustment(0.9, 1.99),
                        Adjustment(0.095, 2.07),
                    ],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(2.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(1.99),
                                monotonic_time=1.99,
                                wall_clock_elapsed=delta(0.98),
                                monotonic_elapsed=delta(0.99),
                                monotonic_requested_sleep=delta(0.99),
                            ),
                            ClocksInfo(
                                wall_clock_time=timestamp(2.07),
                                monotonic_time=2.0,
                                wall_clock_elapsed=delta(0.08),
                                monotonic_elapsed=delta(0.01),
                                monotonic_requested_sleep=delta(0.01),
                            ),
                        ],
                    ),
                    # The factor changed too much during the second sleep, but the
                    # absolute difference is too small to trigger a resync.
                    expected_warnings=[
                        re.escape(
                            "The wall clock time drifted too much from the monotonic time. "
                            "The wall clock advanced 0:00:00.080000 while the monotonic clock "
                            "advanced 0:00:00.010000 [previous_factor=1.010204"
                        )
                        + r"\d*"
                        + re.escape(", current_factor=0.125, tolerance=0.1]."),
                    ],
                ),
                # The clocks agree again. The timer sleeps for all 0.93 seconds
                # left to the tick, even though the previous factor was far off.
                _TickSpec(  # Tick 3
                    wall_clock_adjustments=[Adjustment(0.9, 3.0)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(3.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(3.0),
                                monotonic_time=2.93,
                                wall_clock_elapsed=delta(0.93),
                                monotonic_elapsed=delta(0.93),
                                monotonic_requested_sleep=delta(0.93),
                            ),
                        ],
                    ),
                    expected_warnings=[
                        re.escape(
                            "The wall clock time drifted too much from the monotonic time. "
                            "The wall clock advanced 0:00:00.930000 while the monotonic clock "
                            "advanced 0:00:00.930000 [previous_factor=0.125, "
                            "current_factor=1.0, tolerance=0.1]."
                        ),
                    ],
                ),
            ],
        ),
        _TickTestCase(
            id="forward_jump",
            ticks=[
                # First tick is in sync
                _TickSpec(  # Tick 1
                    wall_clock_adjustments=[Adjustment(0.9, 1.0)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(1.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(1.0),
                                monotonic_time=1.0,
                                wall_clock_elapsed=delta(1.0),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                            )
                        ],
                    ),
                ),
                # The second tick has a forward jump of 1.01 seconds, which is more
                # than the jump tolerance of 1 second, so we expect a warning and a
                # resync of the timer to the wall clock. The clocks info reports
                # the factor measured during the jump.
                _TickSpec(  # Tick 2
                    wall_clock_adjustments=[Adjustment(0.9, 3.01)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(2.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(3.01),
                                monotonic_time=2.0,
                                wall_clock_elapsed=delta(2.01),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                            )
                        ],
                    ),
                    expected_warnings=[
                        re.escape(
                            "The wall clock jumped 0:00:01.010000 (1.01 seconds) in time "
                            "(threshold=0:00:01). A tick will be triggered immediately with "
                            "the `expected_tick_time` as it was before the time jump and the "
                            "timer will be resynced to the wall clock."
                        ),
                    ],
                ),
                _TickSpec(  # Tick 3
                    wall_clock_adjustments=[Adjustment(0.9, 4.0)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(4.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(4.0),
                                monotonic_time=2.99,
                                wall_clock_elapsed=delta(0.99),
                                monotonic_elapsed=delta(0.99),
                                monotonic_requested_sleep=delta(0.99),
                            )
                        ],
                    ),
                ),
                # For the rest of the ticks, we just expect the clocks to keep being
                # in sync, so the timer will sleep for the full interval
                # (1.0 seconds) and wake up at the expected wall clock time.
                *[
                    _TickSpec(  # Tick 4, 5, ..., 10
                        wall_clock_adjustments=[Adjustment(0.9, 5.0 + i)],
                        expected_tick_info=TickInfo(
                            expected_tick_time=timestamp(5.0 + i),
                            sleep_infos=[
                                ClocksInfo(
                                    wall_clock_time=timestamp(5.0 + i),
                                    monotonic_time=3.99 + i,
                                    wall_clock_elapsed=delta(1.0),
                                    monotonic_elapsed=delta(1.0),
                                    monotonic_requested_sleep=delta(1.0),
                                )
                            ],
                        ),
                    )
                    for i in range(7)
                ],
            ],
        ),
        _TickTestCase(
            id="backward_jump",
            ticks=[
                # First tick is in sync
                _TickSpec(  # Tick 1
                    wall_clock_adjustments=[Adjustment(0.9, 1.0)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(1.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(1.0),
                                monotonic_time=1.0,
                                wall_clock_elapsed=delta(1.0),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                            )
                        ],
                    ),
                ),
                # The second tick has a backward jump of 1.1 seconds, which is more
                # than the jump tolerance of 1 second, so we expect a warning and a
                # resync of the timer to the wall clock.
                _TickSpec(  # Tick 2
                    wall_clock_adjustments=[Adjustment(0.9, 0.9)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(2.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(0.9),
                                monotonic_time=2.0,
                                wall_clock_elapsed=delta(-0.1),
                                monotonic_elapsed=delta(1.0),
                                monotonic_requested_sleep=delta(1.0),
                                wall_clock_factor=10.0,
                            )
                        ],
                    ),
                    expected_warnings=[
                        re.escape(
                            "The wall clock jumped -1 day, 23:59:58.900000 (-1.1 seconds) in "
                            "time (threshold=0:00:01). A tick will be triggered immediately "
                            "with the `expected_tick_time` as it was before the time jump "
                            "and the timer will be resynced to the wall clock.",
                        ),
                    ],
                ),
                # After the jump, the timer is resynced. The next tick is set to be
                # at 1.0, which is the next interval aligned to the epoch after 0.9
                # seconds. We make both clocks advance in sync for this tick, so
                # after this all should get back to normal.
                _TickSpec(  # Tick 3
                    wall_clock_adjustments=[Adjustment(0.09, 1.0)],
                    expected_tick_info=TickInfo(
                        expected_tick_time=timestamp(1.0),
                        sleep_infos=[
                            ClocksInfo(
                                wall_clock_time=timestamp(1.0),
                                monotonic_time=2.1,
                                wall_clock_elapsed=delta(0.1),
                                monotonic_elapsed=delta(0.1),
                                monotonic_requested_sleep=delta(0.1),
                            )
                        ],
                    ),
                ),
                # For the rest of the ticks, we just expect the clocks to keep being
                # in sync, so the timer will sleep for the full interval
                # (1.0 seconds) and wake up at the expected wall clock time.
                *[
                    _TickSpec(  # Tick 4, 5, ..., 10
                        wall_clock_adjustments=[Adjustment(0.9, 2.0 + i)],
                        expected_tick_info=TickInfo(
                            expected_tick_time=timestamp(2.0 + i),
                            sleep_infos=[
                                ClocksInfo(
                                    wall_clock_time=timestamp(2.0 + i),
                                    monotonic_time=3.1 + i,
                                    wall_clock_elapsed=delta(1.0),
                                    monotonic_elapsed=delta(1.0),
                                    monotonic_requested_sleep=delta(1.0),
                                )
                            ],
                        ),
                    )
                    for i in range(7)
                ],
            ],
        ),
    ],
    ids=lambda case: case.id,
)
async def test_ticking(
    case: _TickTestCase,
    time_driver: TimeDriver,
    caplog: pytest.LogCaptureFixture,
    asyncio_sleep_mock: AsyncMock,
) -> None:
    """Test ticking behavior of the wall clock timer."""
    # You might need to comment this out if you want to enable debug logging
    caplog.set_level(
        logging.WARNING,
        logger="frequenz.sdk.timeseries._resampling._wall_clock_timer",
    )

    interval = delta(1.0)
    timer = WallClockTimer(
        interval,
        config=replace(
            WallClockTimerConfig.from_interval(interval), max_sleep=interval
        ),
    )

    for i, tick in enumerate(case.ticks):
        _logger.debug(
            "================== %s: tick %s/%s =============================",
            case.id,
            i + 1,
            len(case.ticks),
        )
        tick = case.ticks[i]
        expected_tick_info = tick.expected_tick_info

        mono_start = mono_now()
        actual_tick_info = await time_driver.next_tick(
            tick.wall_clock_adjustments, timer.receive()
        )
        mono_end = mono_now()
        _logger.debug(
            "After tick %s: now_wall=%s, now_mono=%s, factor=%s",
            i,
            wall_now(),
            mono_end,
            (
                actual_tick_info.latest_sleep_info.wall_clock_factor
                if actual_tick_info.latest_sleep_info
                else None
            ),
        )

        assert actual_tick_info == approx_tick_info(expected_tick_info)

        if actual_tick_info.latest_sleep_info:
            assert actual_tick_info.latest_sleep_info.wall_clock_time == approx_time(
                wall_now()
            )
        assert actual_tick_info.sleep_infos[-1].monotonic_time == pytest.approx(
            mono_end
        )

        if tick.wall_clock_adjustments:
            assert timestamp(tick.wall_clock_adjustments[-1].wall_time) == approx_time(
                wall_now()
            )
        assert sum(
            to_seconds(i.monotonic_elapsed) for i in actual_tick_info.sleep_infos
        ) == pytest.approx(mono_end - mono_start)
        assert asyncio_sleep_mock.mock_calls == [
            call(pytest.approx(to_seconds(t.monotonic_elapsed)))
            for t in expected_tick_info.sleep_infos
        ]

        filtered_logs = [
            r.message
            for r in caplog.records
            if r.levelno == logging.WARNING
            and r.name == "frequenz.sdk.timeseries._resampling._wall_clock_timer"
        ]
        assert filtered_logs == [matches_re(w) for w in tick.expected_warnings]

        asyncio_sleep_mock.reset_mock()
        caplog.clear()


@pytest.mark.parametrize(
    ("jump_ms", "jump_at_ms", "first_tick_ms", "next_tick_ms"),
    [
        pytest.param(4000, 30, 100, 500, id="first-sleep-resync"),
        pytest.param(800, 30, 1300, 2300, id="first-sleep-no-resync"),
        pytest.param(950, 600, 500, 2450, id="later-sleep-no-resync"),
    ],
)
async def test_backward_jump_does_not_cause_oversleep(
    jump_ms: int,
    jump_at_ms: int,
    first_tick_ms: int,
    next_tick_ms: int,
    time_driver: TimeDriver,
) -> None:
    """Check when consecutive ticks arrive after a backward jump."""
    offset = delta(0.5)

    def jump_back() -> None:
        nonlocal offset
        offset -= delta(jump_ms / 1000)

    time_driver.datetime_mock.now.side_effect = lambda _: timestamp(mono_now()) + offset
    timer = WallClockTimer(delta(1.0))
    time_driver.loop.call_at(jump_at_ms / 1000, jump_back)

    tick = await timer.receive()
    assert tick.expected_tick_time == timestamp(1.0)
    assert mono_now() == pytest.approx(first_tick_ms / 1000)

    tick = await timer.receive()
    assert tick.expected_tick_time == timestamp(2.0 if jump_ms < 1000 else -3.0)
    assert mono_now() == pytest.approx(next_tick_ms / 1000)
    assert tick.expected_tick_time == wall_now()


@pytest.mark.parametrize("config", [None, WallClockTimerConfig()])
async def test_long_interval_splits_sleep(
    config: WallClockTimerConfig | None,
    time_driver: TimeDriver,
    asyncio_sleep_mock: AsyncMock,
) -> None:
    """Check that the timer caps each sleep and requests only the time left."""
    time_driver.datetime_mock.now.side_effect = lambda _: timestamp(mono_now())
    timer = WallClockTimer(delta(10.5), config)

    tick = await timer.receive()

    assert tick.expected_tick_time == timestamp(10.5) == wall_now()
    assert asyncio_sleep_mock.await_args_list == [call(1.0)] * 10 + [call(0.5)]
    assert len(tick.sleep_infos) == 11


async def test_short_sleep_catches_forward_jump_before_tick(
    time_driver: TimeDriver, asyncio_sleep_mock: AsyncMock
) -> None:
    """Check that the timer sees a sub-threshold jump before a tick is due."""
    offset = delta(0.0)

    def jump_forward() -> None:
        nonlocal offset
        offset += delta(0.5)

    time_driver.datetime_mock.now.side_effect = lambda _: timestamp(mono_now()) + offset
    interval = delta(1.0)
    config = WallClockTimerConfig.from_interval(interval, max_sleep_factor=0.25)
    timer = WallClockTimer(interval, config)
    time_driver.loop.call_at(0.1, jump_forward)

    tick = await timer.receive()

    assert mono_now() == pytest.approx(0.5)
    assert tick.expected_tick_time == timestamp(1.0) == wall_now()
    assert asyncio_sleep_mock.await_args_list == [call(0.25), call(0.25)]


async def test_long_interval_resyncs_after_first_sleep_with_jump(
    time_driver: TimeDriver, asyncio_sleep_mock: AsyncMock
) -> None:
    """Check that a clock jump during a long wait triggers an early resync."""
    offset = delta(60.0)

    def jump_back() -> None:
        nonlocal offset
        offset -= delta(3600.0)

    time_driver.datetime_mock.now.side_effect = lambda _: timestamp(mono_now()) + offset
    timer = WallClockTimer(delta(900.0))
    time_driver.loop.call_at(0.3, jump_back)

    tick = await timer.receive()

    assert tick.expected_tick_time == timestamp(900.0)
    assert timer.next_tick_time == timestamp(-2700.0)
    assert mono_now() == pytest.approx(1.0)
    asyncio_sleep_mock.assert_awaited_once_with(1.0)
