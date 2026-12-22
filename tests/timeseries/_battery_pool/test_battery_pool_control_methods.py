# License: MIT
# Copyright © 2023 Frequenz Energy-as-a-Service GmbH

"""Test the battery pool control methods."""

import asyncio
import dataclasses
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta, timezone
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import async_solipsism
import pytest
from frequenz.channels import LatestValueCache, Receiver, Sender
from frequenz.quantities import Power
from pytest_mock import MockerFixture

from frequenz.sdk import microgrid, timeseries
from frequenz.sdk.microgrid import _power_distributing
from frequenz.sdk.microgrid._power_distributing import ComponentPoolStatus
from frequenz.sdk.microgrid._power_distributing._component_pool_status_tracker import (
    ComponentPoolStatusTracker,
)
from frequenz.sdk.timeseries.battery_pool._metric_calculator import (
    PowerBoundsCalculator,
)
from frequenz.sdk.timeseries.battery_pool.messages import BatteryPoolReport

from ...utils.component_data_streamer import MockComponentDataStreamer
from ...utils.component_data_wrapper import BatteryDataWrapper, InverterDataWrapper
from ...utils.unreachable_power import UnreachablePowerFeeder
from ..mock_microgrid import MockMicrogrid


@pytest.fixture
def event_loop_policy() -> async_solipsism.EventLoopPolicy:
    """Event loop policy."""
    return async_solipsism.EventLoopPolicy()


@dataclasses.dataclass(frozen=True)
class Mocks:
    """Mocks for the tests."""

    microgrid: MockMicrogrid
    """A mock microgrid instance."""

    streamer: MockComponentDataStreamer
    """A mock component data streamer."""

    battery_status_sender: Sender[ComponentPoolStatus]
    """Sender for sending status of the batteries."""


# pylint doesn't understand fixtures. It thinks it is redefined name.
# pylint: disable=redefined-outer-name


# Every test runs with each power manager, except where a test sets
# `allow_overlapping_pools` itself.
@pytest.fixture
async def mocks(
    mocker: MockerFixture, allow_overlapping_pools: bool
) -> AsyncIterator[Mocks]:
    """Fixture for the mocks."""
    mockgrid = MockMicrogrid()
    mockgrid.add_batteries(4)
    await mockgrid.start(mocker)

    # pylint: disable=protected-access
    if microgrid._data_pipeline._DATA_PIPELINE is not None:
        microgrid._data_pipeline._DATA_PIPELINE = None
    await microgrid._data_pipeline.initialize(
        dataclasses.replace(
            microgrid.EXAMPLE_RESAMPLER_CONFIG, resampling_period=timedelta(seconds=0.1)
        ),
        allow_overlapping_pools=allow_overlapping_pools,
    )
    streamer = MockComponentDataStreamer(mockgrid.mock_client)

    dp = microgrid._data_pipeline._DATA_PIPELINE
    assert dp is not None
    assert dp._allow_overlapping_pools is allow_overlapping_pools
    assert dp._battery_power_wrapper._allow_overlapping_pools is allow_overlapping_pools

    try:
        yield Mocks(
            mockgrid,
            streamer,
            dp._battery_power_wrapper.status_channel.new_sender(),
        )
    finally:
        await asyncio.gather(dp._stop(), streamer.stop(), mockgrid.cleanup())


class TestBatteryPoolControl:
    """Test the battery pool control methods."""

    async def _patch_battery_pool_status(
        self, mocks: Mocks, mocker: MockerFixture, battery_ids: list[int] | None = None
    ) -> None:
        """Patch the battery pool status.

        If `battery_ids` is not None, the mock will always return `battery_ids`.
        Otherwise, it will return the requested batteries.
        """
        if battery_ids:
            mock = MagicMock(spec=ComponentPoolStatusTracker)
            mock.get_working_components.return_value = battery_ids
            mocker.patch(
                "frequenz.sdk.microgrid._power_distributing._component_managers"
                "._battery_manager.ComponentPoolStatusTracker",
                return_value=mock,
            )
        else:
            mock = MagicMock(spec=ComponentPoolStatusTracker)
            mock.get_working_components.side_effect = set
            mocker.patch(
                "frequenz.sdk.microgrid._power_distributing._component_managers"
                "._battery_manager.ComponentPoolStatusTracker",
                return_value=mock,
            )
        await mocks.battery_status_sender.send(
            ComponentPoolStatus(
                working=set(mocks.microgrid.battery_ids), uncertain=set()
            )
        )

    async def _init_data_for_batteries(
        self, mocks: Mocks, *, exclusion_bounds: tuple[float, float] | None = None
    ) -> None:
        excl_lower = exclusion_bounds[0] if exclusion_bounds else 0.0
        excl_upper = exclusion_bounds[1] if exclusion_bounds else 0.0
        now = datetime.now(tz=timezone.utc)
        for battery_id in mocks.microgrid.battery_ids:
            mocks.streamer.start_streaming(
                BatteryDataWrapper(
                    battery_id,
                    now,
                    soc=50.0,
                    soc_lower_bound=10.0,
                    soc_upper_bound=90.0,
                    power_exclusion_lower_bound=excl_lower,
                    power_exclusion_upper_bound=excl_upper,
                    power_inclusion_lower_bound=-1000.0,
                    power_inclusion_upper_bound=1000.0,
                    capacity=2000.0,
                ),
                0.05,
            )

    async def _init_data_for_inverters(self, mocks: Mocks) -> None:
        now = datetime.now(tz=timezone.utc)
        for inv_id in mocks.microgrid.battery_inverter_ids:
            mocks.streamer.start_streaming(
                InverterDataWrapper(
                    inv_id,
                    now,
                    active_power_exclusion_lower_bound=0.0,
                    active_power_exclusion_upper_bound=0.0,
                    active_power_inclusion_lower_bound=-1000.0,
                    active_power_inclusion_upper_bound=1000.0,
                ),
                0.05,
            )

    def _assert_report(  # pylint: disable=too-many-arguments
        self,
        report: BatteryPoolReport | None,
        *,
        power: float | None,
        lower: float,
        upper: float,
        dist_result: _power_distributing.Result | None = None,
        expected_result_pred: (
            Callable[[_power_distributing.Result], bool] | None
        ) = None,
    ) -> None:
        assert report is not None
        assert report.target_power == (
            Power.from_watts(power) if power is not None else None
        )
        assert report.bounds is not None
        assert report.bounds.lower == Power.from_watts(lower)
        assert report.bounds.upper == Power.from_watts(upper)
        if expected_result_pred is not None:
            assert dist_result is not None
            assert expected_result_pred(dist_result)

    async def _recv_reports_until(
        self,
        bounds_rx: Receiver[BatteryPoolReport],
        check: Callable[[BatteryPoolReport], bool],
    ) -> BatteryPoolReport | None:
        """Receive reports until the given condition is met."""
        max_reports = 10
        ctr = 0
        while ctr < max_reports:
            ctr += 1
            async with asyncio.timeout(10.0):
                report = await bounds_rx.receive()
            if check(report):
                return report
        return None

    async def test_case_1(
        self,
        mocks: Mocks,
        mocker: MockerFixture,
    ) -> None:
        """Test case 1.

        - single battery pool with all batteries.
        - all batteries are working, then one battery stops working.
        """
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )

        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        battery_pool = microgrid.new_battery_pool(priority=5)

        bounds_rx = battery_pool.power_status.new_receiver()
        latest_dist_result = LatestValueCache(
            battery_pool.power_distribution_results.new_receiver()
        )

        report = await self._recv_reports_until(
            bounds_rx,
            lambda r: r.bounds is not None
            and r.bounds.upper == Power.from_watts(4000.0),
        )
        self._assert_report(report, power=None, lower=-4000.0, upper=4000.0)

        await battery_pool.propose_power(Power.from_watts(1000.0))

        self._assert_report(
            await bounds_rx.receive(), power=1000.0, lower=-4000.0, upper=4000.0
        )

        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 250.0)
            for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        self._assert_report(
            await bounds_rx.receive(),
            power=1000.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )

        set_power.reset_mock()

        # First battery stops working (aka set_power never returns for it, times out).
        async def side_effect(inv_id: int, _: float) -> None:
            if inv_id == mocks.microgrid.battery_inverter_ids[0]:
                await asyncio.sleep(1000.0)

        set_power.side_effect = side_effect
        await battery_pool.propose_power(Power.from_watts(100.0))
        self._assert_report(
            await bounds_rx.receive(),
            power=100.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 25.0) for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        set_power.reset_mock()
        self._assert_report(
            await bounds_rx.receive(),
            power=100.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.PartialFailure
            )
            and result.failed_components == {mocks.microgrid.battery_ids[0]},
        )

        # There should be an automatic retry.
        set_power.side_effect = None
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 25.0) for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        self._assert_report(
            await bounds_rx.receive(),
            power=100.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )

    async def test_case_2(self, mocks: Mocks, mocker: MockerFixture) -> None:
        """Test case 2.

        - two battery pools with different batteries.
        - all batteries are working.
        """
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )

        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        battery_pool_1 = microgrid.new_battery_pool(
            priority=5, component_ids=set(mocks.microgrid.battery_ids[:2])
        )
        bounds_1_rx = battery_pool_1.power_status.new_receiver()
        battery_pool_2 = microgrid.new_battery_pool(
            priority=5, component_ids=set(mocks.microgrid.battery_ids[2:])
        )
        bounds_2_rx = battery_pool_2.power_status.new_receiver()
        latest_dist_result_2 = LatestValueCache(
            battery_pool_2.power_distribution_results.new_receiver()
        )

        self._assert_report(
            await bounds_1_rx.receive(), power=None, lower=-2000.0, upper=2000.0
        )
        self._assert_report(
            await bounds_2_rx.receive(), power=None, lower=-2000.0, upper=2000.0
        )
        await battery_pool_1.propose_power(Power.from_watts(1000.0))
        self._assert_report(
            await bounds_1_rx.receive(), power=1000.0, lower=-2000.0, upper=2000.0
        )
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 2
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 500.0)
            for inv_id in mocks.microgrid.battery_inverter_ids[:2]
        ]
        set_power.reset_mock()

        await battery_pool_2.propose_power(Power.from_watts(1000.0))

        bounds = await bounds_2_rx.receive()
        if not latest_dist_result_2.has_value():
            bounds = await bounds_2_rx.receive()
        self._assert_report(bounds, power=1000.0, lower=-2000.0, upper=2000.0)
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 2
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 500.0)
            for inv_id in mocks.microgrid.battery_inverter_ids[2:]
        ]

    @pytest.mark.parametrize(
        "allow_overlapping_pools", [False], ids=["default-pm"], indirect=True
    )
    async def test_nested_pool_gets_only_its_own_results(
        self, mocks: Mocks, mocker: MockerFixture
    ) -> None:
        """With the default power manager, a pool gets no results of a pool inside it."""
        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        batteries = mocks.microgrid.battery_ids
        outer = microgrid.new_battery_pool(priority=5, component_ids=set(batteries[:2]))
        inner = microgrid.new_battery_pool(priority=5, component_ids=set(batteries[:1]))
        outer_results = outer.power_distribution_results.new_receiver()
        inner_results = inner.power_distribution_results.new_receiver()
        await self._recv_reports_until(
            inner.power_status.new_receiver(), lambda report: report.bounds is not None
        )

        await inner.propose_power(Power.from_watts(500.0))
        async with asyncio.timeout(10.0):
            result = await inner_results.receive()
        assert result.request.component_ids == set(batteries[:1])
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(outer_results.receive(), timeout=0.2)

    @pytest.mark.parametrize(
        "allow_overlapping_pools", [True], ids=["overlapping-pm"], indirect=True
    )
    async def test_overlapping_pools(  # pylint: disable=too-many-locals
        self, mocks: Mocks, mocker: MockerFixture
    ) -> None:
        """Two battery pools that share batteries, at different priorities."""
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )

        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        batteries = mocks.microgrid.battery_ids
        inverters = mocks.microgrid.battery_inverter_ids
        battery_pool_1 = microgrid.new_battery_pool(
            priority=5, component_ids=set(batteries[:3])
        )
        bounds_1_rx = battery_pool_1.power_status.new_receiver()
        battery_pool_2 = microgrid.new_battery_pool(
            priority=1, component_ids=set(batteries[1:])
        )
        bounds_2_rx = battery_pool_2.power_status.new_receiver()
        latest_dist_result_1 = LatestValueCache(
            battery_pool_1.power_distribution_results.new_receiver()
        )

        await battery_pool_1.propose_power(Power.from_watts(1500.0))
        await battery_pool_2.propose_power(Power.from_watts(1500.0))

        # The first pool goes first to the battery the second pool doesn't want, and
        # puts the rest in the shared batteries.  Then each pool's power is spread
        # again over the room the other leaves: the first pool over 1000 W in its own
        # battery and 1100 W in the shared ones, and the second pool over the
        # 8500 / 7 W the first leaves in the shared batteries and 1000 W in its own.
        own_1 = 1500.0 * 1000.0 / 2100.0
        shared_1 = 1500.0 - own_1
        own_2 = 1500.0 * 1000.0 / (3000.0 - shared_1)
        shared_2 = 1500.0 - own_2
        report_1 = await self._recv_reports_until(
            bounds_1_rx,
            lambda report: report.target_power is not None
            and report.target_power.as_watts()
            == pytest.approx(own_1 + shared_1 + shared_2),
        )
        assert report_1 is not None
        assert report_1.allocated_power == Power.from_watts(1500.0)
        report_2 = await self._recv_reports_until(
            bounds_2_rx,
            lambda report: report.target_power is not None
            and report.target_power.as_watts()
            == pytest.approx(shared_1 + shared_2 + own_2),
        )
        assert report_2 is not None
        assert report_2.allocated_power == Power.from_watts(1500.0)
        # The second pool can use what the first pool leaves before the even spread,
        # for either direction of its own proposal.  If it wants positive power, the
        # first pool goes to its own battery first and leaves the shared batteries
        # -2500 W to 1500 W.  If it wants negative power, the first pool puts all of
        # its 1500 W in the shared batteries and leaves them -3500 W to 500 W.  Its own
        # battery adds -1000 W to 1000 W.
        assert report_2.bounds is not None
        assert report_2.bounds.lower == Power.from_watts(-4500.0)
        assert report_2.bounds.upper == Power.from_watts(2500.0)

        await asyncio.sleep(0.1)  # Wait for the power to be distributed.
        latest = {call.args[0]: call.args[1] for call in set_power.call_args_list}
        assert latest == {
            inverters[0]: pytest.approx(own_1),
            inverters[1]: pytest.approx((shared_1 + shared_2) / 2.0),
            inverters[2]: pytest.approx((shared_1 + shared_2) / 2.0),
            inverters[3]: pytest.approx(own_2),
        }
        # The first pool sees the results of its buckets.
        assert latest_dist_result_1.has_value()
        assert latest_dist_result_1.get().request.component_ids <= set(batteries[:3])

    async def test_pool_of_existing_buckets_gets_a_report(
        self, mocks: Mocks, mocker: MockerFixture
    ) -> None:
        """A new pool made of buckets that already have bounds gets a report."""
        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        batteries = mocks.microgrid.battery_ids
        pool_1 = microgrid.new_battery_pool(
            priority=5, component_ids=set(batteries[:2])
        )
        bounds_1_rx = pool_1.power_status.new_receiver()
        pool_2 = microgrid.new_battery_pool(
            priority=1, component_ids=set(batteries[2:])
        )
        bounds_2_rx = pool_2.power_status.new_receiver()
        for bounds_rx in (bounds_1_rx, bounds_2_rx):
            async with asyncio.timeout(10.0):
                await bounds_rx.receive()

        pool_3 = microgrid.new_battery_pool(priority=3, component_ids=set(batteries))
        async with asyncio.timeout(10.0):
            report = await pool_3.power_status.new_receiver().receive()
        self._assert_report(report, power=None, lower=-4000.0, upper=4000.0)

    async def test_case_3(self, mocks: Mocks, mocker: MockerFixture) -> None:
        """Test case 3.

        - two battery pools with same batteries, but different priorities.
        - all batteries are working.
        """
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )

        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        battery_pool_1 = microgrid.new_battery_pool(priority=2)
        bounds_1_rx = battery_pool_1.power_status.new_receiver()
        battery_pool_2 = microgrid.new_battery_pool(priority=1)
        bounds_2_rx = battery_pool_2.power_status.new_receiver()
        latest_dist_result_2 = LatestValueCache(
            battery_pool_2.power_distribution_results.new_receiver()
        )

        self._assert_report(
            await bounds_1_rx.receive(), power=None, lower=-4000.0, upper=4000.0
        )
        self._assert_report(
            await bounds_2_rx.receive(), power=None, lower=-4000.0, upper=4000.0
        )
        await battery_pool_1.propose_power(
            Power.from_watts(-1000.0),
            bounds=timeseries.Bounds(Power.from_watts(-1000.0), Power.from_watts(0.0)),
        )
        self._assert_report(
            await bounds_1_rx.receive(), power=-1000.0, lower=-4000.0, upper=4000.0
        )
        self._assert_report(
            await bounds_2_rx.receive(), power=-1000.0, lower=0.0, upper=1000.0
        )
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, -250.0)
            for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        set_power.reset_mock()

        await battery_pool_2.propose_power(
            Power.from_watts(200.0),
            bounds=timeseries.Bounds(Power.from_watts(0.0), Power.from_watts(1000.0)),
        )
        self._assert_report(
            await bounds_1_rx.receive(), power=-800.0, lower=-4000.0, upper=4000.0
        )
        bounds = await bounds_2_rx.receive()
        if not latest_dist_result_2.has_value():
            bounds = await bounds_2_rx.receive()
        self._assert_report(bounds, power=-800.0, lower=0.0, upper=1000.0)
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, -200.0)
            for inv_id in mocks.microgrid.battery_inverter_ids
        ]

    async def test_case_4(self, mocks: Mocks, mocker: MockerFixture) -> None:
        """Test case 4.

        - single battery pool with all batteries.
        - all batteries are working, but have exclusion bounds.
        """
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )
        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks, exclusion_bounds=(-100.0, 100.0))
        await self._init_data_for_inverters(mocks)

        battery_pool = microgrid.new_battery_pool(priority=5)
        bounds_rx = battery_pool.power_status.new_receiver()
        latest_dist_result = LatestValueCache(
            battery_pool.power_distribution_results.new_receiver()
        )

        self._assert_report(
            await bounds_rx.receive(), power=None, lower=-4000.0, upper=4000.0
        )

        await battery_pool.propose_power(Power.from_watts(1000.0))

        self._assert_report(
            await bounds_rx.receive(), power=1000.0, lower=-4000.0, upper=4000.0
        )
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 250.0)
            for inv_id in mocks.microgrid.battery_inverter_ids
        ]

        self._assert_report(
            await bounds_rx.receive(),
            power=1000.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )

        set_power.reset_mock()

        # Non-zero power but within the exclusion bounds should get adjusted to nearest
        # available power.
        await battery_pool.propose_power(Power.from_watts(50.0))

        report = await self._recv_reports_until(
            bounds_rx, lambda r: r.target_power == Power.from_watts(400.0)
        )
        self._assert_report(report, power=400.0, lower=-4000.0, upper=4000.0)
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 100.0)
            for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        self._assert_report(
            await bounds_rx.receive(),
            power=400.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )

        set_power.reset_mock()

        # Zero power should be allowed, even if there are exclusion bounds.
        await battery_pool.propose_power(Power.from_watts(0.0))

        self._assert_report(
            await bounds_rx.receive(), power=0.0, lower=-4000.0, upper=4000.0
        )
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 0.0) for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        self._assert_report(
            await bounds_rx.receive(),
            power=0.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )

        set_power.reset_mock()

        # Non-zero power but within the exclusion bounds should get adjusted to nearest
        # available power.
        await battery_pool.propose_power(Power.from_watts(-150.0))

        self._assert_report(
            await bounds_rx.receive(), power=-400.0, lower=-4000.0, upper=4000.0
        )
        await asyncio.sleep(0.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, -100.0)
            for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        self._assert_report(
            await bounds_rx.receive(),
            power=-400.0,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )

        # Resetting the power should lead to default (zero) power getting set for all
        # the batteries.
        set_power.reset_mock()
        await battery_pool.propose_power(None)
        self._assert_report(
            await bounds_rx.receive(), power=None, lower=-4000.0, upper=4000.0
        )
        await asyncio.sleep(0.0)
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 0.0) for inv_id in mocks.microgrid.battery_inverter_ids
        ]
        self._assert_report(
            await bounds_rx.receive(),
            power=None,
            lower=-4000.0,
            upper=4000.0,
            dist_result=latest_dist_result.get(),
            expected_result_pred=lambda result: isinstance(
                result, _power_distributing.Success
            ),
        )

    async def test_no_resend_0w(self, mocks: Mocks, mocker: MockerFixture) -> None:
        """Test that 0W command is not resent unnecessarily."""
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )
        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        battery_pool = microgrid.new_battery_pool(priority=5)
        bounds_rx = battery_pool.power_status.new_receiver()

        self._assert_report(
            await bounds_rx.receive(), power=None, lower=-4000.0, upper=4000.0
        )

        # First send 0W command.  This should result in API calls.
        await battery_pool.propose_power(Power.from_watts(0.0))

        self._assert_report(
            await bounds_rx.receive(), power=0.0, lower=-4000.0, upper=4000.0
        )
        await asyncio.sleep(1.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 0.0) for inv_id in mocks.microgrid.battery_inverter_ids
        ]

        set_power.reset_mock()

        # Sending 0W again should not result in any API calls.
        await battery_pool.propose_power(Power.from_watts(0.0))
        await asyncio.sleep(1.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 0

        set_power.reset_mock()

        # Sending a different power should result in API calls.
        await battery_pool.propose_power(Power.from_watts(100.0))
        await asyncio.sleep(1.0)
        assert set_power.call_count == 4
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 25.0) for inv_id in mocks.microgrid.battery_inverter_ids
        ]

    async def test_resend_0w_after_failure(
        self, mocks: Mocks, mocker: MockerFixture
    ) -> None:
        """Test that 0W is sent again to an inverter whose last command failed.

        A command that timed out may still have been applied. The battery status
        is mocked, so the failed battery is not blocked before the next request.
        """
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )
        await self._patch_battery_pool_status(mocks, mocker)
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        battery_pool = microgrid.new_battery_pool(priority=5)
        bounds_rx = battery_pool.power_status.new_receiver()
        self._assert_report(
            await bounds_rx.receive(), power=None, lower=-4000.0, upper=4000.0
        )

        await battery_pool.propose_power(Power.from_watts(0.0))
        await asyncio.sleep(1.0)  # Wait for the power to be distributed.
        assert set_power.call_count == 4

        # The command to the first inverter times out.
        failing_inverter = mocks.microgrid.battery_inverter_ids[0]

        async def side_effect(inv_id: int, _: float) -> None:
            if inv_id == failing_inverter:
                await asyncio.sleep(1000.0)

        set_power.side_effect = side_effect
        await battery_pool.propose_power(Power.from_watts(100.0))
        await asyncio.sleep(20.0)  # Wait for the requests to time out.

        set_power.side_effect = None
        set_power.reset_mock()
        await battery_pool.propose_power(Power.from_watts(0.0))
        await asyncio.sleep(1.0)
        assert sorted(set_power.call_args_list) == [
            mocker.call(inv_id, 0.0) for inv_id in mocks.microgrid.battery_inverter_ids
        ]

    async def test_unreachable_battery_power_counts_towards_bounds(
        self, mocks: Mocks, mocker: MockerFixture
    ) -> None:
        """Test that the bounds include the power of a battery that isn't working.

        A battery that stops working can keep running at its last command, and
        the power distributor subtracts its measured power from the target power. If
        the pool bounds leave that power out, it is taken off the target twice and
        the working batteries are left short by it.
        """
        set_power = cast(
            AsyncMock,
            microgrid.connection_manager.get().api_client.set_component_power_active,
        )
        unreachable_battery = mocks.microgrid.battery_ids[0]
        working = set(mocks.microgrid.battery_ids[1:])
        mock = MagicMock(spec=ComponentPoolStatusTracker)
        mock.get_working_components.return_value = working
        mocker.patch(
            "frequenz.sdk.microgrid._power_distributing._component_managers"
            "._battery_manager.ComponentPoolStatusTracker",
            return_value=mock,
        )
        await mocks.battery_status_sender.send(
            ComponentPoolStatus(working=working, uncertain={unreachable_battery})
        )
        # The battery that isn't working is still discharging at its limit.
        feeder = UnreachablePowerFeeder(mocker, -1000.0)
        feeder.start()
        await self._init_data_for_batteries(mocks)
        await self._init_data_for_inverters(mocks)

        battery_pool = microgrid.new_battery_pool(priority=5)
        bounds_rx = battery_pool.power_status.new_receiver()

        report = await self._recv_reports_until(
            bounds_rx,
            lambda r: r.bounds is not None
            and r.bounds.lower != Power.from_watts(-3000.0),
        )
        # The working batteries can do [-3000, 3000] W, and the battery that isn't
        # working adds its -1000 W.
        self._assert_report(report, power=None, lower=-4000.0, upper=2000.0)

        # The working batteries get their full -1000 W each, not -666.67 W.
        await battery_pool.propose_power(Power.from_watts(-4000.0))
        await asyncio.sleep(1.0)
        assert {
            call.args[0]: call.args[1] for call in set_power.call_args_list
        } == pytest.approx(
            {inv_id: -1000.0 for inv_id in mocks.microgrid.battery_inverter_ids[1:]}
        )
        feeder.cancel()

    async def test_bounds_tracker_groups_batteries_like_the_bounds(
        self, mocks: Mocks
    ) -> None:
        """Test that the unreachable-power tracker groups batteries by inverter.

        The bounds count the batteries behind a working battery's inverter as
        working, so the tracker must too.
        """
        calculator = PowerBoundsCalculator(
            set(mocks.microgrid.battery_ids), lambda _component_ids: ""
        )
        # pylint: disable-next=protected-access
        groups = calculator.unreachable_power._sibling_groups
        assert groups is calculator._bat_bats_map  # pylint: disable=protected-access
