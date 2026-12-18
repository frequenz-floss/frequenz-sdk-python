# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for the bounds trackers of the power manager for pools that share components."""

# pylint: disable=protected-access

import asyncio
import dataclasses
import typing
from collections import abc
from datetime import datetime, timedelta, timezone

import async_solipsism
import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.client.microgrid.component import ComponentStateCode
from frequenz.quantities import Power
from pytest_mock import MockerFixture

from frequenz.sdk import microgrid
from frequenz.sdk.microgrid._data_pipeline import _DataPipeline
from frequenz.sdk.microgrid._power_managing._overlapping import (
    OverlappingPowerManagingActor,
)
from frequenz.sdk.timeseries._base_types import SystemBounds

from ....timeseries.mock_microgrid import MockMicrogrid
from ....utils.component_data_streamer import MockComponentDataStreamer
from ....utils.component_data_wrapper import InverterDataWrapper


@pytest.fixture
def event_loop_policy() -> async_solipsism.EventLoopPolicy:
    """Event loop policy."""
    return async_solipsism.EventLoopPolicy()


@dataclasses.dataclass
class _Setup:
    """A data pipeline with the power manager for pools that share components."""

    data_pipeline: _DataPipeline
    streamer: MockComponentDataStreamer
    inverters: list[ComponentId]

    @property
    def actor(self) -> OverlappingPowerManagingActor:
        """The power manager of the PV inverters."""
        actor = self.data_pipeline._pv_power_wrapper._power_managing_actor
        assert isinstance(actor, OverlappingPowerManagingActor)
        return actor

    def stream(self, lower_bounds: abc.Sequence[float]) -> None:
        """Stream data from each inverter, with the given inclusion lower bounds."""
        now = datetime.now(tz=timezone.utc)
        for inverter, lower in zip(self.inverters, lower_bounds):
            data = InverterDataWrapper(
                inverter,
                now,
                states={ComponentStateCode.READY},
                active_power=0.0,
                active_power_inclusion_lower_bound=lower,
                active_power_inclusion_upper_bound=0.0,
            )
            try:
                self.streamer.update_stream(data)
            except KeyError:
                self.streamer.start_streaming(data, 0.05)

    async def wait_for_buckets(self, *buckets: abc.Iterable[ComponentId]) -> None:
        """Wait until the power manager tracks the bounds of exactly these buckets."""
        expected = {frozenset(bucket) for bucket in buckets}
        async with asyncio.timeout(5.0):
            while set(self.actor._bounds_trackers) != expected:
                await asyncio.sleep(0.01)


@pytest.fixture
async def setup(mocker: MockerFixture) -> typing.AsyncIterator[_Setup]:
    """Create a microgrid with 4 PV inverters, and pools that can share them."""
    mockgrid = MockMicrogrid(grid_meter=True, num_namespaces=3)
    mockgrid.add_solar_inverters(4)
    await mockgrid.start(mocker)
    if microgrid._data_pipeline._DATA_PIPELINE is not None:
        microgrid._data_pipeline._DATA_PIPELINE = None
    await microgrid._data_pipeline.initialize(
        dataclasses.replace(
            microgrid.EXAMPLE_RESAMPLER_CONFIG, resampling_period=timedelta(seconds=0.1)
        ),
        allow_overlapping_pools=True,
    )
    data_pipeline = typing.cast(_DataPipeline, microgrid._data_pipeline._DATA_PIPELINE)
    streamer = MockComponentDataStreamer(mockgrid.mock_client)
    setup = _Setup(data_pipeline, streamer, list(mockgrid.pv_inverter_ids))
    setup.stream([-1000.0, -2000.0, -3000.0, -4000.0])
    try:
        yield setup
    finally:
        await asyncio.gather(data_pipeline._stop(), streamer.stop(), mockgrid.cleanup())


async def test_split_bucket_stops_its_tracker(setup: _Setup) -> None:
    """The bounds tracker of a bucket that no user pool shares stops when it splits."""
    first, second, third, fourth = setup.inverters
    _ = microgrid.new_pv_pool(
        priority=1, component_ids=set(setup.inverters)
    ).power_status
    _ = microgrid.new_pv_pool(priority=2, component_ids={first, second}).power_status
    # The bucket of the third and fourth inverter has only the power manager's pool.
    await setup.wait_for_buckets({first, second}, {third, fourth})
    stores = setup.data_pipeline._pv_pool_reference_stores
    split = stores[frozenset({third, fourth})]
    assert split.bounds_tracker is not None
    assert split.bounds_tracker.is_running
    task = setup.actor._bounds_trackers[frozenset({third, fourth})].task

    _ = microgrid.new_pv_pool(priority=3, component_ids={third}).power_status
    await setup.wait_for_buckets({first, second}, {third}, {fourth})
    assert task.done()
    assert not split.bounds_tracker.is_running
    assert frozenset({third, fourth}) not in stores
    assert frozenset({fourth}) in stores


async def test_split_bucket_keeps_user_pool(setup: _Setup) -> None:
    """A user pool that shares a split bucket's tracker keeps working."""
    first, second, _, _ = setup.inverters
    pair = microgrid.new_pv_pool(priority=2, component_ids={first, second})
    reports = pair.power_status.new_receiver()
    await setup.wait_for_buckets({first, second})
    store = setup.data_pipeline._pv_pool_reference_stores[frozenset({first, second})]
    tracker = setup.actor._bounds_trackers[frozenset({first, second})]

    _ = microgrid.new_pv_pool(priority=3, component_ids={first}).power_status
    await setup.wait_for_buckets({first}, {second})
    assert (
        setup.data_pipeline._pv_pool_reference_stores[frozenset({first, second})]
        is store
    )
    assert store.bounds_tracker is not None
    assert store.bounds_tracker.is_running
    # The power manager stopped receiving the pool's bounds.
    async with asyncio.timeout(1.0):
        while await tracker.receiver.ready():
            tracker.receiver.consume()

    # The pool still gets its bounds, and the power manager still sets its power.
    bounds_receiver = pair.system_power_bounds.new_receiver()
    setup.stream([-1500.0, -2000.0])
    async with asyncio.timeout(5.0):
        while True:
            bounds = await bounds_receiver.receive()
            assert isinstance(bounds, SystemBounds)
            if bounds.inclusion_bounds is not None and (
                bounds.inclusion_bounds.lower == Power.from_watts(-3500.0)
            ):
                break
    await pair.propose_power(Power.from_watts(-3000.0))
    async with asyncio.timeout(5.0):
        while (await reports.receive()).target_power != Power.from_watts(-3000.0):
            pass
