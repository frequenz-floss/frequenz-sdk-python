# License: MIT
# Copyright © 2023 Frequenz Energy-as-a-Service GmbH

"""Basic tests for the DataPipeline."""

import asyncio
import logging
import re
from collections.abc import Callable
from datetime import timedelta
from typing import Any
from unittest import mock

import async_solipsism
import pytest
import time_machine
from frequenz.client.common.microgrid import MicrogridId
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.client.microgrid.component import (
    AcEvCharger,
    BatteryInverter,
    ComponentConnection,
    GridConnectionPoint,
    LiIonBattery,
    SolarInverter,
    SteamBoiler,
)
from frequenz.quantities import Power
from pytest_mock import MockerFixture

from frequenz.sdk import microgrid
from frequenz.sdk.microgrid import _data_pipeline, connection_manager
from frequenz.sdk.microgrid._data_pipeline import _DataPipeline
from frequenz.sdk.timeseries.component_pool import ComponentPool

from ..timeseries.mock_microgrid import MockMicrogrid
from ..utils.mock_microgrid_client import MockMicrogridClient


@pytest.fixture(autouse=True)
def event_loop_policy() -> async_solipsism.EventLoopPolicy:
    """Return an event loop policy that uses the async solipsism event loop."""
    return async_solipsism.EventLoopPolicy()


_MICROGRID_ID = MicrogridId(1)


# loop time is advanced but not the system time
async def test_actors_started(
    fake_time: time_machine.Coordinates, mocker: MockerFixture
) -> None:
    """Test that the datasourcing, resampling and power distributing actors are started."""
    datapipeline = _DataPipeline(
        resampler_config=microgrid.EXAMPLE_RESAMPLER_CONFIG,
    )
    await asyncio.sleep(1)

    # pylint: disable=protected-access
    assert datapipeline._data_sourcing_actor is None
    assert datapipeline._resampling_actor is None
    assert datapipeline._battery_power_wrapper._power_distributing_actor is None

    datapipeline.logical_meter()

    assert datapipeline._data_sourcing_actor is not None
    assert datapipeline._data_sourcing_actor.actor is not None
    await asyncio.sleep(1)
    fake_time.shift(timedelta(seconds=1))
    assert datapipeline._data_sourcing_actor.actor.is_running

    assert datapipeline._resampling_actor is not None
    assert datapipeline._resampling_actor.actor is not None
    assert datapipeline._resampling_actor.actor.is_running

    assert datapipeline._battery_power_wrapper._power_distributing_actor is None

    grid_1 = GridConnectionPoint(
        id=ComponentId(1), microgrid_id=_MICROGRID_ID, rated_fuse_current=10_000
    )
    bat_inverter_4 = BatteryInverter(id=ComponentId(4), microgrid_id=_MICROGRID_ID)
    battery_15 = LiIonBattery(id=ComponentId(15), microgrid_id=_MICROGRID_ID)
    pv_inverter_7 = SolarInverter(id=ComponentId(7), microgrid_id=_MICROGRID_ID)
    ev_charger_9 = AcEvCharger(id=ComponentId(9), microgrid_id=_MICROGRID_ID)

    mock_client = MockMicrogridClient(
        components={grid_1, bat_inverter_4, battery_15, pv_inverter_7, ev_charger_9},
        connections={
            ComponentConnection(source=grid_1.id, destination=bat_inverter_4.id),
            ComponentConnection(source=bat_inverter_4.id, destination=battery_15.id),
            ComponentConnection(source=grid_1.id, destination=pv_inverter_7.id),
            ComponentConnection(source=grid_1.id, destination=ev_charger_9.id),
        },
    )
    mock_client.initialize(mocker)

    _data_pipeline._DATA_PIPELINE = datapipeline

    datapipeline.new_battery_pool(priority=5)
    datapipeline.new_pv_pool(priority=3)
    datapipeline.new_ev_charger_pool(priority=4)

    datapipeline.new_battery_pool(priority=1, component_ids={ComponentId(15)})
    datapipeline.new_pv_pool(priority=2, component_ids={ComponentId(7)})
    datapipeline.new_ev_charger_pool(priority=2, component_ids={ComponentId(9)})

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Unable to create BatteryPool. These component IDs are either not "
            + "batteries or are unknown: frozenset({ComponentId(4)})"
        ),
    ):
        datapipeline.new_battery_pool(priority=2, component_ids={ComponentId(4)})

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Unable to create PVPool. These component IDs are either not PV "
            + "inverters or are unknown: frozenset({ComponentId(1)})"
        ),
    ):
        datapipeline.new_pv_pool(priority=4, component_ids={ComponentId(1)})

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Unable to create EVChargerPool. These component IDs are either "
            + "not EV chargers or are unknown: frozenset({ComponentId(4)})"
        ),
    ):
        datapipeline.new_ev_charger_pool(priority=5, component_ids={ComponentId(4)})

    assert datapipeline._battery_power_wrapper._power_distributing_actor is not None
    await asyncio.sleep(1)
    assert datapipeline._battery_power_wrapper._power_distributing_actor.is_running

    await datapipeline._stop()


async def test_matryoshka_batteries_with_overlapping_pools_not_supported() -> None:
    """`allow_overlapping_pools` is refused for `MATRYOSHKA`, before connecting."""
    with (
        mock.patch.object(connection_manager, "initialize") as connect,
        pytest.raises(ValueError, match="MATRYOSHKA yet"),
    ):
        await microgrid.initialize(
            "grpc://localhost",
            resampler_config=microgrid.EXAMPLE_RESAMPLER_CONFIG,
            battery_power_manager_algorithm=microgrid.PowerManagerAlgorithm.MATRYOSHKA,
            allow_overlapping_pools=True,
        )
    connect.assert_not_called()


async def test_release_pool(mocker: MockerFixture) -> None:
    """Releasing a pool stops its reference store, unless another pool uses it."""
    grid = GridConnectionPoint(
        id=ComponentId(1), microgrid_id=_MICROGRID_ID, rated_fuse_current=10_000
    )
    inverter = BatteryInverter(id=ComponentId(4), microgrid_id=_MICROGRID_ID)
    battery = LiIonBattery(id=ComponentId(15), microgrid_id=_MICROGRID_ID)
    MockMicrogridClient(
        components={grid, inverter, battery},
        connections={
            ComponentConnection(source=grid.id, destination=inverter.id),
            ComponentConnection(source=inverter.id, destination=battery.id),
        },
    ).initialize(mocker)
    datapipeline = _DataPipeline(resampler_config=microgrid.EXAMPLE_RESAMPLER_CONFIG)

    # pylint: disable=protected-access
    first = datapipeline.new_battery_pool(priority=1, component_ids={battery.id})
    second = datapipeline.new_battery_pool(priority=2, component_ids={battery.id})
    store = first._pool_ref_store
    assert second._pool_ref_store is store
    stop = mocker.patch.object(store, "stop", wraps=store.stop)

    await datapipeline.release_pool(first)
    stop.assert_not_awaited()
    assert datapipeline._battery_pool_reference_stores == {
        frozenset({battery.id}): store
    }

    await datapipeline.release_pool(second)
    stop.assert_awaited_once()
    assert not datapipeline._battery_pool_reference_stores
    third = datapipeline.new_battery_pool(priority=1, component_ids={battery.id})
    assert third._pool_ref_store is not store

    await datapipeline._stop()


# pylint: disable-next=too-many-locals
async def test_empty_component_ids_matches_none_in_either_call_order(
    mocker: MockerFixture,
) -> None:
    """`set()` and `None` must give the same pool, no matter which comes first.

    Regression test for
    https://github.com/frequenz-floss/frequenz-sdk-python/issues/1474

    The reference store for a set of component IDs is created once and then
    reused for later calls with the same (normalized) IDs. Before the fix, an
    empty set and `None` normalized to the same cache key, but were resolved
    differently inside the reference store: a `None` pool got all components,
    while a `set()` pool got none. This meant whichever call came first decided
    what BOTH calls got.
    """
    datapipeline = _DataPipeline(
        resampler_config=microgrid.EXAMPLE_RESAMPLER_CONFIG,
    )

    grid_1 = GridConnectionPoint(
        id=ComponentId(1), microgrid_id=_MICROGRID_ID, rated_fuse_current=10_000
    )
    bat_inverter_4 = BatteryInverter(id=ComponentId(4), microgrid_id=_MICROGRID_ID)
    battery_15 = LiIonBattery(id=ComponentId(15), microgrid_id=_MICROGRID_ID)
    pv_inverter_7 = SolarInverter(id=ComponentId(7), microgrid_id=_MICROGRID_ID)
    ev_charger_9 = AcEvCharger(id=ComponentId(9), microgrid_id=_MICROGRID_ID)
    steam_boiler_11 = SteamBoiler(id=ComponentId(11), microgrid_id=_MICROGRID_ID)

    mock_client = MockMicrogridClient(
        components={
            grid_1,
            bat_inverter_4,
            battery_15,
            pv_inverter_7,
            ev_charger_9,
            steam_boiler_11,
        },
        connections={
            ComponentConnection(source=grid_1.id, destination=bat_inverter_4.id),
            ComponentConnection(source=bat_inverter_4.id, destination=battery_15.id),
            ComponentConnection(source=grid_1.id, destination=pv_inverter_7.id),
            ComponentConnection(source=grid_1.id, destination=ev_charger_9.id),
            ComponentConnection(source=grid_1.id, destination=steam_boiler_11.id),
        },
    )
    mock_client.initialize(mocker)

    # pylint: disable=protected-access
    _data_pipeline._DATA_PIPELINE = datapipeline

    all_batteries = frozenset({ComponentId(15)})
    all_pv_inverters = frozenset({ComponentId(7)})
    all_ev_chargers = frozenset({ComponentId(9)})
    all_steam_boilers = frozenset({ComponentId(11)})

    # `set()` first, then `None`: both calls must get all components.
    battery_empty_first = datapipeline.new_battery_pool(
        priority=10, component_ids=set()
    )
    battery_none_second = datapipeline.new_battery_pool(priority=11)
    assert battery_empty_first.component_ids == all_batteries
    assert battery_none_second.component_ids == all_batteries

    pv_empty_first = datapipeline.new_pv_pool(priority=10, component_ids=set())
    pv_none_second = datapipeline.new_pv_pool(priority=11)
    assert pv_empty_first.component_ids == all_pv_inverters
    assert pv_none_second.component_ids == all_pv_inverters

    ev_empty_first = datapipeline.new_ev_charger_pool(priority=10, component_ids=set())
    ev_none_second = datapipeline.new_ev_charger_pool(priority=11)
    assert ev_empty_first.component_ids == all_ev_chargers
    assert ev_none_second.component_ids == all_ev_chargers

    steam_boiler_empty_first = datapipeline.new_steam_boiler_pool(
        priority=10, component_ids=set()
    )
    steam_boiler_none_second = datapipeline.new_steam_boiler_pool(priority=11)
    assert steam_boiler_empty_first.component_ids == all_steam_boilers
    assert steam_boiler_none_second.component_ids == all_steam_boilers

    # `None` first, then `set()`: both calls must still get all components.
    battery_none_first = datapipeline.new_battery_pool(priority=20)
    battery_empty_second = datapipeline.new_battery_pool(
        priority=21, component_ids=set()
    )
    assert battery_none_first.component_ids == all_batteries
    assert battery_empty_second.component_ids == all_batteries

    pv_none_first = datapipeline.new_pv_pool(priority=20)
    pv_empty_second = datapipeline.new_pv_pool(priority=21, component_ids=set())
    assert pv_none_first.component_ids == all_pv_inverters
    assert pv_empty_second.component_ids == all_pv_inverters

    ev_none_first = datapipeline.new_ev_charger_pool(priority=20)
    ev_empty_second = datapipeline.new_ev_charger_pool(priority=21, component_ids=set())
    assert ev_none_first.component_ids == all_ev_chargers
    assert ev_empty_second.component_ids == all_ev_chargers

    steam_boiler_none_first = datapipeline.new_steam_boiler_pool(priority=20)
    steam_boiler_empty_second = datapipeline.new_steam_boiler_pool(
        priority=21, component_ids=set()
    )
    assert steam_boiler_none_first.component_ids == all_steam_boilers
    assert steam_boiler_empty_second.component_ids == all_steam_boilers

    await datapipeline._stop()


async def test_battery_pool_must_hold_every_battery_behind_its_inverters(
    mocker: MockerFixture,
) -> None:
    """A battery pool that splits the batteries behind an inverter can't control power.

    Only with the power manager for pools that share components.  Such a pool can still
    be created, for its metrics.
    """
    grid_1 = GridConnectionPoint(
        id=ComponentId(1), microgrid_id=_MICROGRID_ID, rated_fuse_current=10_000
    )
    bat_inverter_4 = BatteryInverter(id=ComponentId(4), microgrid_id=_MICROGRID_ID)
    battery_15 = LiIonBattery(id=ComponentId(15), microgrid_id=_MICROGRID_ID)
    battery_16 = LiIonBattery(id=ComponentId(16), microgrid_id=_MICROGRID_ID)
    bat_inverter_5 = BatteryInverter(id=ComponentId(5), microgrid_id=_MICROGRID_ID)
    battery_17 = LiIonBattery(id=ComponentId(17), microgrid_id=_MICROGRID_ID)

    mock_client = MockMicrogridClient(
        components={
            grid_1,
            bat_inverter_4,
            battery_15,
            battery_16,
            bat_inverter_5,
            battery_17,
        },
        connections={
            ComponentConnection(source=grid_1.id, destination=bat_inverter_4.id),
            ComponentConnection(source=bat_inverter_4.id, destination=battery_15.id),
            ComponentConnection(source=bat_inverter_4.id, destination=battery_16.id),
            ComponentConnection(source=grid_1.id, destination=bat_inverter_5.id),
            ComponentConnection(source=bat_inverter_5.id, destination=battery_17.id),
        },
    )
    mock_client.initialize(mocker)

    # The default power manager doesn't check.
    datapipeline = _DataPipeline(resampler_config=microgrid.EXAMPLE_RESAMPLER_CONFIG)
    # pylint: disable=protected-access
    _data_pipeline._DATA_PIPELINE = datapipeline
    split = datapipeline.new_battery_pool(
        priority=4, component_ids={ComponentId(16), ComponentId(17)}
    )
    assert split.component_ids == {ComponentId(16), ComponentId(17)}
    split.power_status.new_receiver()
    await split.propose_power(Power.from_watts(100.0))
    await datapipeline._stop()

    datapipeline = _DataPipeline(
        resampler_config=microgrid.EXAMPLE_RESAMPLER_CONFIG,
        allow_overlapping_pools=True,
    )
    _data_pipeline._DATA_PIPELINE = datapipeline
    split = datapipeline.new_battery_pool(
        priority=1, component_ids={ComponentId(15), ComponentId(17)}
    )
    assert split.component_ids == {ComponentId(15), ComponentId(17)}
    error = re.escape(
        "This BatteryPool can't control power. These batteries share an inverter with "
        + "batteries in the pool, but are not in it: [ComponentId(16)]"
    )
    with pytest.raises(ValueError, match=error):
        await split.propose_power(Power.from_watts(100.0))
    with pytest.raises(ValueError, match=error):
        await split.propose_charge(Power.from_watts(100.0))
    with pytest.raises(ValueError, match=error):
        await split.propose_discharge(Power.from_watts(100.0))
    with pytest.raises(ValueError, match=error):
        split.power_status.new_receiver()

    whole_group = datapipeline.new_battery_pool(
        priority=2, component_ids={ComponentId(15), ComponentId(16)}
    )
    await whole_group.propose_power(Power.from_watts(100.0))
    single = datapipeline.new_battery_pool(priority=3, component_ids={ComponentId(17)})
    single.power_status.new_receiver()

    await datapipeline._stop()


_POOL_TYPES = [
    pytest.param(
        microgrid.new_battery_pool,
        MockMicrogrid.add_batteries,
        "battery_ids",
        id="battery",
    ),
    pytest.param(
        microgrid.new_pv_pool,
        MockMicrogrid.add_solar_inverters,
        "pv_inverter_ids",
        id="pv",
    ),
    pytest.param(
        microgrid.new_ev_charger_pool,
        MockMicrogrid.add_ev_chargers,
        "evc_ids",
        id="ev_charger",
    ),
    pytest.param(
        microgrid.new_steam_boiler_pool,
        MockMicrogrid.add_steam_boilers,
        "steam_boiler_ids",
        id="steam_boiler",
    ),
]
"""The pool factory, the mock microgrid method that adds its components, and the
mock microgrid attribute that holds their IDs, for each pool type."""


@pytest.mark.parametrize("new_pool, add_components, ids_attr", _POOL_TYPES)
async def test_pools_for_all_components_share_reference_stores(
    mocker: MockerFixture,
    new_pool: Callable[..., ComponentPool[Any, Any]],
    add_components: Callable[[MockMicrogrid, int], None],
    ids_attr: str,
) -> None:
    """Test that a pool without IDs and a pool given all IDs share a reference store.

    The power manager creates pools for the explicit IDs it gets in proposals and
    bounds subscriptions.  A pool created without IDs, or with an empty set, must
    share its reference store with the pool the power manager creates for the same
    components, instead of tracking the power bounds of those components on its own.
    """
    mockgrid = MockMicrogrid(grid_meter=True, mocker=mocker)
    add_components(mockgrid, 2)
    async with mockgrid:
        all_pool = new_pool(priority=5)
        explicit_pool = new_pool(
            priority=6, component_ids=set(getattr(mockgrid, ids_attr))
        )
        empty_set_pool = new_pool(priority=7, component_ids=set())
        # pylint: disable=protected-access
        assert explicit_pool._pool_ref_store is all_pool._pool_ref_store
        assert empty_set_pool._pool_ref_store is all_pool._pool_ref_store


@pytest.mark.parametrize("new_pool, add_components, ids_attr", _POOL_TYPES)
async def test_pool_for_all_components_warns_like_explicit_ids(
    mocker: MockerFixture,
    caplog: pytest.LogCaptureFixture,
    new_pool: Callable[..., ComponentPool[Any, Any]],
    add_components: Callable[[MockMicrogrid, int], None],
    ids_attr: str,
) -> None:
    """Test that pools made without IDs and with all IDs warn as duplicates.

    The pool created without IDs resolves to all the IDs of its type, so at the same
    priority both pools have the same key.  Each warning names the resolved IDs.
    """
    mockgrid = MockMicrogrid(grid_meter=True, mocker=mocker)
    # With 6 components, the copy made of the set passed in has a smaller table than
    # the set read from the component graph.  So the two sets print in different
    # orders, and keys made from their text would not match.
    add_components(mockgrid, 6)
    async with mockgrid:
        component_ids = getattr(mockgrid, ids_attr)
        new_pool(priority=5)
        with caplog.at_level(logging.WARNING):
            new_pool(priority=5, component_ids=set(component_ids))
            new_pool(priority=5)
        warnings = [
            r.getMessage()
            for r in caplog.records
            if "already created" in r.getMessage()
        ]
        assert len(warnings) == 2
        for message in warnings:
            assert str(sorted(component_ids)) in message
            assert f"microgrid.{new_pool.__name__}(...)" in message


async def test_pools_of_different_types_without_components_dont_warn(
    mocker: MockerFixture, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that empty pools of different types, made without IDs, don't warn."""
    mockgrid = MockMicrogrid(grid_meter=True, mocker=mocker)
    # There are no PV inverters, EV chargers or steam boilers, so all three pools
    # resolve to the same empty set, and only the pool type tells them apart.
    mockgrid.add_batteries(1)
    async with mockgrid:
        with caplog.at_level(logging.WARNING):
            microgrid.new_pv_pool(priority=5)
            microgrid.new_ev_charger_pool(priority=5)
            microgrid.new_steam_boiler_pool(priority=5)
        warnings = [r for r in caplog.records if "already created" in r.getMessage()]
        assert not warnings
