# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""A check for the system bounds trackers of the component pools."""

import asyncio
import typing
from collections import abc
from datetime import datetime, timezone

from frequenz.channels import Broadcast, Receiver, Sender
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power
from pytest_mock import MockerFixture

from frequenz.sdk import timeseries
from frequenz.sdk.actor import BackgroundService
from frequenz.sdk.microgrid._power_distributing import ComponentPoolStatus
from frequenz.sdk.timeseries._base_types import SystemBounds

from .receive_timeout import Timeout, receive_timeout
from .unreachable_power import UnreachablePowerFeeder

DataT = typing.TypeVar("DataT")


# pylint: disable-next=too-many-arguments,too-many-locals
async def check_bounds_go_away_once(
    mocker: MockerFixture,
    *,
    data_type: type[DataT],
    wrapper: abc.Callable[..., DataT],
    new_tracker: abc.Callable[
        [set[ComponentId], Receiver[ComponentPoolStatus], Sender[SystemBounds]],
        BackgroundService,
    ],
    inclusion: tuple[float, float],
) -> None:
    """Check that a tracker sends bounds without inclusion bounds once.

    It sends them when no component is usable any more, not before it sent bounds,
    and sends bounds again once a component is usable and sends data.

    Args:
        mocker: The mocker to patch with.
        data_type: The class of the component data, to patch its `subscribe`.
        wrapper: The test wrapper of the component data class, to create the data.
        new_tracker: Creates the tracker for some component IDs, a status receiver
            and a bounds sender.
        inclusion: The inclusion bounds of the component, in watts.
    """
    mocker.patch("frequenz.sdk.microgrid.connection_manager.get")
    UnreachablePowerFeeder(mocker, 0.0)
    data_channel = Broadcast[DataT](name="data")
    mocker.patch.object(
        data_type, "subscribe", side_effect=lambda *_: data_channel.new_receiver()
    )
    status_channel = Broadcast[ComponentPoolStatus](name="status")
    status_tx = status_channel.new_sender()
    bounds_channel = Broadcast[SystemBounds](name="bounds")
    bounds_rx = bounds_channel.new_receiver()
    component = ComponentId(8)
    tracker = new_tracker(
        {component}, status_channel.new_receiver(), bounds_channel.new_sender()
    )
    expected = timeseries.Bounds(
        Power.from_watts(inclusion[0]), Power.from_watts(inclusion[1])
    )

    async def send_data() -> None:
        await data_channel.new_sender().send(
            wrapper(
                component,
                datetime.now(tz=timezone.utc),
                active_power_inclusion_lower_bound=inclusion[0],
                active_power_exclusion_lower_bound=0.0,
                active_power_exclusion_upper_bound=0.0,
                active_power_inclusion_upper_bound=inclusion[1],
            )
        )

    async def set_usable(usable: bool) -> None:
        await status_tx.send(
            ComponentPoolStatus(
                working={component} if usable else set(), uncertain=set()
            )
        )

    tracker.start()
    try:
        await asyncio.sleep(0.01)
        # Nothing is sent before there are bounds.
        await set_usable(False)
        assert await receive_timeout(bounds_rx) is Timeout

        await set_usable(True)
        await send_data()
        bounds = await receive_timeout(bounds_rx, timeout=1.0)
        assert isinstance(bounds, SystemBounds)
        assert bounds.inclusion_bounds == expected

        await set_usable(False)
        bounds = await receive_timeout(bounds_rx, timeout=1.0)
        assert isinstance(bounds, SystemBounds)
        assert bounds.inclusion_bounds is None
        assert bounds.exclusion_bounds is None

        # They are sent only once.
        await set_usable(False)
        await send_data()
        assert await receive_timeout(bounds_rx) is Timeout

        # Once the component is usable and sends data, the bounds come back.
        await set_usable(True)
        await send_data()
        bounds = await receive_timeout(bounds_rx, timeout=1.0)
        assert isinstance(bounds, SystemBounds)
        assert bounds.inclusion_bounds == expected
    finally:
        await tracker.stop()
