# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for the system bounds trackers of the component pools."""

import asyncio
import typing
from collections import abc
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pytest
from frequenz.channels import Broadcast, Receiver, Sender
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power
from pytest_mock import MockerFixture

from frequenz.sdk import timeseries
from frequenz.sdk.actor import BackgroundService
from frequenz.sdk.microgrid._old_component_data import (
    EVChargerData,
    InverterData,
    SteamBoilerData,
)
from frequenz.sdk.microgrid._power_distributing import ComponentPoolStatus
from frequenz.sdk.timeseries._base_types import SystemBounds
from frequenz.sdk.timeseries.ev_charger_pool._system_bounds_tracker import (
    EVCSystemBoundsTracker,
)
from frequenz.sdk.timeseries.pv_pool._system_bounds_tracker import (
    PVSystemBoundsTracker,
)
from frequenz.sdk.timeseries.steam_boiler_pool._system_bounds_tracker import (
    SteamBoilerSystemBoundsTracker,
)

from ..utils.component_data_wrapper import (
    EvChargerDataWrapper,
    InverterDataWrapper,
    SteamBoilerDataWrapper,
)
from ..utils.receive_timeout import Timeout, receive_timeout
from ..utils.unreachable_power import UnreachablePowerFeeder


class BoundsTrackerTester:
    """Runs a system bounds tracker with mocked component data and status."""

    def __init__(
        self,
        mocker: MockerFixture,
        *,
        data_type: type[typing.Any],
        new_data: abc.Callable[..., typing.Any],
        new_tracker: abc.Callable[
            [set[ComponentId], Receiver[ComponentPoolStatus], Sender[SystemBounds]],
            BackgroundService,
        ],
        inclusion_watts: tuple[float, float],
    ) -> None:
        """Initialize this instance.

        Args:
            mocker: The mocker to patch with.
            data_type: The class of the component data, to patch its `subscribe`.
            new_data: Creates data of a component, with a component ID, a timestamp and
                the bounds.
            new_tracker: Creates the tracker for some component IDs, a status receiver
                and a bounds sender.
            inclusion_watts: The inclusion bounds of each component at scale 1.
        """
        self._mocker = mocker
        self._data_type = data_type
        self._new_data = new_data
        self._new_tracker = new_tracker
        self._inclusion_watts = inclusion_watts
        self._data_channel = Broadcast[typing.Any](name="data")
        self._status_channel = Broadcast[ComponentPoolStatus](name="status")
        self._bounds_channel = Broadcast[SystemBounds](name="bounds")
        self._bounds_rx = self._bounds_channel.new_receiver()

    @asynccontextmanager
    async def run(self, component_ids: set[ComponentId]) -> abc.AsyncIterator[None]:
        """Run the tracker for the given components."""
        self._mocker.patch("frequenz.sdk.microgrid.connection_manager.get")
        UnreachablePowerFeeder(self._mocker, 0.0)
        self._mocker.patch.object(
            self._data_type,
            "subscribe",
            side_effect=lambda _, component_id: (
                self._data_channel.new_receiver().filter(
                    lambda data: data.component_id == component_id
                )
            ),
        )
        async with self._new_tracker(
            component_ids,
            self._status_channel.new_receiver(),
            self._bounds_channel.new_sender(),
        ):
            await asyncio.sleep(0.01)
            yield

    async def set_usable(
        self, *component_ids: ComponentId, uncertain: bool = False
    ) -> None:
        """Send a status that makes only the given components usable.

        Args:
            *component_ids: The components to make usable.
            uncertain: Whether they are uncertain instead of working.
        """
        usable = set(component_ids)
        await self._status_channel.new_sender().send(
            ComponentPoolStatus(
                working=set() if uncertain else usable,
                uncertain=usable if uncertain else set(),
            )
        )

    async def send_data(
        self, component_id: ComponentId, scale: float, *, exclusion_watts: float = 0.0
    ) -> None:
        """Send data of a component.

        Args:
            component_id: The component that the data is from.
            scale: What to multiply the inclusion bounds of the component by.
            exclusion_watts: The upper exclusion bound, and the lower one negated.
        """
        await self._data_channel.new_sender().send(
            self._new_data(
                component_id,
                datetime.now(tz=timezone.utc),
                active_power_inclusion_lower_bound=self._inclusion_watts[0] * scale,
                active_power_exclusion_lower_bound=-exclusion_watts,
                active_power_exclusion_upper_bound=exclusion_watts,
                active_power_inclusion_upper_bound=self._inclusion_watts[1] * scale,
            )
        )

    async def expect_bounds(
        self, total_scale: float, *, exclusion_watts: float = 0.0
    ) -> None:
        """Check the bounds that are sent next.

        Args:
            total_scale: The sum of the scales of the components that must count.
            exclusion_watts: The upper exclusion bound, and the lower one negated.
        """
        bounds = await receive_timeout(self._bounds_rx, timeout=1.0)
        assert isinstance(bounds, SystemBounds)
        assert bounds.inclusion_bounds == timeseries.Bounds(
            Power.from_watts(self._inclusion_watts[0] * total_scale),
            Power.from_watts(self._inclusion_watts[1] * total_scale),
        )
        assert bounds.exclusion_bounds == timeseries.Bounds(
            Power.from_watts(-exclusion_watts), Power.from_watts(exclusion_watts)
        )

    async def expect_message_without_bounds(self) -> None:
        """Check that the message sent next has `None` for both bounds."""
        bounds = await receive_timeout(self._bounds_rx, timeout=1.0)
        assert isinstance(bounds, SystemBounds)
        assert bounds.inclusion_bounds is None
        assert bounds.exclusion_bounds is None

    async def expect_nothing_sent(self) -> None:
        """Check that no message arrives within a short wait."""
        assert await receive_timeout(self._bounds_rx) is Timeout


@pytest.fixture(
    params=[
        (InverterData, InverterDataWrapper, PVSystemBoundsTracker, (-1000.0, 0.0)),
        (
            SteamBoilerData,
            SteamBoilerDataWrapper,
            SteamBoilerSystemBoundsTracker,
            (0.0, 5000.0),
        ),
    ],
    ids=["pv", "steam_boiler"],
)
def tester(
    request: pytest.FixtureRequest, mocker: MockerFixture
) -> BoundsTrackerTester:
    """Return a tester for the PV or the steam boiler bounds tracker."""
    data_type, new_data, new_tracker, inclusion_watts = request.param
    return BoundsTrackerTester(
        mocker,
        data_type=data_type,
        new_data=new_data,
        new_tracker=new_tracker,
        inclusion_watts=inclusion_watts,
    )


async def test_recovered_component_counts_at_once(tester: BoundsTrackerTester) -> None:
    """A component counts with its latest data as soon as it is usable again.

    That is the case for data from before it became unusable, and for data that it sent
    while it was unusable.
    """
    steady_id, recovering_id = ComponentId(8), ComponentId(18)
    async with tester.run({steady_id, recovering_id}):
        await tester.set_usable(steady_id, recovering_id)
        await tester.send_data(steady_id, 1.0)
        await tester.expect_bounds(1.0)
        await tester.send_data(recovering_id, 1.0)
        await tester.expect_bounds(2.0)

        await tester.set_usable(steady_id)
        await tester.expect_bounds(1.0)
        await tester.set_usable(steady_id, recovering_id)
        await tester.expect_bounds(2.0)

        await tester.set_usable(steady_id)
        await tester.expect_bounds(1.0)
        await tester.send_data(recovering_id, 0.5)
        await tester.expect_nothing_sent()
        await tester.set_usable(steady_id, recovering_id)
        await tester.expect_bounds(1.5)


async def test_uncertain_components_count(tester: BoundsTrackerTester) -> None:
    """Uncertain components count towards the bounds, like working ones."""
    component_id = ComponentId(8)
    async with tester.run({component_id}):
        await tester.set_usable(component_id, uncertain=True)
        await tester.send_data(component_id, 1.0)
        await tester.expect_bounds(1.0)


async def test_changed_exclusion_bounds_are_sent(tester: BoundsTrackerTester) -> None:
    """Bounds are also sent when only the exclusion bounds change."""
    component_id = ComponentId(8)
    async with tester.run({component_id}):
        await tester.set_usable(component_id)
        await tester.send_data(component_id, 1.0)
        await tester.expect_bounds(1.0)
        await tester.send_data(component_id, 1.0, exclusion_watts=100.0)
        await tester.expect_bounds(1.0, exclusion_watts=100.0)
        await tester.send_data(component_id, 1.0, exclusion_watts=100.0)
        await tester.expect_nothing_sent()


async def test_one_message_without_bounds_is_sent(tester: BoundsTrackerTester) -> None:
    """One message without bounds is sent when no component is usable any more.

    No message is sent before the first bounds, and the bounds come back as soon as a
    component is usable again.
    """
    component_id = ComponentId(8)
    async with tester.run({component_id}):
        await tester.set_usable()
        await tester.expect_nothing_sent()

        await tester.set_usable(component_id)
        await tester.send_data(component_id, 1.0)
        await tester.expect_bounds(1.0)

        await tester.set_usable()
        await tester.expect_message_without_bounds()

        await tester.set_usable()
        await tester.send_data(component_id, 0.5)
        await tester.expect_nothing_sent()

        await tester.set_usable(component_id)
        await tester.expect_bounds(0.5)


async def test_ev_charger_bounds_stay(mocker: MockerFixture) -> None:
    """The last bounds of EV chargers stay when no EV charger is usable any more."""
    tester = BoundsTrackerTester(
        mocker,
        data_type=EVChargerData,
        new_data=EvChargerDataWrapper,
        new_tracker=EVCSystemBoundsTracker,
        inclusion_watts=(0.0, 5000.0),
    )
    component_id = ComponentId(8)
    async with tester.run({component_id}):
        await tester.set_usable(component_id)
        # Data that arrives before the status is dropped.
        await asyncio.sleep(0.01)
        await tester.send_data(component_id, 1.0)
        await tester.expect_bounds(1.0)

        await tester.set_usable()
        await tester.expect_nothing_sent()
