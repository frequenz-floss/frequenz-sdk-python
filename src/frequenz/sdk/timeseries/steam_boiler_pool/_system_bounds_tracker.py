# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""System bounds tracker for steam boilers."""

import asyncio
from collections import abc

from frequenz.channels import Receiver, Sender, merge, select, selected_from
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from ..._internal._asyncio import run_forever
from ...actor import BackgroundService
from ...microgrid import connection_manager
from ...microgrid._old_component_data import SteamBoilerData
from ...microgrid._power_distributing._component_status import ComponentPoolStatus
from ...microgrid._power_distributing._unreachable_power import (
    UnreachablePowerTracker,
)
from .._base_types import Sample, SystemBounds, no_system_bounds
from ..component_pool._system_bounds import aggregate_system_bounds


class SteamBoilerSystemBoundsTracker(BackgroundService):
    """Track the system bounds for steam boilers.

    System bounds are the aggregate bounds for the usable steam boilers in the pool,
    which are the ones that are working or uncertain.  They are calculated from the
    individual bounds received from the microgrid API.

    The power measured on the steam boilers that aren't usable is added to the inclusion
    bounds, because the power distributor subtracts it from the target power.

    The system bounds are sent to the `bounds_sender` whenever they change.  When no
    usable steam boiler has data any more, one `SystemBounds` is sent with its inclusion
    and exclusion bounds set to `None`.
    """

    def __init__(
        self,
        component_ids: abc.Set[ComponentId],
        status_receiver: Receiver[ComponentPoolStatus],
        bounds_sender: Sender[SystemBounds],
    ):
        """Initialize the system bounds tracker.

        Args:
            component_ids: The ids of the components to track.
            status_receiver: A receiver that streams the status of the steam boilers in
                the pool.
            bounds_sender: A sender to send the system bounds to.
        """
        super().__init__()

        self._component_ids = component_ids
        self._status_receiver = status_receiver
        self._bounds_sender = bounds_sender
        self._latest_component_data: dict[ComponentId, SteamBoilerData] = {}
        # Starting without bounds means that nothing is sent before the first bounds.
        self._last_sent_bounds = no_system_bounds()
        self._usable_ids: abc.Set[ComponentId] = frozenset()
        self._unreachable_power = UnreachablePowerTracker(
            component_ids, connection_manager.get().component_graph.steam_boiler_formula
        )

    def start(self) -> None:
        """Start the steam boiler system bounds tracker."""
        self._tasks.add(asyncio.create_task(run_forever(self._run)))

    async def _send_bounds(self) -> None:
        """Calculate and send the aggregate system bounds if they have changed."""
        bounds = aggregate_system_bounds(
            self._latest_component_data, self._usable_ids, self._unreachable_power.power
        )
        # The comparison ignores the timestamps.
        if bounds != self._last_sent_bounds:
            self._last_sent_bounds = bounds
            await self._bounds_sender.send(bounds)

    async def _run(self) -> None:
        """Run the system bounds tracker."""
        api_client = connection_manager.get().api_client
        steam_boiler_data_rx = merge(
            *(
                SteamBoilerData.subscribe(api_client, component_id)
                for component_id in self._component_ids
            )
        )

        unreachable_power_rx = self._unreachable_power.new_receiver()
        try:
            await self._track(steam_boiler_data_rx, unreachable_power_rx)
        finally:
            await self._unreachable_power.stop()

    async def _track(
        self,
        steam_boiler_data_rx: Receiver[SteamBoilerData],
        unreachable_power_rx: Receiver[Sample[Power]],
    ) -> None:
        # The usable components are kept when the tracker restarts after an error.
        await self._unreachable_power.update(self._usable_ids)
        status_rx = self._status_receiver
        async for selected in select(
            status_rx, steam_boiler_data_rx, unreachable_power_rx
        ):
            if selected_from(selected, status_rx):
                pool_status = selected.message
                self._usable_ids = pool_status.working | pool_status.uncertain
                await self._unreachable_power.update(self._usable_ids)
            elif selected_from(selected, steam_boiler_data_rx):
                # Data of components that aren't usable is kept too, so that their
                # bounds count as soon as they are usable again.
                data = selected.message
                self._latest_component_data[data.component_id] = data
            elif selected_from(selected, unreachable_power_rx):
                pass  # Only the bounds need to be recalculated.

            await self._send_bounds()
