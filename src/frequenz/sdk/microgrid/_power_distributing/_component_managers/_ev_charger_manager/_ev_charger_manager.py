# License: MIT
# Copyright © 2024 Frequenz Energy-as-a-Service GmbH

"""Manage EV chargers for the power distributor."""

import asyncio
import collections.abc
import logging
from datetime import datetime, timedelta, timezone

from frequenz.channels import (
    LatestValueCache,
    Sender,
    merge,
    select,
    selected_from,
)
from frequenz.channels.event import Event
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.client.microgrid.component import EvCharger
from frequenz.quantities import Power, Voltage
from typing_extensions import override

from ....._internal._asyncio import run_forever
from ....._internal._math import is_close_to_zero
from .....timeseries import Sample3Phase
from .... import _data_pipeline, connection_manager
from ...._old_component_data import EVChargerData
from ..._component_pool_status_tracker import ComponentPoolStatusTracker
from ..._component_status import ComponentPoolStatus, EVChargerStatusTracker
from ...request import Request
from ...result import Result
from .._component_manager import ComponentManager
from .._utils import _set_component_power
from ._config import EVDistributionConfig
from ._states import EvcState, EvcStates

_logger = logging.getLogger(__name__)


# `_unreachable_power_formula()` is an optional hook, only needed by managers that
# subscribe to unreachable power, which this one doesn't. Pylint considers it abstract
# because its default implementation raises `NotImplementedError`.
class EVChargerManager(ComponentManager):  # pylint: disable=abstract-method
    """Manage ev chargers for the power distributor."""

    @override
    def __init__(
        self,
        component_pool_status_sender: Sender[ComponentPoolStatus],
        results_sender: Sender[Result],
        api_power_request_timeout: timedelta,
    ):
        """Initialize the ev charger data manager.

        Args:
            component_pool_status_sender: Channel for sending information about which
                components are expected to be working.
            results_sender: Channel for sending results of power distribution.
            api_power_request_timeout: Timeout to use when making power requests to
                the microgrid API.
        """
        super().__init__()
        self._results_sender = results_sender
        self._api_power_request_timeout = api_power_request_timeout
        self._ev_charger_ids = self._get_ev_charger_ids()
        self._evc_states = EvcStates()
        self._voltage_cache: LatestValueCache[Sample3Phase[Voltage]] = LatestValueCache(
            _data_pipeline.voltage_per_phase().new_receiver(),
            unique_id=f"{type(self).__name__}«{hex(id(self))}»:voltage_cache",
        )
        self._config = EVDistributionConfig(component_ids=self._ev_charger_ids)
        self._component_pool_status_tracker = ComponentPoolStatusTracker(
            component_ids=self._ev_charger_ids,
            component_status_sender=component_pool_status_sender,
            max_data_age=timedelta(seconds=10.0),
            max_blocking_duration=timedelta(seconds=30.0),
            component_status_tracker_type=EVChargerStatusTracker,
        )
        self._task: asyncio.Task[None] | None = None
        self._waiting_requests: dict[frozenset[ComponentId], Request] = {}
        """The newest unhandled request for each set of EV chargers, next one first."""

        self._new_request_event = Event(name="new_request")
        """Set when there are waiting requests."""

        self._active_requests: dict[ComponentId, Request] = {}
        """The request that each EV charger gets its power from.

        An EV charger has none before the first request for it.  It also has none after
        its request was replaced by a newer one that doesn't include it.
        """

    @override
    def component_ids(self) -> collections.abc.Set[ComponentId]:
        """Return the set of ev charger ids."""
        return self._ev_charger_ids

    @override
    async def start(self) -> None:
        """Start the ev charger data manager."""
        # Need to start a task only if there are EV chargers in the component graph.
        if self._ev_charger_ids:
            self._task = asyncio.create_task(run_forever(self._run))

    @override
    async def distribute_power(self, request: Request) -> None:
        """Distribute the requested power to the ev chargers.

        Args:
            request: Request to get the distribution for.
        """
        if not self._ev_charger_ids:
            return
        component_ids = frozenset(request.component_ids)
        if (replaced := self._waiting_requests.get(component_ids)) is not None:
            _logger.debug("Waiting request %s replaced with %s", replaced, request)
        # A newer request for the same EV chargers keeps the position of the waiting one,
        # so that frequent requests for one set don't hold up the others.  But it goes to
        # the end when a request that shares some of its EV chargers is waiting, because
        # the one that is handled last wins.
        if any(
            not component_ids.isdisjoint(waiting_ids)
            for waiting_ids in self._waiting_requests
            if waiting_ids != component_ids
        ):
            self._waiting_requests.pop(component_ids, None)
        self._waiting_requests[component_ids] = request
        self._new_request_event.set()

    @override
    async def stop(self) -> None:
        """Stop the ev charger manager."""
        await self._voltage_cache.stop()
        await self._component_pool_status_tracker.stop()

    def _get_ev_charger_ids(self) -> collections.abc.Set[ComponentId]:
        """Return the IDs of all EV chargers present in the component graph."""
        return {
            evc.id
            for evc in connection_manager.get().component_graph.components(
                matching_types=EvCharger
            )
        }

    def _unallocated_power(self, component_id: ComponentId) -> Power:
        """Return the power of an EV charger's request that is not allocated yet.

        Args:
            component_id: The ID of the EV charger.

        Returns:
            The power of the request, minus the power allocated to all EV chargers in it.
                It is negative when more is allocated than requested, and zero without a
                request.
        """
        if (request := self._active_requests.get(component_id)) is None:
            return Power.zero()
        return request.power - self._evc_states.get_total_allocated_power(
            request.component_ids
        )

    def _allocate_new_ev(self, component_id: ComponentId) -> dict[ComponentId, Power]:
        """Allocate power to a newly connected EV charger.

        Args:
            component_id: ID of the EV charger to allocate power to.

        Returns:
            A dictionary containing updated power allocations for the EV chargers.
        """
        available_power = self._unallocated_power(component_id)
        voltage = self._voltage_cache.get().min()
        if voltage is None:
            _logger.warning(
                "Voltage data is not available. Cannot allocate power to EV charger %s",
                component_id,
            )
            return {}
        initial_power = voltage * self._config.initial_current * 3.0
        if available_power > initial_power:
            return {component_id: initial_power}

        min_power = voltage * self._config.min_current * 3.0
        if available_power > min_power:
            return {component_id: min_power}

        return {}

    def _act_on_new_data(self, ev_data: EVChargerData) -> dict[ComponentId, Power]:
        """Act on new data from an EV charger.

        Args:
            ev_data: New data from the EV charger.

        Returns:
            A dictionary containing updated power allocations for the EV chargers.
        """
        component_id = ev_data.component_id
        ev_connected = ev_data.is_ev_connected()
        ev_previously_connected = self._evc_states.get(
            component_id
        ).last_data.is_ev_connected()

        # if EV is just connected, try to set config.initial_current, throttle other
        # EVs if necessary
        ev_newly_connected = ev_connected and not ev_previously_connected
        if ev_newly_connected:
            _logger.info("New EV connected to EV charger %s", component_id)
            return self._allocate_new_ev(component_id)

        # if EV is disconnected, set limit to 0.0.  redistribution to other EVs will
        # happen separately, when possible.
        if not ev_connected:
            if ev_previously_connected:
                _logger.info("EV disconnected from EV charger %s", component_id)
            if self._evc_states.get(component_id).last_allocation > Power.zero():
                return {component_id: Power.zero()}

        # else if last throttling was less than 'increase_power_interval', do nothing.
        now = datetime.now(tz=timezone.utc)
        last_throttling_time = self._evc_states.get(component_id).last_reallocation_time
        if last_throttling_time is not None:
            dur = now - last_throttling_time
            if dur < self._config.increase_power_interval:
                return {}

        # if ev's target power was previously set to zero, treat it like it is newly
        # connected
        evc = self._evc_states.get(component_id)
        if is_close_to_zero(evc.last_allocation.as_watts()):
            return self._allocate_new_ev(component_id)

        # if the ev charger is already allocated the max power, do nothing
        allottable_power = Power.from_watts(
            evc.last_data.active_power_inclusion_upper_bound
            - evc.last_allocation.as_watts()
        )
        allottable_power = min(allottable_power, self._unallocated_power(component_id))

        if (
            is_close_to_zero(allottable_power.as_watts())
            or allottable_power < Power.zero()
        ):
            return {}

        target_power = min(
            evc.last_allocation + allottable_power,
            Power.from_watts(evc.last_data.active_power_inclusion_upper_bound),
        )
        _logger.debug(
            "Increasing power to EV charger %s from %s to %s",
            component_id,
            evc.last_allocation,
            target_power,
        )
        return {component_id: target_power}

    def _act_on_new_request(self, request: Request) -> dict[ComponentId, Power]:
        """Store a new request, and lower power limits if its EV chargers have too much.

        They have too much when they use more than the requested power together, or when
        more than that is allocated to them.

        Args:
            request: The new request.

        Returns:
            The new power limits of the EV chargers that have to change.
        """
        component_ids = request.component_ids
        target_power = request.power
        _logger.debug(
            "New target power for %s: %s", sorted(component_ids), target_power
        )
        # Each older request that shares a charger is dropped for all its chargers.
        # Otherwise the power of the shared charger would count in both requests.
        self._active_requests = {
            component_id: other
            for component_id, other in self._active_requests.items()
            if component_ids.isdisjoint(other.component_ids)
        } | dict.fromkeys(component_ids, request)
        used_power = self._evc_states.get_total_used_power(component_ids)
        allocated_power = self._evc_states.get_total_allocated_power(component_ids)
        changes: dict[ComponentId, Power] = {}
        if target_power < used_power:
            diff_power = used_power - target_power
            changes = self._throttle_ev_chargers(component_ids, diff_power)
            _logger.warning(
                "Throttling EV chargers %s by %s-%s=%s: %s",
                sorted(component_ids),
                used_power,
                target_power,
                diff_power,
                changes,
            )
        elif target_power < allocated_power:
            diff_power = allocated_power - target_power
            changes = self._deallocate_unused_power(component_ids, diff_power)
        return changes

    async def _run(self) -> None:  # pylint: disable=too-many-locals
        """Run the main event loop of the EV charger manager."""
        api = connection_manager.get().api_client
        ev_charger_data_rx = merge(
            *(EVChargerData.subscribe(api, evc_id) for evc_id in self._ev_charger_ids)
        )
        async for selected in select(ev_charger_data_rx, self._new_request_event):
            target_power_changes = {}
            now = datetime.now(tz=timezone.utc)
            request: Request | None = None

            if selected_from(selected, ev_charger_data_rx):
                evc_data = selected.message
                request = self._active_requests.get(evc_data.component_id)
                # If a new ev charger is added, add it to the state tracker, with
                # now as the last reallocation time and last charging time.
                #
                # This means it won't be assigned any power until the reallocation
                # duration has passed.
                if evc_data.component_id not in self._evc_states:
                    self._evc_states.add_evc(
                        EvcState(
                            component_id=evc_data.component_id,
                            last_data=evc_data,
                            power=Power.zero(),
                            last_allocation=Power.zero(),
                            last_reallocation_time=now,
                            last_charging_time=now,
                        )
                    )
                    target_power_changes = {evc_data.component_id: Power.zero()}

                # See if the ev charger has room for more power, and if the last
                # allocation was not in the last reallocation duration.
                else:
                    target_power_changes = self._act_on_new_data(evc_data)
                    self._evc_states.get(evc_data.component_id).update_state(evc_data)

            elif selected_from(selected, self._new_request_event):
                request = self._waiting_requests.pop(next(iter(self._waiting_requests)))
                if self._waiting_requests:
                    self._new_request_event.set()
                target_power_changes = self._act_on_new_request(request)

            if target_power_changes:
                _logger.debug("Setting power to EV chargers: %s", target_power_changes)
            else:
                continue
            for component_id, power in target_power_changes.items():
                self._evc_states.get(component_id).update_last_allocation(power, now)

            # A charger without a request can only be set to 0 W: when its first data
            # comes, or when its EV is unplugged.  No pool waits for that result.
            request_or_zero = request or Request(
                Power.zero(), set(target_power_changes)
            )
            result = await _set_component_power(
                request=request_or_zero,
                target_power=request_or_zero.power,
                allocations=target_power_changes,
                api_request_timeout=self._api_power_request_timeout,
                remaining_power=Power.zero(),
                component_category="EV charger",
            )
            if request is not None:
                await self._results_sender.send(result)

    def _deallocate_unused_power(
        self, component_ids: collections.abc.Set[ComponentId], to_deallocate: Power
    ) -> dict[ComponentId, Power]:
        """Lower the power limits of EV chargers that don't use all of their power.

        This prioritizes reducing power to EV chargers that aren't consuming the
        allocated power.

        Args:
            component_ids: The component IDs of the EV chargers.
            to_deallocate: The amount of power to reduce their total allocated power by.

        Returns:
            The new power limits of the EV chargers that have to change.
        """
        voltage = self._voltage_cache.get().min()
        if voltage is None:
            _logger.warning(
                "Voltage data is unavailable. Can't deallocate power from EV chargers",
            )
            return {}
        min_power = voltage * self._config.min_current * 3.0

        evc_list = self._evc_states.get_known(component_ids)
        evc_list.sort(key=lambda st: st.last_allocation - st.power, reverse=True)

        deallocated_power = Power.zero()
        target_power_changes = {}

        for evc in evc_list:
            if deallocated_power >= to_deallocate:
                break
            ev_to_deallocate = evc.last_allocation - evc.power
            if ev_to_deallocate <= Power.zero():
                continue
            ev_to_deallocate = min(ev_to_deallocate, to_deallocate - deallocated_power)
            tgt_power = evc.last_allocation - ev_to_deallocate
            if tgt_power < min_power:
                tgt_power = Power.zero()
            deallocated_power += evc.last_allocation - tgt_power
            target_power_changes[evc.component_id] = tgt_power
        return target_power_changes

    def _throttle_ev_chargers(  # pylint: disable=too-many-locals
        self,
        component_ids: collections.abc.Set[ComponentId],
        throttle_by: Power,
    ) -> dict[ComponentId, Power]:
        """Lower the power limits of EV chargers that together use too much power.

        This targets EV chargers that are currently consuming the most.

        Level 1 throttling is done by reducing the power to the minimum current required
        to charge the EV.  When the consumption is still above the target power, level 2
        throttling is done by reducing the power to 0.

        Args:
            component_ids: The component IDs of the EV chargers.
            throttle_by: The amount of power to reduce their total used power by.

        Returns:
            The new power limits of the EV chargers that have to change.
        """
        min_power = Power.zero()
        voltage = self._voltage_cache.get().min()
        if voltage is None:
            _logger.warning(
                "Voltage data is not available. Cannot perform level 1 throttling.",
            )
        else:
            min_power = voltage * self._config.min_current * 3.0

        evc_list = self._evc_states.get_known(component_ids)
        evc_list.sort(key=lambda st: (st.power, st.last_allocation), reverse=True)

        level1_throttling_count = 0
        level1_amps_achieved = Power.zero()

        level2_throttling_count = 0
        level2_amps_achieved = Power.zero()

        for evc in evc_list:
            evc_power = evc.power
            evc_level1_power = Power.zero()
            if evc_power > min_power:
                evc_level1_power = evc_power - min_power

            if evc_power == Power.zero():
                evc_power = evc.last_allocation

            if evc_power == Power.zero():
                break

            if level1_amps_achieved < throttle_by:
                level1_amps_achieved += evc_level1_power
                level1_throttling_count += 1
            else:
                break
            if level2_amps_achieved < throttle_by:
                level2_amps_achieved += evc_power
                level2_throttling_count += 1

        if level1_amps_achieved >= throttle_by:
            throttled_powers = {
                evc.component_id: min_power
                for evc in evc_list[:level1_throttling_count]
            }
        else:
            throttled_powers = {
                evc.component_id: Power.zero()
                for evc in evc_list[:level2_throttling_count]
            }
        _logger.debug("Throttling: %s", throttled_powers)
        return throttled_powers
