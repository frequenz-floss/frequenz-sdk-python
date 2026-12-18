# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""The power manager for pools that share components."""

from __future__ import annotations

import asyncio
import logging
import sys
from collections import abc
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, NamedTuple, assert_never

from frequenz.channels import (
    Receiver,
    ReceiverStoppedError,
    Sender,
    select,
    selected_from,
)
from frequenz.channels.event import Event
from frequenz.channels.timer import MonotonicTimer, SkipMissedAndDrift
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.client.microgrid.component import (
    Battery,
    EvCharger,
    SolarInverter,
    SteamBoiler,
)
from frequenz.quantities import Power
from typing_extensions import override

from ...._internal._asyncio import cancel_and_await, run_forever
from ...._internal._channels import ChannelRegistry
from ....actor import Actor
from ....timeseries._base_types import SystemBounds
from ... import _data_pipeline, _power_distributing
from .._base_classes import (
    DefaultPower,
    PowerManagerAlgorithm,
    Proposal,
    ReportRequest,
    _Report,
)
from ._allocation import Bucket
from ._base_algorithm import BucketAlgorithm
from ._matryoshka import OverlappingMatryoshka
from ._shifting_matryoshka import OverlappingShiftingMatryoshka

if TYPE_CHECKING:
    from ....timeseries.component_pool._component_pool import ComponentPool

_logger = logging.getLogger(__name__)


_FIRST_BOUNDS_TIMEOUT = timedelta(seconds=5.0)
"""How long a new bucket waits for its first bounds before it counts as having none."""


class _BoundsTracker(NamedTuple):
    """The task that tracks the bounds of a bucket, and where it gets them from."""

    task: asyncio.Task[None]
    """The task."""

    pool: ComponentPool[Any, Any]
    """The pool of the bucket's components that the power manager created."""

    receiver: Receiver[SystemBounds]
    """The receiver for the pool's system bounds."""


class OverlappingPowerManagingActor(  # pylint: disable=too-many-instance-attributes
    Actor
):
    """The power manager for pools that share components."""

    def __init__(  # pylint: disable=too-many-arguments
        self,
        *,
        proposals_receiver: Receiver[Proposal],
        bounds_subscription_receiver: Receiver[ReportRequest],
        power_distributing_requests_sender: Sender[_power_distributing.Request],
        power_distributing_results_receiver: Receiver[_power_distributing.Result],
        channel_registry: ChannelRegistry,
        algorithm: PowerManagerAlgorithm,
        default_power: DefaultPower,
        component_class: type[Battery | EvCharger | SolarInverter | SteamBoiler],
    ):
        """Create a new instance of the power manager.

        Args:
            proposals_receiver: The receiver for proposals.
            bounds_subscription_receiver: The receiver for bounds subscriptions.
            power_distributing_requests_sender: The sender for power distribution
                requests.
            power_distributing_results_receiver: The receiver for power distribution
                results.
            channel_registry: The channel registry.
            algorithm: The power management algorithm to use.
            default_power: The default power to use for the components.
            component_class: The class of component this instance is going to support.
        """
        self._component_class = component_class
        self._bounds_subscription_receiver = bounds_subscription_receiver
        self._power_distributing_requests_sender = power_distributing_requests_sender
        self._power_distributing_results_receiver = power_distributing_results_receiver
        self._channel_registry = channel_registry
        self._proposals_receiver = proposals_receiver

        self._bounds_trackers: dict[Bucket, _BoundsTracker] = {}
        self._subscriptions: dict[
            frozenset[ComponentId], dict[int, Sender[_Report]]
        ] = {}
        self._sent_power: dict[Bucket, Power] = {}
        self._sent_reports: dict[tuple[frozenset[ComponentId], int], _Report] = {}
        # The buckets whose bounds changed since the main loop last sent their target
        # powers and reports, and the event that wakes it for them.
        self._bounds_changed: set[Bucket] = set()
        self._bounds_event = Event(name="bounds_changed")

        match algorithm:
            case PowerManagerAlgorithm.MATRYOSHKA:
                self._algorithm: BucketAlgorithm[Any] = OverlappingMatryoshka(
                    max_proposal_age=timedelta(seconds=60.0),
                    default_power=default_power,
                )
            case PowerManagerAlgorithm.SHIFTING_MATRYOSHKA:
                self._algorithm = OverlappingShiftingMatryoshka(
                    max_proposal_age=timedelta(seconds=60.0),
                    default_power=default_power,
                )
            case _:
                assert_never(algorithm)

        super().__init__()

    async def _send_reports(self, buckets: abc.Set[Bucket]) -> None:
        """Send reports to the subscribers whose pools may have changed.

        The subscribers of the pools that cover any of the given buckets get a report.
        So do the other subscribers that have had a report, when their report changed,
        because the proposals of a pool can change the bounds and the allocated power
        of the pools that share components with it.

        Args:
            buckets: The buckets whose target power or bounds may have changed.
        """
        for component_ids, senders in self._subscriptions.items():
            covered = not buckets.isdisjoint(self._algorithm.buckets_of(component_ids))
            for priority, sender in senders.items():
                key = (component_ids, priority)
                report = self._algorithm.get_status(component_ids, priority)
                if not covered and self._sent_reports.get(key, report) == report:
                    continue
                await sender.send(report)
                self._sent_reports[key] = report

    async def _track_bounds(
        self,
        bucket: Bucket,
        bounds_receiver: Receiver[SystemBounds],
    ) -> None:
        """Track the power bounds of a bucket and update the algorithm.

        Args:
            bucket: The bucket whose bounds this task tracks.
            bounds_receiver: The receiver for power bounds.
        """
        # A tracker restarted after an error keeps the bounds the bucket had: the
        # bounds streams send only changes, so the latest bounds don't come again.
        last_bounds = self._algorithm.bounds_of(bucket)
        if last_bounds is None:
            try:
                async with asyncio.timeout(_FIRST_BOUNDS_TIMEOUT.total_seconds()):
                    last_bounds = await bounds_receiver.receive()
            except ReceiverStoppedError:
                return
            except TimeoutError:
                # The EV charger, PV and steam boiler bounds trackers send nothing
                # until one of their components is usable, which for EV chargers is
                # normal while no EV is plugged in.  Such a bucket counts as having no
                # bounds, so that the pools that share components with it don't wait
                # for it.  The battery pool sends bounds even with no usable battery,
                # so for batteries this means that no data came.
                self._log_no_first_bounds(bucket)
                last_bounds = SystemBounds(
                    timestamp=datetime.now(tz=timezone.utc),
                    inclusion_bounds=None,
                    exclusion_bounds=None,
                )
            self._update_bounds(bucket, last_bounds)
        async for bounds in bounds_receiver:
            if bounds.inclusion_bounds == last_bounds.inclusion_bounds:
                continue
            last_bounds = bounds
            self._update_bounds(bucket, bounds)

    def _log_no_first_bounds(self, bucket: Bucket) -> None:
        """Log that a bucket had no bounds before the first bounds timeout.

        Args:
            bucket: The bucket.
        """
        if issubclass(self._component_class, Battery):
            # The battery pool sends bounds without inclusion bounds when no battery
            # is usable.
            level, cause = logging.WARNING, "no data came for them"
        else:
            level, cause = logging.INFO, "none of them is usable"
        message = (
            "OverlappingPowerManagingActor: No bounds for component IDs %s after %s, "
            "maybe because %s.  They take no power until their bounds come"
        )
        args: list[object] = [sorted(bucket), _FIRST_BOUNDS_TIMEOUT, cause]
        if sharing := [
            sorted(pool)
            for pool in self._algorithm.pools_of(bucket)
            if len(self._algorithm.buckets_of(pool)) > 1
        ]:
            message += (
                ", and the proposals of the pools %s use the pools' other components"
            )
            args.append(sharing)
        _logger.log(level, message + ".", *args)

    def _update_bounds(self, bucket: Bucket, bounds: SystemBounds) -> None:
        """Update the bounds of a bucket, and wake the main loop to send the results.

        The main loop sends the target powers and reports once for all buckets whose
        bounds changed since it last did.

        Args:
            bucket: The bucket.
            bounds: Its new bounds.
        """
        self._algorithm.update_bounds(bucket, bounds)
        self._bounds_changed.add(bucket)
        self._bounds_event.set()

    async def _add_pool(self, component_ids: frozenset[ComponentId]) -> None:
        """Add a pool, track the bounds of any new buckets, and stop the split ones.

        Args:
            component_ids: The component IDs of the pool.
        """
        if not self._algorithm.add_pool(component_ids):
            return
        buckets = self._algorithm.buckets
        _logger.info(
            "OverlappingPowerManagingActor: Added pool %s, the buckets are now: %s",
            sorted(component_ids),
            sorted(sorted(bucket) for bucket in buckets),
        )
        split = set(self._bounds_trackers) - buckets
        for bucket in buckets - set(self._bounds_trackers):
            self._add_bounds_tracker(bucket)
        for bucket in split:
            tracker = self._bounds_trackers.pop(bucket)
            self._sent_power.pop(bucket, None)
            await cancel_and_await(tracker.task)
            # A user pool for the same components can share the bounds channel.
            tracker.receiver.close()
            try:
                await _data_pipeline._release_pool(  # pylint: disable=protected-access
                    tracker.pool
                )
            except Exception:  # pylint: disable=broad-except
                _logger.exception(
                    "OverlappingPowerManagingActor: Failed to stop tracking the bounds "
                    "of component IDs %s",
                    sorted(bucket),
                )

    def _add_bounds_tracker(self, bucket: Bucket) -> None:
        """Add a system bounds tracker for a bucket.

        Args:
            bucket: The bucket to track the bounds of.
        """
        pool: ComponentPool[Any, Any]
        if issubclass(self._component_class, Battery):
            pool = _data_pipeline.new_battery_pool(
                priority=-sys.maxsize - 1, component_ids=bucket
            )
        elif issubclass(self._component_class, EvCharger):
            pool = _data_pipeline.new_ev_charger_pool(
                priority=-sys.maxsize - 1, component_ids=bucket
            )
        elif issubclass(self._component_class, SolarInverter):
            pool = _data_pipeline.new_pv_pool(
                priority=-sys.maxsize - 1, component_ids=bucket
            )
        elif issubclass(self._component_class, SteamBoiler):
            pool = _data_pipeline.new_steam_boiler_pool(
                priority=-sys.maxsize - 1, component_ids=bucket
            )
        else:
            _logger.error(
                "OverlappingPowerManagingActor: Unsupported component class: %s",
                self._component_class.__name__,
            )
            assert_never(self._component_class)

        bounds_receiver = pool.system_power_bounds.new_receiver()
        # Start the bounds tracker, for ongoing updates.
        task = asyncio.create_task(
            run_forever(lambda: self._track_bounds(bucket, bounds_receiver))
        )
        self._bounds_trackers[bucket] = _BoundsTracker(task, pool, bounds_receiver)

    async def _send_updated_target_power(self, buckets: abc.Set[Bucket]) -> set[Bucket]:
        """Recalculate the target powers, and send the changed ones.

        Args:
            buckets: Buckets whose target power is sent even if it didn't change.

        Returns:
            The buckets whose target power was sent: those whose target changed, and
                those of the given buckets that have a target.
        """
        sent: set[Bucket] = set()
        for bucket, target_power in self._algorithm.calculate_targets().items():
            if bucket not in buckets and self._sent_power.get(bucket) == target_power:
                continue
            await self._power_distributing_requests_sender.send(
                _power_distributing.Request(
                    power=target_power,
                    component_ids=bucket,
                    adjust_power=True,
                )
            )
            self._sent_power[bucket] = target_power
            sent.add(bucket)
        return sent

    @override  # pylint: disable-next=too-many-branches
    async def _run(self) -> None:  # pylint: disable=too-many-locals
        """Run the power managing actor."""
        # The buckets whose last result was a partial failure.
        partial_failures: set[Bucket] = set()
        drop_old_proposals_timer = MonotonicTimer(
            timedelta(seconds=1.0), SkipMissedAndDrift()
        )
        async for selected in select(
            self._proposals_receiver,
            self._bounds_subscription_receiver,
            self._power_distributing_results_receiver,
            self._bounds_event,
            drop_old_proposals_timer,
        ):
            if selected_from(selected, self._proposals_receiver):
                proposal = selected.message
                await self._add_pool(proposal.component_ids)
                self._algorithm.update_proposal(proposal)

                # The proposal's buckets are sent even if their power doesn't change,
                # because requests would expire in the microgrid service otherwise,
                # until https://github.com/frequenz-floss/frequenz-sdk-python/issues/293
                # is implemented.
                buckets = set(self._algorithm.buckets_of(proposal.component_ids))
                sent = await self._send_updated_target_power(buckets)
                await self._send_reports(buckets | sent)

            elif selected_from(selected, self._bounds_subscription_receiver):
                sub = selected.message
                component_ids = sub.component_ids
                priority = sub.priority

                senders = self._subscriptions.setdefault(component_ids, {})
                if priority in senders:
                    continue
                sender = self._channel_registry.get_or_create(
                    _Report, sub.get_channel_name()
                ).new_sender()
                senders[priority] = sender
                await self._add_pool(component_ids)
                # A pool whose buckets all have bounds already gets no report from
                # the bounds trackers, so the new subscriber gets one now.
                if self._algorithm.has_had_bounds(component_ids):
                    report = self._algorithm.get_status(component_ids, priority)
                    await sender.send(report)
                    self._sent_reports[(component_ids, priority)] = report

            elif selected_from(selected, self._power_distributing_results_receiver):
                result = selected.message
                bucket = frozenset(result.request.component_ids)
                if not isinstance(result, _power_distributing.Success):
                    _logger.warning(
                        "OverlappingPowerManagingActor: PowerDistributing failed: %s",
                        result,
                    )
                if bucket not in self._algorithm.buckets:
                    # A result for a bucket that a new pool has split since.
                    continue
                resent: set[Bucket] = set()
                match result:
                    case _power_distributing.PartialFailure():
                        if bucket not in partial_failures:
                            partial_failures.add(bucket)
                            resent = await self._send_updated_target_power({bucket})
                    case _power_distributing.Success():
                        partial_failures.discard(bucket)
                    case (
                        _power_distributing.Error() | _power_distributing.OutOfBounds()
                    ):
                        # No power was set at all, so there is nothing to correct here.
                        # Only a successful request clears the partial failure state.
                        pass
                    case unexpected:
                        assert_never(unexpected)
                await self._send_reports({bucket} | resent)

            elif selected_from(selected, self._bounds_event):
                buckets, self._bounds_changed = self._bounds_changed, set()
                sent = await self._send_updated_target_power(buckets)
                await self._send_reports(buckets | sent)

            elif selected_from(selected, drop_old_proposals_timer):
                self._algorithm.drop_old_proposals(asyncio.get_event_loop().time())
