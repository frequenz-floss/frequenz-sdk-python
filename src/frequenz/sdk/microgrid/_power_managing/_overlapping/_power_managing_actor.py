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

from ...._internal._asyncio import run_forever
from ...._internal._channels import ChannelRegistry
from ....actor import Actor
from ....timeseries._base_types import Sample, SystemBounds
from ... import _data_pipeline, _power_distributing
from .._base_classes import (
    DefaultPower,
    PowerManagerAlgorithm,
    Proposal,
    ReportRequest,
    _Report,
)
from ._bucket_algorithm import BucketAlgorithm
from ._buckets import Bucket
from ._program import SolverError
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
    """The pool that the power manager created for the bucket's components."""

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
        # The pools and priorities whose last report couldn't be calculated.
        self._missing_reports: set[tuple[frozenset[ComponentId], int]] = set()
        # The power measured on each bucket, and the tasks that measure it.
        self._measured_powers: dict[Bucket, Power] = {}
        self._power_trackers: dict[Bucket, asyncio.Task[None]] = {}
        # The buckets whose bounds changed since the main loop last sent their target
        # powers and reports.  The event wakes it for them, and for the power measured on
        # buckets without usable components.
        self._buckets_with_new_bounds: set[Bucket] = set()
        self._bounds_event = Event(name="bounds_changed")

        assert algorithm is PowerManagerAlgorithm.SHIFTING_MATRYOSHKA
        self._algorithm: BucketAlgorithm = OverlappingShiftingMatryoshka(
            max_proposal_age=timedelta(seconds=60.0),
            default_power=default_power,
        )

        super().__init__()

    @override
    def cancel(self, msg: str | None = None) -> None:
        """Cancel the actor and the tasks that track bounds and powers.

        Args:
            msg: The message to be passed to the tasks being cancelled.
        """
        super().cancel(msg)
        for tracker in self._bounds_trackers.values():
            tracker.task.cancel(msg)
        self._bounds_trackers.clear()
        for bucket in list(self._power_trackers):
            self._stop_tracking_power(bucket)

    async def _send_reports(self, buckets: abc.Set[Bucket]) -> None:
        """Send the reports that may have changed.

        The subscribers of the pools that cover any of the given buckets get a report.
        Those of other pools get one if it's new or different, because a proposal can
        change the reports of all pools that share components with its pool.  Pools
        that wait for bounds get none.

        Args:
            buckets: The buckets whose target power or bounds may have changed.
        """
        for component_ids, senders in self._subscriptions.items():
            if not (own := self._algorithm.buckets_of(component_ids)):
                continue
            for priority, sender in senders.items():
                key = (component_ids, priority)
                try:
                    report = self._algorithm.get_status(component_ids, priority)
                except SolverError as error:
                    if key not in self._missing_reports:
                        self._missing_reports.add(key)
                        _logger.warning(
                            "OverlappingPowerManagingActor: No reports for component IDs "
                            "%s and priority %s until there is an answer: %s",
                            sorted(component_ids),
                            priority,
                            error,
                        )
                    continue
                self._missing_reports.discard(key)
                if buckets.isdisjoint(own) and self._sent_reports.get(key) == report:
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
        if self._algorithm.bounds_of(bucket) is None:
            try:
                async with asyncio.timeout(_FIRST_BOUNDS_TIMEOUT.total_seconds()):
                    bounds = await bounds_receiver.receive()
            except (TimeoutError, ReceiverStoppedError):
                # The battery pool sends bounds even with no usable battery, so no data
                # came.  New pools must not wait for that.
                _logger.warning(
                    "OverlappingPowerManagingActor: No bounds for component IDs %s after "
                    "%s.  Proposals can't use them until their bounds come.",
                    sorted(bucket),
                    _FIRST_BOUNDS_TIMEOUT,
                )
                bounds = SystemBounds(
                    timestamp=datetime.now(tz=timezone.utc),
                    inclusion_bounds=None,
                    exclusion_bounds=None,
                )
            self._handle_bounds(bucket, bounds)
        async for bounds in bounds_receiver:
            self._handle_bounds(bucket, bounds)

    def _handle_bounds(self, bucket: Bucket, bounds: SystemBounds) -> None:
        """Update the bounds of a bucket, and wake the main loop to send the results.

        The main loop sends the target powers and reports once for all buckets whose
        bounds changed since it last did.

        Args:
            bucket: The bucket.
            bounds: Its new bounds.
        """
        if self._algorithm.update_bounds(bucket, bounds):
            self._buckets_with_new_bounds.add(bucket)
            self._bounds_event.set()

    def _add_power_tracker(self, bucket: Bucket, pool: ComponentPool[Any, Any]) -> None:
        """Start to measure the power of a bucket.

        It is used only while no component of the bucket is usable, but it has to be
        known when that starts.

        Args:
            bucket: The bucket.
            pool: The pool for the bucket's components.
        """
        try:
            receiver = pool.power.new_receiver()
        except Exception:  # pylint: disable=broad-except
            _logger.exception(
                "OverlappingPowerManagingActor: Can't measure the power of component "
                "IDs %s, so it counts as 0 W while they are not usable.",
                sorted(bucket),
            )
            return
        self._power_trackers[bucket] = asyncio.create_task(
            self._track_power(bucket, receiver)
        )

    async def _track_power(
        self, bucket: Bucket, receiver: Receiver[Sample[Power]]
    ) -> None:
        """Track the power that is measured on a bucket.

        While no component of the bucket is usable, each value wakes the main loop,
        because the other buckets make up for it.

        Args:
            bucket: The bucket.
            receiver: The receiver for the bucket's power.
        """
        try:
            async for sample in receiver:
                # Without a value, the components probably still run as before.
                if sample.value is None:
                    continue
                self._measured_powers[bucket] = sample.value
                bounds = self._algorithm.bounds_of(bucket)
                if bounds is not None and bounds.inclusion_bounds is None:
                    self._bounds_event.set()
            _logger.warning(
                "OverlappingPowerManagingActor: The power of component IDs %s is not "
                "measured any more.  While they are not usable, the last value counts.",
                sorted(bucket),
            )
        finally:
            receiver.close()

    def _stop_tracking_power(self, bucket: Bucket) -> None:
        """Stop to measure the power of a bucket."""
        if task := self._power_trackers.pop(bucket, None):
            task.cancel()
        self._measured_powers.pop(bucket, None)

    async def _update_trackers(self) -> None:
        """Start a tracker for each bucket that needs bounds, and stop the others."""
        buckets = self._algorithm.buckets
        if buckets == self._bounds_trackers.keys():
            return
        _logger.info(
            "OverlappingPowerManagingActor: Tracking the bounds of the buckets %s",
            sorted(sorted(bucket) for bucket in buckets),
        )
        for bucket in buckets - self._bounds_trackers.keys():
            self._add_bounds_tracker(bucket)
        for bucket in self._bounds_trackers.keys() - buckets:
            tracker = self._bounds_trackers.pop(bucket)
            self._sent_power.pop(bucket, None)
            self._stop_tracking_power(bucket)
            # `cancel_and_await()` would swallow a cancellation of the actor here.
            tracker.task.cancel()
            await asyncio.wait([tracker.task])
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
        pool = _data_pipeline.new_battery_pool(
            priority=-sys.maxsize - 1, component_ids=bucket
        )
        bounds_receiver = pool.system_power_bounds.new_receiver()
        # Start the bounds tracker, for ongoing updates.
        task = asyncio.create_task(
            run_forever(lambda: self._track_bounds(bucket, bounds_receiver))
        )
        self._bounds_trackers[bucket] = _BoundsTracker(task, pool, bounds_receiver)
        self._add_power_tracker(bucket, pool)

    async def _send_updated_target_power(
        self, buckets: abc.Set[Bucket], *, repeat: bool = False
    ) -> None:
        """Recalculate the target powers, and send those that changed.

        Args:
            buckets: Buckets whose target power is sent even if it didn't change.
            repeat: Whether to send the last power again to those without a target.
        """
        await self._update_trackers()
        self._algorithm.update_measured_powers(self._measured_powers)
        targets = self._algorithm.calculate_targets()
        if repeat:
            targets = self._sent_power | targets
        for bucket, target_power in targets.items():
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
                self._algorithm.add_pool(proposal.component_ids)
                self._algorithm.update_proposal(proposal)

                # The proposal's buckets are sent even if their power doesn't change,
                # because requests would expire in the microgrid service otherwise,
                # until https://github.com/frequenz-floss/frequenz-sdk-python/issues/293
                # is implemented.
                buckets = set(self._algorithm.buckets_of(proposal.component_ids))
                await self._send_updated_target_power(buckets)
                await self._send_reports(buckets)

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
                self._algorithm.add_pool(component_ids)
                await self._send_updated_target_power(set())
                await self._send_reports(set())

            elif selected_from(selected, self._power_distributing_results_receiver):
                result = selected.message
                bucket = frozenset(result.request.component_ids)
                if not isinstance(result, _power_distributing.Success):
                    _logger.warning(
                        "OverlappingPowerManagingActor: PowerDistributing failed: %s",
                        result,
                    )
                if bucket not in self._algorithm.buckets:
                    # A new pool has split it since.  Its request can have been carried
                    # out after those for its parts, so these are sent again.
                    parts = {part for part in self._algorithm.buckets if part <= bucket}
                    await self._send_updated_target_power(parts, repeat=True)
                    continue
                match result:
                    case _power_distributing.PartialFailure():
                        if bucket not in partial_failures:
                            partial_failures.add(bucket)
                            await self._send_updated_target_power({bucket})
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
                await self._send_reports({bucket})

            elif selected_from(selected, self._bounds_event):
                buckets, self._buckets_with_new_bounds = (
                    self._buckets_with_new_bounds,
                    set(),
                )
                await self._send_updated_target_power(buckets)
                await self._send_reports(buckets)

            elif selected_from(selected, drop_old_proposals_timer):
                self._algorithm.drop_old_proposals(asyncio.get_event_loop().time())
