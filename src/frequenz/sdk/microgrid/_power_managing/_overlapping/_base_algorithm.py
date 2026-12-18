# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""The base class of the power manager algorithms for pools that share components."""

from __future__ import annotations

import abc
import dataclasses
import logging
import typing
from datetime import timedelta

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from .... import timeseries
from .._base_classes import DefaultPower, Proposal, _Report
from ._allocation import Bucket, partition, walk_order

if typing.TYPE_CHECKING:
    from ....timeseries._base_types import SystemBounds

_logger = logging.getLogger(__name__)

_StateT = typing.TypeVar("_StateT")
"""The state of an algorithm's walk over the proposals."""

_ReportKey = tuple[frozenset[ComponentId], int]
"""The component IDs of a pool, and the priority of a report for it."""

_ReportBounds = tuple[timeseries.Bounds[Power] | None, timeseries.Bounds[Power] | None]
"""The inclusion and exclusion bounds of a report."""


class ProposalKey(typing.NamedTuple):
    """Identifies a proposal by its component IDs, priority and source ID.

    Proposals compare equal by priority and source ID only, so that an actor has only
    one proposal for its pool.  Results for proposals of several pools are keyed by
    this instead.
    """

    component_ids: frozenset[ComponentId]
    """The component IDs of the proposal's pool."""

    priority: int
    """The priority of the proposal."""

    source_id: str
    """The ID of the actor that sent the proposal."""


def proposal_key(proposal: Proposal) -> ProposalKey:
    """Return the key of a proposal.

    Args:
        proposal: The proposal.

    Returns:
        Its component IDs, priority and source ID.
    """
    return ProposalKey(proposal.component_ids, proposal.priority, proposal.source_id)


@dataclasses.dataclass(frozen=True, kw_only=True)
class _Allocation:
    """The result of allocating the proposals to the buckets."""

    targets: dict[Bucket, Power]
    """The target power of each bucket that has proposals."""

    allocated: dict[ProposalKey, Power]
    """The power set for each proposal with a power."""


class BucketAlgorithm(  # pylint: disable=too-many-instance-attributes
    abc.ABC, typing.Generic[_StateT]
):
    """The base class for power manager algorithms for pools that share components.

    The algorithm keeps the proposals for each pool, the buckets that the pools' component
    sets are split into, and the system bounds of each bucket.  Each bucket gets its own
    target power.

    The algorithms walk the proposals: they go through the proposals from the highest
    priority down, and narrow the bounds left for the proposals below, or place each
    proposal's power, one after the other.  The state of the walk before each priority
    gives the bounds reported to that priority.  The walk is kept until the pools, the
    system bounds or the proposals change.
    """

    def __init__(
        self, max_proposal_age: timedelta, default_power: DefaultPower
    ) -> None:
        """Create a new instance of the algorithm.

        Args:
            max_proposal_age: How long a proposal is kept without being updated.
            default_power: The default power of the components.
        """
        self._max_proposal_age_sec = max_proposal_age.total_seconds()
        self._default_power = default_power
        self._proposals: dict[frozenset[ComponentId], set[Proposal]] = {}
        self._pool_buckets: dict[frozenset[ComponentId], tuple[Bucket, ...]] = {}
        self._buckets: frozenset[Bucket] = frozenset()
        self._bounds: dict[Bucket, SystemBounds] = {}
        self._target_power: dict[Bucket, Power] = {}
        # Buckets whose last proposal was withdrawn before they had bounds.  They get
        # the default power once their bounds come.
        self._default_pending: set[Bucket] = set()
        self._allocated: dict[ProposalKey, Power] = {}
        # Results that only change when the pools, bounds or proposals change, cleared
        # by `_clear_caches()`.
        self._waiting_buckets_cache: set[Bucket] | None = None
        self._walked: tuple[list[Proposal], dict[int, _StateT]] | None = None
        self._allocation: _Allocation | None = None
        # The inclusion and exclusion bounds reported for each pool and priority since
        # `_clear_caches()`, and those last reported while the pool didn't wait, which
        # the reports of waiting pools keep.
        self._fresh_report_bounds: dict[_ReportKey, _ReportBounds] = {}
        self._last_report_bounds: dict[_ReportKey, _ReportBounds] = {}

    @property
    def buckets(self) -> frozenset[Bucket]:
        """The buckets that the known pools are split into."""
        return self._buckets

    def buckets_of(self, component_ids: frozenset[ComponentId]) -> tuple[Bucket, ...]:
        """Return the buckets of a pool.

        Args:
            component_ids: The component IDs of the pool.

        Returns:
            The buckets of the pool, or nothing if the pool is not known.
        """
        return self._pool_buckets.get(component_ids, ())

    def bounds_of(self, bucket: Bucket) -> SystemBounds | None:
        """Return the system bounds of a bucket.

        Args:
            bucket: The bucket.

        Returns:
            The last system bounds of the bucket, or `None` if it has had none since it
                was added.
        """
        return self._bounds.get(bucket)

    def pools_of(self, bucket: Bucket) -> list[frozenset[ComponentId]]:
        """Return the pools that a bucket belongs to.

        Args:
            bucket: The bucket.

        Returns:
            The component IDs of the known pools that the bucket is part of.
        """
        return [
            pool for pool, buckets in self._pool_buckets.items() if bucket in buckets
        ]

    def add_pool(self, component_ids: frozenset[ComponentId]) -> bool:
        """Add a pool, splitting any bucket that it covers only in part.

        Args:
            component_ids: The component IDs of the pool.

        Returns:
            Whether the pool is new, so the buckets may have changed.
        """
        if component_ids in self._pool_buckets:
            return False
        self._pool_buckets = partition([*self._pool_buckets, component_ids])
        self._buckets = buckets = frozenset(
            bucket for pool in self._pool_buckets.values() for bucket in pool
        )
        self._clear_caches()
        for bucket in [bucket for bucket in self._bounds if bucket not in buckets]:
            del self._bounds[bucket]
        for old in [bucket for bucket in self._target_power if bucket not in buckets]:
            # The components keep the last power sent for the split bucket until its
            # parts get their own, so each part reports its share of it meanwhile.
            target = self._target_power.pop(old)
            for bucket in buckets:
                if bucket <= old:
                    self._target_power[bucket] = target * (len(bucket) / len(old))
        for old in [b for b in self._default_pending if b not in buckets]:
            self._default_pending.remove(old)
            self._default_pending.update(bucket for bucket in buckets if bucket <= old)
        return True

    def update_bounds(self, bucket: Bucket, bounds: SystemBounds) -> None:
        """Update the system bounds of a bucket.

        Proposals for a pool are used only once all of its buckets have had bounds.
        Bounds that are not available count too: such a bucket takes no power, and the
        proposals use the pool's other buckets.

        Args:
            bucket: The bucket.
            bounds: Its system bounds.
        """
        if bucket not in self.buckets:
            return
        self._bounds[bucket] = bounds
        self._clear_caches()

    def update_proposal(self, proposal: Proposal) -> None:
        """Add or replace a proposal, or withdraw it if it sets neither power nor bounds.

        A proposal that only renews the creation time of the one it replaces keeps the
        results found so far.

        Args:
            proposal: The proposal, for a pool that was added with `add_pool()`.

        Raises:
            ValueError: If the proposal's pool was not added.
        """
        component_ids = proposal.component_ids
        if component_ids not in self._pool_buckets:
            raise ValueError(f"Unknown pool: {sorted(component_ids)}")
        proposals = self._proposals.setdefault(component_ids, set())
        if not any(
            stored == proposal
            and stored.preferred_power == proposal.preferred_power
            and stored.bounds == proposal.bounds
            for stored in proposals
        ):
            self._clear_caches()
        proposals.discard(proposal)
        if proposal.preferred_power is None:
            # It gets no allocated power any more, even while its pool waits and the
            # pool's buckets keep their last target power.
            self._allocated.pop(proposal_key(proposal), None)
        if (
            proposal.preferred_power is not None
            or proposal.bounds.lower is not None
            or proposal.bounds.upper is not None
        ):
            proposals.add(proposal)
            if missing := self._buckets_without_bounds(component_ids):
                _logger.warning(
                    "OverlappingPowerManagingActor: The proposal of %s for component "
                    "IDs %s waits for the first bounds of the buckets %s, and is used "
                    "once they come.",
                    proposal.source_id,
                    sorted(component_ids),
                    missing,
                )
        if not proposals:
            del self._proposals[component_ids]

    def drop_old_proposals(self, loop_time: float) -> None:
        """Drop proposals that have not been updated for longer than the maximum age.

        As with the default power manager, a bucket whose last proposal expired loses
        its target power without getting the default power: the components keep the
        last power that was set, and the reports leave it out of the target power.

        Args:
            loop_time: The current loop time.
        """
        expired = [
            proposal
            for proposals in self._proposals.values()
            for proposal in proposals
            if loop_time - proposal.creation_time > self._max_proposal_age_sec
        ]
        if not expired:
            return
        covered = self._covered(
            proposal for proposals in self._proposals.values() for proposal in proposals
        )
        for proposal in expired:
            proposals = self._proposals[proposal.component_ids]
            proposals.remove(proposal)
            self._allocated.pop(proposal_key(proposal), None)
            if not proposals:
                del self._proposals[proposal.component_ids]
        self._clear_caches()
        covered -= self._covered(
            proposal for proposals in self._proposals.values() for proposal in proposals
        )
        for bucket in covered:
            self._target_power.pop(bucket, None)

    def calculate_targets(self) -> dict[Bucket, Power]:
        """Calculate the target power of the buckets.

        Returns:
            The power to set for each bucket that has proposals, and the default power
                for each bucket whose last proposal was just withdrawn.  A bucket
                withdrawn before it had bounds gets the default power once its bounds
                come, if they have inclusion bounds.  Buckets that have never had a
                proposal, buckets whose last proposal expired, and buckets of pools
                whose proposals wait for bounds are left out: the last two keep the
                last power that was set.
        """
        if self._allocation is None:
            self._allocation = self._allocate()
        allocation = self._allocation
        targets: dict[Bucket, Power] = {}
        for bucket in sorted(self.buckets - self._waiting_buckets(), key=min):
            target = allocation.targets.get(bucket)
            if target is not None:
                self._default_pending.discard(bucket)
                self._target_power[bucket] = target
                targets[bucket] = target
                continue
            # A bucket whose last proposal expired has no target power any more, so it
            # gets no default power here.
            withdrawn = self._target_power.pop(bucket, None) is not None
            if withdrawn and bucket not in self._bounds:
                self._default_pending.add(bucket)
            elif withdrawn or (
                bucket in self._default_pending and bucket in self._bounds
            ):
                self._default_pending.discard(bucket)
                # The bucket's last proposal was withdrawn, so it gets the default power
                # once, to reset it immediately.
                bounds = self._bounds[bucket]
                if (inclusion := bounds.inclusion_bounds) is not None:
                    targets[bucket] = self._default_power.for_bounds(
                        inclusion.lower, inclusion.upper
                    )
        self._allocated = {
            **{
                key: power
                for key, power in self._allocated.items()
                if self._waits(key.component_ids)
            },
            **allocation.allocated,
        }
        return targets

    def get_status(
        self, component_ids: frozenset[ComponentId], priority: int
    ) -> _Report:
        """Get the status of a pool, for the given priority.

        Args:
            component_ids: The component IDs of the pool.
            priority: The priority of the actor for which the status is requested.

        Returns:
            The target power of the pool's buckets, the total power set for the
                pool's proposals with the priority, and the bounds available to the
                actor.  Between calculations, the target and allocated powers are those
                of the last calculation.  While the pool waits for the bounds of new
                buckets, or shares a bucket with a pool whose proposals wait, the
                bounds are those of the last report for the pool and priority.  If
                there was none, there are no inclusion bounds, and the exclusion bounds
                are the current ones.
        """
        key = (component_ids, priority)
        buckets = self.buckets_of(component_ids)
        if (bounds := self._fresh_report_bounds.get(key)) is None:
            if self._waits(component_ids):
                # While the pool waits, bounds found now would count the buckets
                # without bounds yet as 0 W to 0 W, and leave out the proposals that
                # wait, so the last ones are kept.  Without a last report, there are
                # no inclusion bounds to give yet, as for a single pool before its
                # first bounds.
                bounds = self._last_report_bounds.get(key)
                if bounds is None:
                    bounds = (None, self._total_exclusion_bounds(buckets))
            else:
                bounds = (
                    self._available_bounds(buckets, priority),
                    self._total_exclusion_bounds(buckets),
                )
                self._fresh_report_bounds[key] = self._last_report_bounds[key] = bounds
        inclusion, exclusion = bounds
        targets = [self._target_power[b] for b in buckets if b in self._target_power]
        allocated = [
            power
            for proposal, power in self._allocated.items()
            if proposal.component_ids == component_ids and proposal.priority == priority
        ]
        return _Report(
            target_power=sum(targets, Power.zero()) if targets else None,
            allocated_power=sum(allocated, Power.zero()) if allocated else None,
            _inclusion_bounds=inclusion,
            _exclusion_bounds=exclusion,
        )

    def has_had_bounds(self, component_ids: frozenset[ComponentId]) -> bool:
        """Return whether all buckets of a pool have had system bounds.

        Args:
            component_ids: The component IDs of the pool.

        Returns:
            Whether the pool has buckets, and all of them have had system bounds.
        """
        buckets = self.buckets_of(component_ids)
        return bool(buckets) and all(bucket in self._bounds for bucket in buckets)

    def _clear_caches(self) -> None:
        """Forget the results that depend on the pools, bounds or proposals."""
        self._waiting_buckets_cache = None
        self._walked = None
        self._allocation = None
        self._fresh_report_bounds.clear()

    def _covered(self, proposals: typing.Iterable[Proposal]) -> set[Bucket]:
        """Return the buckets of the pools of the given proposals.

        Args:
            proposals: The proposals.

        Returns:
            The buckets that the proposals cover.
        """
        return {
            bucket
            for proposal in proposals
            for bucket in self.buckets_of(proposal.component_ids)
        }

    def _waits(self, component_ids: frozenset[ComponentId]) -> bool:
        """Return whether a pool waits for the bounds of new buckets.

        A pool waits until all of its buckets have had bounds.  A pool that shares a
        bucket with a waiting pool that has proposals waits with it, even if it has no
        proposals of its own.

        Args:
            component_ids: The component IDs of the pool.

        Returns:
            Whether some of the pool's buckets haven't had bounds, or it has one of
                `_waiting_buckets()`.
        """
        if not self.has_had_bounds(component_ids):
            return True
        return not self._waiting_buckets().isdisjoint(self.buckets_of(component_ids))

    def _waiting_buckets(self) -> set[Bucket]:
        """Return the buckets of the pools whose proposals wait for bounds.

        A pool with proposals waits until all of its buckets have had bounds.  The
        pools with proposals that share buckets with a waiting pool wait with it, so
        that their buckets keep their last target power instead of being reset or
        taken over meanwhile.

        Returns:
            The buckets of the pools with proposals whose buckets haven't all had
                bounds, and of the pools with proposals linked to them.
        """
        if self._waiting_buckets_cache is None:
            self._waiting_buckets_cache = self._linked_buckets(
                (
                    bucket
                    for pool in self._proposals
                    if not self.has_had_bounds(pool)
                    for bucket in self.buckets_of(pool)
                ),
                self._proposals,
            )
        return self._waiting_buckets_cache

    def _buckets_without_bounds(
        self, component_ids: frozenset[ComponentId]
    ) -> list[list[ComponentId]]:
        """Return the buckets without bounds yet that a pool's proposals wait for.

        Args:
            component_ids: The component IDs of a pool with proposals.

        Returns:
            The component IDs of each bucket without bounds, of the pool or of the
                pools whose proposals wait with it, ordered by their smallest ID.
        """
        if not self._waits(component_ids):
            return []
        linked = self._linked_buckets(self.buckets_of(component_ids), self._proposals)
        return [
            sorted(bucket)
            for bucket in sorted(linked, key=min)
            if bucket not in self._bounds
        ]

    def _linked_buckets(
        self,
        buckets: typing.Iterable[Bucket],
        pools: typing.Iterable[frozenset[ComponentId]],
    ) -> set[Bucket]:
        """Return some buckets, and the buckets of the pools linked to them.

        A pool is linked to the buckets when it has one of them, or shares a bucket
        with a pool that is linked to them, through any number of pools.

        Args:
            buckets: The buckets to start from.
            pools: The component IDs of the pools to look through.

        Returns:
            The given buckets, and the buckets of the given pools linked to them.
        """
        linked = set(buckets)
        rest = set(pools)
        while joined := {
            pool for pool in rest if not linked.isdisjoint(self.buckets_of(pool))
        }:
            rest -= joined
            linked.update(bucket for pool in joined for bucket in self.buckets_of(pool))
        return linked

    def _ready_proposals(self) -> list[Proposal]:
        """Return the proposals that can be used, in walk order.

        Returns:
            The proposals of the pools that don't wait for bounds, from the highest
                priority down, as ordered by `walk_order()`.
        """
        return walk_order(
            proposal
            for component_ids, proposals in self._proposals.items()
            if not self._waits(component_ids)
            for proposal in proposals
        )

    def _walk_stops(self) -> tuple[list[Proposal], dict[int, _StateT]]:
        """Return the proposals in walk order, and the state of the walk before each.

        The walk is kept until the pools, the system bounds or the proposals change.

        Returns:
            The proposals that can be used, from the highest priority down, and the
                state of the walk before the first proposal of each priority, and at
                its end, by the index of the proposal.
        """
        if self._walked is None:
            proposals = self._ready_proposals()
            self._walked = (proposals, self._walk(proposals))
        return self._walked

    def _state_before(self, priority: int) -> _StateT:
        """Return the state of the walk before the proposals with a priority.

        Args:
            priority: The priority.

        Returns:
            The state of the walk before the first proposal with this priority or
                lower, or at its end if there is none.
        """
        proposals, stops = self._walk_stops()
        return stops[self._first_at_or_below(proposals, priority)]

    @staticmethod
    def _first_at_or_below(proposals: list[Proposal], priority: int) -> int:
        """Return the index of the first proposal with the given priority or lower.

        Args:
            proposals: The proposals, in walk order.
            priority: The priority.

        Returns:
            The index of the first proposal with this priority or lower, or the number
                of proposals if there is none.
        """
        return next(
            (
                index
                for index, proposal in enumerate(proposals)
                if proposal.priority <= priority
            ),
            len(proposals),
        )

    def _buckets_sharing_a_pool(
        self, proposals: typing.Iterable[Proposal]
    ) -> set[Bucket]:
        """Return the buckets of the pools of some proposals that have several buckets.

        Args:
            proposals: The proposals.

        Returns:
            The buckets that share a pool with other buckets.
        """
        return {
            bucket
            for proposal in proposals
            if len(buckets := self.buckets_of(proposal.component_ids)) > 1
            for bucket in buckets
        }

    def _inclusion_range(self, bucket: Bucket) -> tuple[float, float]:
        """Return the inclusion bounds of a bucket in watts.

        Args:
            bucket: The bucket.

        Returns:
            The inclusion bounds, or 0 W to 0 W if there are none, so that the target
                power is forced to zero.
        """
        bounds = self._bounds.get(bucket)
        if bounds is None or bounds.inclusion_bounds is None:
            return 0.0, 0.0
        return (
            bounds.inclusion_bounds.lower.as_watts(),
            bounds.inclusion_bounds.upper.as_watts(),
        )

    def _exclusion_bounds(self, bucket: Bucket) -> timeseries.Bounds[Power] | None:
        """Return the exclusion bounds of a bucket.

        Args:
            bucket: The bucket.

        Returns:
            The exclusion bounds, or `None` if there are none or they are empty.
        """
        bounds = self._bounds.get(bucket)
        if bounds is None or bounds.exclusion_bounds is None:
            return None
        exclusion = bounds.exclusion_bounds
        if exclusion.lower == Power.zero() and exclusion.upper == Power.zero():
            return None
        return exclusion

    def _exclusion_range(self, bucket: Bucket) -> tuple[float, float] | None:
        """Return the exclusion bounds of a bucket in watts.

        Args:
            bucket: The bucket.

        Returns:
            The exclusion bounds, or `None` if there are none or they are empty.
        """
        exclusion = self._exclusion_bounds(bucket)
        if exclusion is None:
            return None
        return exclusion.lower.as_watts(), exclusion.upper.as_watts()

    def _total_exclusion_bounds(
        self, buckets: typing.Iterable[Bucket]
    ) -> timeseries.Bounds[Power] | None:
        """Return the sum of the exclusion bounds of several buckets.

        Args:
            buckets: The buckets.

        Returns:
            The sum of the exclusion bounds of the buckets that have them, or `None` if
                none has them.
        """
        exclusions = [
            bounds.exclusion_bounds
            for bucket in buckets
            if (bounds := self._bounds.get(bucket)) is not None
            and bounds.exclusion_bounds is not None
        ]
        if not exclusions:
            return None
        return timeseries.Bounds(
            lower=sum((bounds.lower for bounds in exclusions), Power.zero()),
            upper=sum((bounds.upper for bounds in exclusions), Power.zero()),
        )

    @abc.abstractmethod
    def _walk(self, proposals: list[Proposal]) -> dict[int, _StateT]:
        """Walk the proposals from the highest priority down.

        Args:
            proposals: The proposals that can be used, in walk order.

        Returns:
            The state of the walk before the first proposal of each priority, and at
                its end, by the index of the proposal.
        """

    @abc.abstractmethod
    def _allocate(self) -> _Allocation:
        """Allocate the proposals to the buckets.

        Returns:
            The target power of the buckets with proposals, and the power set for each
                proposal.
        """

    @abc.abstractmethod
    def _available_bounds(
        self, buckets: tuple[Bucket, ...], priority: int
    ) -> timeseries.Bounds[Power] | None:
        """Return the bounds available to an actor for a pool's buckets.

        Args:
            buckets: The buckets of the pool.
            priority: The priority of the actor.

        Returns:
            The bounds the actor can propose within, or `None` if there are none.
        """
