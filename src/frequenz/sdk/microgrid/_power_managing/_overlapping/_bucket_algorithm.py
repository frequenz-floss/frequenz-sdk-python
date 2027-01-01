# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""The base class of the power manager algorithms for pools that share components."""

from __future__ import annotations

import abc
import dataclasses
import itertools
import logging
import math
import typing
from datetime import timedelta

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from .... import timeseries
from .._base_classes import DefaultPower, Proposal, _Report
from ._buckets import Bucket, linked_buckets, partition
from ._program import (
    EPSILON,
    Program,
    SolverError,
    Variable,
    allowed_ranges,
    nearest_in_ranges,
)

if typing.TYPE_CHECKING:
    from ....timeseries._base_types import SystemBounds

_logger = logging.getLogger(__name__)


def bounds_range(proposal: Proposal) -> tuple[float, float]:
    """Return the bounds of a proposal in watts, infinite where it sets none."""
    lower, upper = proposal.bounds.lower, proposal.bounds.upper
    return (
        -math.inf if lower is None else lower.as_watts(),
        math.inf if upper is None else upper.as_watts(),
    )


def bounds_name(proposal: Proposal) -> str:
    """Return what to call the bounds of a proposal in a log message."""
    return (
        f"The bounds of {proposal.source_id} for component IDs "
        f"{sorted(proposal.component_ids)}"
    )


_AllocatedPowers = dict[frozenset[ComponentId], dict[Proposal, Power]]
"""How much power each proposal gets, by the component IDs of its pool.

Proposals without a power, and those that are not used, are left out.  Those for pools
without any usable component have 0 W.
"""


@dataclasses.dataclass(frozen=True, kw_only=True)
class _Allocation:
    """The powers that the proposals for linked pools lead to."""

    targets: dict[Bucket, Power]
    """The target power of each bucket that has proposals.

    For one without usable components, it is the power measured on it instead.
    """

    allocated_powers: _AllocatedPowers

    warnings: list[str]
    """What to log about proposals that are not used, or not fully."""


@dataclasses.dataclass
class _LinkedPools:
    """Pools that have proposals, and are linked by the buckets they share.

    Two pools that share no bucket are linked too when other pools link them.  A pool
    that shares no bucket with others has an instance of its own.
    """

    buckets: frozenset[Bucket]
    """The buckets of the pools."""

    proposals: list[Proposal]
    """The proposals for the pools, from the highest priority down.

    Those for pools without any usable component are left out.

    Proposals with the same priority are ordered by their source ID and then by their
    component IDs, both from the highest down, so that the order doesn't depend on when
    they were sent.
    """

    placed: list[typing.Any] | None = None
    """The result of placing the proposals, kept so that it's computed only once."""

    error: str | None = None
    """Why the proposals couldn't be placed, so that reports don't try it again."""

    allocation: _Allocation | None = None
    """The powers of the linked pools, once they are calculated."""


class BucketAlgorithm(abc.ABC):  # pylint: disable=too-many-instance-attributes
    """The base class for power manager algorithms for pools that share components.

    The algorithm keeps the proposals for each pool, the buckets that the pools are
    split into, and the system bounds of each bucket.  Each bucket gets its own target
    power.

    A new pool is used once the buckets of all pools have bounds.  Until then, the pools
    that were there before keep their buckets.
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
        # The buckets of the pools in use, and those of all pools.  They are the same
        # unless a new pool waits for the bounds of its buckets.
        self._pool_buckets: dict[frozenset[ComponentId], tuple[Bucket, ...]] = {}
        self._next_pool_buckets = self._pool_buckets
        self._bounds: dict[Bucket, SystemBounds] = {}
        # The power of buckets without a usable component, which can't be controlled.
        self._measured_powers: dict[Bucket, Power] = {}
        self._target_power: dict[Bucket, Power] = {}
        self._allocated_powers: _AllocatedPowers = {}
        # The warnings of each set of linked pools in the last calculation, and those
        # that had no answer in it, by the buckets of the pools.
        self._last_warnings: dict[frozenset[Bucket], list[str]] = {}
        self._unsolved: set[frozenset[Bucket]] = set()
        # Results that only change when the pools, bounds or proposals change, cleared
        # by `_clear_caches()`.  The report bounds are by pool and priority.
        self._linked_pools_cache: list[_LinkedPools] | None = None
        self._report_bounds: dict[
            tuple[frozenset[ComponentId], int], timeseries.Bounds[Power] | None
        ] = {}

    @property
    def buckets(self) -> set[Bucket]:
        """The buckets that need bounds: those in use, and those of new pools."""
        return {
            bucket
            for pools in (self._pool_buckets, self._next_pool_buckets)
            for buckets in pools.values()
            for bucket in buckets
        }

    def buckets_of(self, component_ids: frozenset[ComponentId]) -> tuple[Bucket, ...]:
        """Return the buckets of a pool.

        Args:
            component_ids: The component IDs of the pool.

        Returns:
            The buckets of the pool, or nothing if the pool is not in use.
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

    def add_pool(self, component_ids: frozenset[ComponentId]) -> None:
        """Add a pool, which is used once every bucket of every pool has bounds.

        Args:
            component_ids: The component IDs of the pool.
        """
        if component_ids not in self._next_pool_buckets:
            self._next_pool_buckets = partition(
                [*self._next_pool_buckets, component_ids]
            )
            self._use_new_pools()

    def update_bounds(self, bucket: Bucket, bounds: SystemBounds) -> bool:
        """Update the system bounds of a bucket, and return whether they changed.

        Bounds without inclusion bounds count too: such a bucket gets 0 W if it has
        proposals, and these use their pools' other buckets.  Inclusion bounds that are
        not finite, or whose lower bound is above the upper one, count as none.  So do
        exclusion bounds with a value that is not a number.

        Args:
            bucket: The bucket.
            bounds: Its system bounds.

        Returns:
            Whether the bucket needs bounds, and these differ from its last ones.
        """
        if bucket not in self.buckets:
            return False
        inclusion, exclusion = bounds.inclusion_bounds, bounds.exclusion_bounds
        original = bounds
        valid = inclusion is None or (
            -math.inf
            < inclusion.lower.as_watts()
            <= inclusion.upper.as_watts()
            < math.inf
        )
        if not valid:
            bounds = dataclasses.replace(
                bounds, inclusion_bounds=None, exclusion_bounds=None
            )
        if exclusion and (exclusion.lower.isnan() or exclusion.upper.isnan()):
            bounds = dataclasses.replace(bounds, exclusion_bounds=None)
        if self._bounds.get(bucket) == bounds:
            return False
        if bounds is not original:
            _logger.warning(
                "OverlappingPowerManagingActor: The bounds of component IDs %s have "
                "invalid values, which count as missing: %s",
                sorted(bucket),
                original,
            )
        was_usable = bucket not in self._bounds or self._is_usable(bucket)
        self._bounds[bucket] = bounds
        if not was_usable and self._is_usable(bucket) and bucket in self._target_power:
            # Until now it was the measured power, but 0 W is the last power sent.
            self._target_power[bucket] = Power.zero()
        self._clear_caches()
        self._use_new_pools()
        return True

    def update_measured_powers(self, powers: typing.Mapping[Bucket, Power]) -> None:
        """Set the power that is measured on buckets without a usable component.

        Such a component can keep running, for example at its last power.  Its power
        counts in the totals and bounds of the pools, so that the other buckets make up
        for it.

        Args:
            powers: The measured power of each bucket where it is known.  Buckets with
                usable components, and values that are not finite, are ignored.
        """
        # Changes below 1 mW keep the results found so far.
        measured = {
            bucket: Power.from_watts(round(power.as_watts(), 3))
            for bucket, power in powers.items()
            if bucket in self._bounds
            and not self._is_usable(bucket)
            and math.isfinite(power.as_watts())
        }
        if measured != self._measured_powers:
            self._measured_powers = measured
            self._clear_caches()

    def _is_usable(self, bucket: Bucket) -> bool:
        """Return whether a bucket has inclusion bounds, so that it can be controlled."""
        return self._bounds[bucket].inclusion_bounds is not None

    def _use_new_pools(self) -> None:
        """Start to use the new pools, if all buckets of all pools have bounds."""
        new = {bucket for pool in self._next_pool_buckets.values() for bucket in pool}
        if self._pool_buckets is self._next_pool_buckets or not new <= set(
            self._bounds
        ):
            return
        _logger.info(
            "OverlappingPowerManagingActor: Now using the pools with component IDs %s.",
            sorted(map(sorted, self._next_pool_buckets.keys() - self._pool_buckets)),
        )
        self._pool_buckets = self._next_pool_buckets
        self._clear_caches()
        # The components keep the last power sent for a split bucket until its parts get
        # their own.  Until then, each part counts as having its share of it.  For a
        # bucket without usable components, that was 0 W.
        self._target_power = {
            bucket: (
                power * (len(bucket) / len(old))
                if bucket == old or self._is_usable(old)
                else Power.zero()
            )
            for old, power in self._target_power.items()
            for bucket in new
            if bucket <= old
        }
        self._bounds = {bucket: self._bounds[bucket] for bucket in new}

    def update_proposal(self, proposal: Proposal) -> None:
        """Add or replace a proposal, or withdraw it if it has no power and no bounds.

        A proposal that only renews the creation time of the one it replaces keeps the
        results found so far.  One with a power or a bound that is not a number is
        ignored.

        Args:
            proposal: The proposal, for a pool that was added with `add_pool()`.

        Raises:
            ValueError: If the proposal's pool was not added.
        """
        component_ids = proposal.component_ids
        if component_ids not in self._next_pool_buckets:
            raise ValueError(f"Unknown pool: {sorted(component_ids)}")
        power, bounds = proposal.preferred_power, proposal.bounds
        values = [v for v in (power, bounds.lower, bounds.upper) if v is not None]
        if any(value.isnan() for value in values):
            _logger.warning(
                "OverlappingPowerManagingActor: Ignored a proposal of %s for component "
                "IDs %s, because it has a value that is not a number.",
                proposal.source_id,
                sorted(component_ids),
            )
            return
        proposals = self._proposals.setdefault(component_ids, set())
        if not any(
            stored == proposal
            and stored.preferred_power == power
            and stored.bounds == bounds
            for stored in proposals
        ):
            self._clear_caches()
        proposals.discard(proposal)
        if values:
            proposals.add(proposal)
        if not proposals:
            del self._proposals[component_ids]

    def drop_old_proposals(self, loop_time: float) -> None:
        """Drop proposals that have not been updated for longer than the maximum age.

        As with the default power manager, a bucket whose last proposal expired loses
        its target power without getting the default power: the components keep the
        last power that was set, until it expires in the microgrid service.  The next
        reports leave it out of the target power.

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
        covered = self._buckets_of_pools(self._proposals)
        for proposal in expired:
            proposals = self._proposals[proposal.component_ids]
            proposals.remove(proposal)
            self._allocated_powers.get(proposal.component_ids, {}).pop(proposal, None)
            if not proposals:
                del self._proposals[proposal.component_ids]
        self._clear_caches()
        for bucket in covered - self._buckets_of_pools(self._proposals):
            self._target_power.pop(bucket, None)

    def calculate_targets(self) -> dict[Bucket, Power]:
        """Calculate the target power of the buckets.

        When there is no answer for some linked pools, their buckets keep their last
        target powers, if they have any, and the next call tries again.

        Returns:
            The power to set for each bucket that has proposals.  A bucket whose last
                proposal was withdrawn gets the default power once.  While it has no
                inclusion bounds, it gets 0 W first, unless its last power in the
                reports was 0 W already, and the default power when it has them.  Other
                buckets are left out: those that have never had a proposal, and those
                whose last one expired.  A bucket without usable components gets 0 W,
                whatever is measured on it.
        """
        targets, self._allocated_powers = self._allocate_all()
        last, self._target_power = self._target_power, dict(targets)
        # The power that is measured on these counts in the reports, but isn't set.
        targets.update(
            {b: Power.zero() for b in targets if not self._is_usable(b)},
        )
        for bucket in sorted(last.keys() - targets.keys(), key=min):
            if (bounds := self._bounds[bucket].inclusion_bounds) is None:
                # It gets the default power once a component is usable again.
                self._target_power[bucket] = Power.zero()
                if last[bucket] != Power.zero():
                    targets[bucket] = Power.zero()
            else:
                targets[bucket] = self._default_power.for_bounds(
                    bounds.lower, bounds.upper
                )
        return targets

    def _allocate_all(self) -> tuple[dict[Bucket, Power], _AllocatedPowers]:
        """Return the target and allocated powers of all linked pools.

        Only linked pools whose powers aren't known yet are calculated.
        """
        targets: dict[Bucket, Power] = {}
        allocated: _AllocatedPowers = {}
        warnings: dict[frozenset[Bucket], list[str]] = {}
        unsolved: set[frozenset[Bucket]] = set()
        for linked_pools in self._linked_pools():
            if linked_pools.allocation is None:
                linked_pools.error = None
                try:
                    linked_pools.allocation = (
                        self._allocate_linked_pools(linked_pools)
                        if linked_pools.proposals
                        else self._measured_allocation(linked_pools)
                    )
                except SolverError as error:
                    unsolved.add(linked_pools.buckets)
                    self._log_unsolved(linked_pools, error)
            found = linked_pools.allocation or self._last_allocation(linked_pools)
            targets.update(found.targets)
            allocated.update(found.allocated_powers)
            warnings[linked_pools.buckets] = found.warnings
        for pool, proposals in self._proposals.items():
            buckets = self.buckets_of(pool)
            if buckets and not any(map(self._is_usable, buckets)):
                allocated[pool] = {
                    proposal: Power.zero()
                    for proposal in proposals
                    if proposal.preferred_power is not None
                }
        self._log_new_warnings(warnings)
        self._unsolved = unsolved
        return targets, allocated

    def _measured_allocation(self, linked_pools: _LinkedPools) -> _Allocation:
        """Return the powers of linked pools that all have no usable component."""
        return _Allocation(
            targets={
                b: Power.from_watts(self._inclusion_range(b)[0])
                for b in linked_pools.buckets
            },
            allocated_powers={},
            warnings=[],
        )

    def _last_allocation(self, linked_pools: _LinkedPools) -> _Allocation:
        """Return the powers that linked pools got in the last calculation.

        The parts of a bucket that was split since have their share of its power.
        Proposals that were withdrawn since, or have no power now, are left out.
        """
        allocated: _AllocatedPowers = {}
        for proposal in linked_pools.proposals:
            pool = proposal.component_ids
            power = self._allocated_powers.get(pool, {}).get(proposal)
            if power is not None and proposal.preferred_power is not None:
                allocated.setdefault(pool, {})[proposal] = power
        return _Allocation(
            targets={
                bucket: self._target_power[bucket]
                for bucket in linked_pools.buckets
                if bucket in self._target_power
            },
            allocated_powers=allocated,
            warnings=self._last_warnings.get(linked_pools.buckets, []),
        )

    def _log_unsolved(self, linked_pools: _LinkedPools, error: SolverError) -> None:
        """Log that linked pools have no answer, unless they had none last time.

        The proposals and bounds are logged too, as they are needed to reproduce it.
        """
        if linked_pools.buckets in self._unsolved:
            return
        _logger.error(
            "OverlappingPowerManagingActor: The target powers of component IDs %s can't "
            "be calculated, so the last ones are kept: %s.  Proposals: %s.  Bounds: %s",
            sorted(cid for bucket in linked_pools.buckets for cid in bucket),
            error,
            linked_pools.proposals,
            {
                str(sorted(bucket)): self._measured_powers.get(
                    bucket, self._bounds[bucket]
                )
                for bucket in sorted(linked_pools.buckets, key=min)
            },
        )

    def get_status(
        self, component_ids: frozenset[ComponentId], priority: int
    ) -> _Report:
        """Get the status of a pool, for the given priority.

        Args:
            component_ids: The component IDs of the pool.
            priority: The priority of the actor for which the status is requested.

        Raises:  # noqa: DOC502
            SolverError: If the bounds can't be calculated.

        Returns:
            The target power of the pool's buckets, the total power set for the pool's
                proposals with the priority, and the bounds available to the actor.
                The power that is measured on buckets without usable components counts
                in the target power and the bounds, if another bucket of the pool has
                usable components.  Otherwise the target power is 0 W.
                They are all `None` if the pool is not in use yet.  The target and
                allocated powers are those of the last calculation.  An expired proposal
                doesn't count in the allocated power any more, but still counts in the
                target power of the buckets that other proposals cover.  The bounds are
                always current.
        """
        key = (component_ids, priority)
        buckets = self.buckets_of(component_ids)
        if not buckets:
            return _Report(
                target_power=None, _inclusion_bounds=None, _exclusion_bounds=None
            )
        if key not in self._report_bounds:
            self._report_bounds[key] = self._available_bounds(buckets, priority)
        targets = [self._target_power[b] for b in buckets if b in self._target_power]
        if targets and not any(map(self._is_usable, buckets)):
            targets = [Power.zero()]
        allocated = [
            power
            for proposal, power in self._allocated_powers.get(component_ids, {}).items()
            if proposal.priority == priority
        ]
        return _Report(
            target_power=sum(targets, Power.zero()) if targets else None,
            allocated_power=sum(allocated, Power.zero()) if allocated else None,
            _inclusion_bounds=self._report_bounds[key],
            _exclusion_bounds=self._total_exclusion_bounds(buckets),
        )

    def _clear_caches(self) -> None:
        """Forget the results that depend on the pools, bounds or proposals."""
        self._linked_pools_cache = None
        self._report_bounds.clear()

    def _buckets_of_pools(
        self, pools: typing.Iterable[frozenset[ComponentId]]
    ) -> set[Bucket]:
        """Return all buckets of the given pools."""
        return {bucket for pool in pools for bucket in self.buckets_of(pool)}

    def _linked_pools(self) -> list[_LinkedPools]:
        """Return all pools that have proposals, as sets of linked pools."""
        if self._linked_pools_cache is None:
            links = [set(self.buckets_of(pool)) for pool in self._proposals]
            linked: dict[frozenset[Bucket], list[Proposal]] = {}
            for pool, pool_proposals in self._proposals.items():
                if buckets := linked_buckets(self.buckets_of(pool), links):
                    proposals = linked.setdefault(buckets, [])
                    if any(map(self._is_usable, self.buckets_of(pool))):
                        proposals.extend(pool_proposals)
            self._linked_pools_cache = [
                _LinkedPools(
                    buckets=buckets,
                    proposals=sorted(
                        proposals,
                        key=lambda proposal: (proposal, sorted(proposal.component_ids)),
                        reverse=True,
                    ),
                )
                for buckets, proposals in linked.items()
            ]
        return self._linked_pools_cache

    def _linked_pools_of(self, buckets: tuple[Bucket, ...]) -> list[_LinkedPools]:
        """Return the linked pools that have at least one of the given buckets."""
        return [
            linked_pools
            for linked_pools in self._linked_pools()
            if not linked_pools.buckets.isdisjoint(buckets)
        ]

    def _final_powers(
        self, program: Program, powers: dict[Bucket, Variable]
    ) -> tuple[dict[Variable, float], list[str]]:
        """Spread the power evenly over buckets, outside their exclusion bounds.

        Args:
            program: The program.
            powers: The program's power for each bucket.

        Returns:
            The value of each of these powers, and a warning for each goal that is
                missed.
        """
        values = program.spread_evenly(powers.values())
        missed: list[str] = []
        exclusions = {
            power: exclusion
            for bucket, power in powers.items()
            if (exclusion := self._exclusion_range(bucket)) is not None
        }
        if any(
            low + EPSILON < values[power] < high - EPSILON
            and abs(values[power]) > EPSILON
            for power, (low, high) in exclusions.items()
        ):
            missed = program.move_out_of_exclusion_bounds(
                {power: values[power] for power in powers.values()}, exclusions
            )
            values = program.spread_evenly(powers.values())
        for bucket, power in powers.items():
            values[power] = self._accepted_power(bucket, values[power])
        return values, [
            f"{name} can't be kept outside the exclusion bounds of the components."
            for name in missed
        ]

    def _accepted_power(self, bucket: Bucket, power: float) -> float:
        """Return the nearest power that the power distributor accepts for a bucket.

        It rejects powers inside the exclusion bounds, except 0 W, even if only a
        rounding error puts them there.
        """
        ranges = allowed_ranges(
            self._inclusion_range(bucket), self._exclusion_range(bucket)
        )
        return nearest_in_ranges(power, [(0.0, 0.0), *ranges])

    def _log_new_warnings(self, warnings: dict[frozenset[Bucket], list[str]]) -> None:
        """Log the warnings that the last calculation didn't have, and keep them all.

        So a warning that applies for a while is logged only once.
        """
        last = set(itertools.chain(*self._last_warnings.values()))
        for warning in itertools.chain(*warnings.values()):
            if warning not in last:
                _logger.warning("OverlappingPowerManagingActor: %s", warning)
        self._last_warnings = warnings

    def _inclusion_range(self, bucket: Bucket) -> tuple[float, float]:
        """Return the inclusion bounds of a bucket in watts.

        Args:
            bucket: The bucket.

        Returns:
            The inclusion bounds.  If there are none, the bucket can't be controlled,
                and both are the power that is measured on it, or 0 W if it isn't known.
        """
        if (bounds := self._bounds[bucket].inclusion_bounds) is None:
            power = self._measured_powers.get(bucket, Power.zero()).as_watts()
            return power, power
        return bounds.lower.as_watts(), bounds.upper.as_watts()

    def _exclusion_range(self, bucket: Bucket) -> tuple[float, float] | None:
        """Return the exclusion bounds of a bucket in watts.

        Args:
            bucket: The bucket.

        Returns:
            The exclusion bounds, or `None` if there are none or they are empty.
        """
        exclusion = self._bounds[bucket].exclusion_bounds
        if exclusion is None or exclusion.lower == exclusion.upper == Power.zero():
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
            bounds
            for bucket in buckets
            if (bounds := self._bounds[bucket].exclusion_bounds) is not None
        ]
        if not exclusions:
            return None
        return timeseries.Bounds(
            lower=sum((bounds.lower for bounds in exclusions), Power.zero()),
            upper=sum((bounds.upper for bounds in exclusions), Power.zero()),
        )

    @abc.abstractmethod
    def _allocate_linked_pools(self, linked_pools: _LinkedPools) -> _Allocation:
        """Find the target powers for linked pools, and how much each proposal gets.

        Args:
            linked_pools: The linked pools.

        Returns:
            The target power of each of their buckets, the power of each proposal, and
                warnings.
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
