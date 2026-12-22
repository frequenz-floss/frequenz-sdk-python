# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""A power manager implementation that uses the matryoshka algorithm.

When there are multiple proposals from different actors for the same set of components,
the matryoshka algorithm will consider the priority of the actors, the bounds they set
and their preferred power to determine the target power for the components.

The preferred power of lower priority actors will take precedence as long as they
respect the bounds set by higher priority actors.  If lower priority actors request
power values outside the bounds set by higher priority actors, the target power will
be the closest value to the preferred power that is within the bounds.

When there is only a single proposal for a set of components, its preferred power would
be the target power, as long as it falls within the system power bounds for the
components.

When there are proposals but none of them has a preferred power, the target power is
the default power of the component category, within the bounds set by the proposals.  A
default power of 0 W stays 0 W, even when it is outside those bounds.  If the system
bounds become unavailable while there are proposals, the target power is 0 W.

When pools share components, the power of each bucket belongs to the lowest-priority
proposal with a power that covers it.  A proposal that is overridden in some of its
buckets puts only the rest of its power into the buckets it still owns, spread in
proportion to their room, so that its pool's total stays at the proposed power where
the bounds allow.  The rest can be in the other direction from the proposal's power,
within the bounds.

The bounds of a proposal whose pool has several buckets limit the total power of those
buckets for the proposals below it.  As for a single pool, they don't limit the
proposal's own power, unless a proposal below it sets some of those buckets.  Then the
proposal is placed after that one, with the same limits, so its own bounds limit it
too.

When the buckets can't keep a proposal's bounds together with the bounds above it, the
proposals below it that cover any of those buckets are not used, as for a single pool
whose bounds don't overlap the bounds above them.

With a default power of 0 W, the buckets that no used proposal sets a power for stay at
0 W.  When the bounds of a proposal are checked, those of these buckets that are not in
its pool count as 0 W; its own buckets count with their bounds, as for a single pool.
If counting more buckets as 0 W would let a proposal be used that sets one of them, they
count with their bounds instead.

The proposals are placed one after the other.  A proposal is placed after the lower
priority proposals that own buckets of its pool, because it puts what they leave of its
power into its own buckets.  Of the proposals whose lower ones are placed, the one with
the highest priority goes first.

Each proposal sets its pool's total as close to its power as the bounds of all
proposals above the lowest priority placed so far allow.  The powers placed before it
are kept, and the other buckets are free within their bounds.  A pool of several
buckets keeps its total until it is spread.  So a lower priority proposal that is placed
early keeps the bounds it was placed with.

The bounds of a proposal for a single bucket count in their order too.  When the powers
placed before leave no way to keep some bounds, those are moved to the nearest totals
that they allow, and the bounds below them are kept with that.

A pool's total is spread over the buckets its proposal owns once all proposals are
placed, in the order they were placed, so that the spread can keep the bounds that bind
only the proposals placed after it.  Last, the buckets that no proposal sets get the
default power, within all bounds.

The bounds reported to a priority for a pool are the range of the pool's total that a
proposal with that priority would be placed in if no lower priority set any of its
buckets.

Proposals with the same priority are walked in the order of their source IDs, and then
of their component IDs, from the highest down.

Exclusion bounds are applied when a proposal's power is spread over its buckets, and
then the buckets move as little as they can to keep the bounds and the proposal's total
power.  When only powers inside the exclusion bounds can keep the bounds, the bounds can
be broken.  A warning then names the proposals whose bounds the targets break further
than the powers placed before their bounds started to bind had put their pool's total,
by the rule in `OverlappingMatryoshka._warn_broken_bounds()`.
"""

# pylint: disable=too-many-lines

from __future__ import annotations

import dataclasses
import logging
import math
from collections import abc
from datetime import timedelta

from frequenz.quantities import Power
from typing_extensions import override

from .... import timeseries
from .. import _bounds
from .._base_classes import DefaultPower, Proposal
from ._allocation import EPSILON, Bucket, Budget, Constraints, watts
from ._base_algorithm import BucketAlgorithm, ProposalKey, _Allocation, proposal_key

_logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class _Candidate:
    """A proposal with a power, and the bounds the higher priorities leave for it."""

    proposal: Proposal | None
    """The proposal, or `None` for the probe that stands for the proposal of a pool
    that a report is for."""

    buckets: tuple[Bucket, ...]
    """The buckets of its pool."""

    ranges: dict[Bucket, tuple[float, float]]
    """The bounds of each of its buckets, narrowed by the proposals above it."""

    limit_count: int
    """How many limits the proposals above it set."""


@dataclasses.dataclass
class _State:
    """The bounds of the buckets after the proposals were walked."""

    ranges: dict[Bucket, tuple[float, float]]
    """The bounds of each bucket, narrowed by the proposals of pools that have only
    that bucket."""

    limits: list[Budget] = dataclasses.field(default_factory=list)
    """The limits that the proposals' bounds set, from the highest priority down.

    For a pool of several buckets, a limit is the proposal's bounds narrowed to the
    totals that the bounds above them leave.  For a single bucket, it is the range
    that the proposal narrowed the bucket's bounds to."""

    limit_proposals: list[Proposal] = dataclasses.field(default_factory=list)
    """The proposal that set each limit, at the same index."""

    closed: set[Bucket] = dataclasses.field(default_factory=set)
    """Buckets for which a proposal's bounds didn't overlap the bounds above it."""

    candidates: list[_Candidate] = dataclasses.field(default_factory=list)
    """The proposals with a power, from the highest priority down."""

    zero: frozenset[Bucket] = frozenset()
    """Buckets that stay at 0 W, because no proposal sets a power for them and the
    default power is 0 W."""

    def add_limit(self, limit: Budget, proposal: Proposal) -> None:
        """Add a limit, and the proposal that set it.

        Args:
            limit: The limit.
            proposal: The proposal that set it.
        """
        self.limits.append(limit)
        self.limit_proposals.append(proposal)

    @property
    def budgets(self) -> list[Budget]:
        """The limits of the proposals for pools of several buckets, in walk order."""
        return [limit for limit in self.limits if len(limit.buckets) > 1]

    def constraints(self, buckets: abc.Collection[Bucket]) -> Constraints:
        """Return the powers some buckets can take, given the bounds so far.

        Args:
            buckets: The buckets of a proposal's pool, which are free even if they
                would stay at 0 W.

        Returns:
            The constraints, with the other buckets that stay at 0 W fixed at 0 W.
        """
        zero = self.zero.difference(buckets)
        return Constraints(
            {
                bucket: bounds
                for bucket, bounds in self.ranges.items()
                if bucket not in zero
            },
            self.budgets,
            dict.fromkeys(zero, 0.0),
        )


@dataclasses.dataclass
class _Placement:  # pylint: disable=too-many-instance-attributes
    """The powers placed so far, and the bounds that the powers still to come keep."""

    state: _State
    """The state after the walk."""

    candidates: list[_Candidate]
    """The proposals with a power, from the highest priority down."""

    owned: dict[int, list[Bucket]]
    """The buckets whose power each candidate sets, by the candidate's index."""

    order: list[int]
    """The indexes of the candidates that own buckets, in the order they are
    placed."""

    ranges: dict[Bucket, tuple[float, float]]
    """The inclusion bounds of each bucket that gets its power from a candidate or
    from the default power.  The limits narrow them."""

    fixed: dict[Bucket, float]
    """The power of each bucket that has its power already."""

    allocated: dict[ProposalKey, float]
    """The power set for each proposal with a power."""

    unspread_totals: dict[int, float] = dataclasses.field(default_factory=dict)
    """The total power of the pool of each candidate whose total is set but not yet
    spread over the buckets it owns, by index, in the order they were placed."""

    placed_limit_counts: dict[int, int] = dataclasses.field(default_factory=dict)
    """How many of the walk's limits bound each placed candidate when it was placed,
    by index."""

    binding_limits: list[Budget] = dataclasses.field(default_factory=list)
    """The limits that bind the powers placed so far: the first limits of the walk,
    from the highest priority down.  When a limit starts to bind, it is narrowed to
    the totals nearest to it that the powers placed so far allow.  When powers placed
    later break them, they are all narrowed again in the same way."""

    limits_when_bound: list[Budget] = dataclasses.field(default_factory=list)
    """The limits that bind, each as it was narrowed when it started to bind: the
    powers placed from then on are meant to keep it."""

    def constraints(
        self, limits: abc.Sequence[Budget] | None = None, widen: Budget | None = None
    ) -> Constraints:
        """Return the powers that the buckets without a power yet can take.

        Args:
            limits: The limits to keep, if not the ones that bind.
            widen: Another limit whose range the buckets can take, without keeping
                it.

        Returns:
            The constraints: the buckets with a power are fixed, the others are free
                in their ranges, and the pool of each candidate whose total is set
                keeps that total.
        """
        totals = [
            Budget(frozenset(self.candidates[index].buckets), total, total)
            for index, total in self.unspread_totals.items()
        ]
        kept = self.binding_limits if limits is None else limits
        ranges = {
            bucket: bounds
            for bucket, bounds in self.ranges.items()
            if bucket not in self.fixed
        }
        # A limit for a single bucket is outside its inclusion bounds only when the
        # walk moved the bucket's bounds out of its exclusion bounds to 0 W.  As for
        # a single pool, the bucket can take 0 W then.  Its range is widened to cover
        # the limit, which is only safe while that limit holds the bucket at 0 W:
        # the powers between 0 W and its bounds are not allowed.
        for limit in kept if widen is None else [*kept, widen]:
            if len(limit.buckets) == 1:
                (bucket,) = limit.buckets
                if bucket in ranges:
                    low, high = ranges[bucket]
                    ranges[bucket] = (min(low, limit.lower), max(high, limit.upper))
        return Constraints(
            ranges,
            # The totals already set come before all budgets, because they are kept
            # first when not all can be kept.
            [*totals, *kept],
            self.fixed,
        )

    def bind_limits(self, limit_count: int) -> None:
        """Make the first limits of the walk bind the powers placed from now on.

        Each new limit is narrowed to the totals nearest to it that the powers placed
        so far and the limits before it allow, and `limits_when_bound` keeps it as
        narrowed then.  The powers placed so far can break the limits that bind
        already.  If they break any that budgets link to the buckets of a new limit,
        `space()` narrows the limits that bind again first, so that the new limits
        are narrowed against limits that the powers keep.  If no powers keep them
        even then, the new limits that budgets link to the limits the powers break
        are kept as the walk left them.

        Args:
            limit_count: How many of the walk's limits bind, counted from the highest
                priority down.  The limits that bind already keep binding, and their
                entries in `limits_when_bound`.
        """
        new = self.state.limits[len(self.binding_limits) : limit_count]
        if new and self.binding_limits:
            self.space(frozenset().union(*(limit.buckets for limit in new)))
        self._extend_limits(self.binding_limits, limit_count)
        self.limits_when_bound.extend(
            self.binding_limits[len(self.limits_when_bound) :]
        )

    def space(
        self, buckets: abc.Collection[Bucket]
    ) -> tuple[Constraints, tuple[float, float] | None]:
        """Return the constraints, and the range of the total of some buckets.

        The powers placed after a limit started to bind can break it: a power moved
        out of its exclusion bounds, or one at 0 W because its range is inside them.
        Then no powers keep the limits that bind, and they are narrowed again from
        the walk's limits, to the totals nearest to them that the powers placed so
        far allow.  The narrowed limits bind the powers placed from now on.

        Args:
            buckets: The buckets.

        Returns:
            The constraints, and the range of the buckets' total, or `None` if no
                powers keep the constraints.
        """
        space = self.constraints()
        available = space.range(buckets)
        if available is not None:
            return space, available
        binding, space, available = self._narrow_again(
            buckets, len(self.binding_limits)
        )
        if available is not None:
            self.binding_limits = binding
        return space, available

    def spread_space(
        self, index: int
    ) -> tuple[Constraints, tuple[float, float] | None, float]:
        """Return where to spread a candidate's total.

        It removes the candidate's entry from `unspread_totals`.  All limits of the
        walk are kept: those that bind as they are, and the others narrowed with the
        candidate's total still set, so that they never move it.

        The powers placed after the candidate can break the limits that bind, as for
        `space()`.  Then the limits that bound the candidate when it was placed are
        narrowed again without its total, to the totals nearest to them that the
        powers placed so far allow, and the total is moved into the range they leave
        for its pool.  Only these limits can move the total, as when the candidate
        was placed.  The other limits are narrowed again with the total set.  If the
        constraints leave a range for the buckets the candidate owns, the limits that
        bind, narrowed again, replace `binding_limits`, and bind the powers placed
        from then on.

        Args:
            index: The index of the candidate, whose total is set.

        Returns:
            The constraints that keep all limits without the candidate's total, the
                range of the total of the buckets it owns, or `None` if no powers
                keep the constraints, and the candidate's total, moved into the range
                that the limits that bound it leave if they were narrowed again.
        """
        own = self.owned[index]
        total = self.unspread_totals[index]
        binding = self.binding_limits
        if self.constraints().range(own) is None:
            del self.unspread_totals[index]
            binding, space, reach = self._narrow_again(
                self.candidates[index].buckets, self.placed_limit_counts[index]
            )
            if reach is None:
                # The powers or totals placed so far break more than the limits.
                return space, None, total
            total = min(max(total, reach[0]), reach[1])
            self.unspread_totals[index] = total
            self._extend_limits(binding, len(self.binding_limits))
        kept = list(binding)
        self._extend_limits(kept, len(self.state.limits))
        del self.unspread_totals[index]
        space = self.constraints(kept)
        available = space.range(own)
        if available is not None:
            self.binding_limits = binding
        return space, available, total

    def _narrow_again(
        self, buckets: abc.Collection[Bucket], limit_count: int
    ) -> tuple[list[Budget], Constraints, tuple[float, float] | None]:
        """Narrow the first limits again, and return the range of the buckets' total.

        Each limit is narrowed to the totals nearest to it that the powers placed so
        far and the limits before it allow.

        Args:
            buckets: The buckets whose total's range to return.
            limit_count: How many of the walk's limits to narrow, counted from the
                highest priority down.

        Returns:
            The narrowed limits, the constraints that keep them, and the range of the
                buckets' total, or `None` if no powers keep the constraints.
        """
        limits: list[Budget] = []
        self._extend_limits(limits, limit_count)
        space = self.constraints(limits)
        return limits, space, space.range(buckets)

    def _extend_limits(self, limits: list[Budget], limit_count: int) -> None:
        """Add the walk's next limits to its first ones, narrowing each one.

        Each limit added is narrowed to the totals nearest to it that the powers placed
        so far and the limits before it, the added ones included, allow.

        Args:
            limits: The first limits of the walk, from the highest priority down,
                extended in place.
            limit_count: How many of the walk's limits the extended list holds,
                counted from the highest priority down.
        """
        for limit in self.state.limits[len(limits) : limit_count]:
            narrowed = _narrow_to_reachable(
                self.constraints(limits, widen=limit), limit
            )
            # When the powers placed so far move a limit for a single bucket, the
            # limit can't hold the bucket at 0 W, so it is narrowed within the
            # bucket's own range instead.  A limit that doesn't widen its bucket's
            # range is narrowed the same way either way.
            if self._widens(limit) and (
                abs(narrowed.lower - limit.lower) > EPSILON
                or abs(narrowed.upper - limit.upper) > EPSILON
            ):
                narrowed = _narrow_to_reachable(self.constraints(limits), limit)
            limits.append(narrowed)

    def _widens(self, limit: Budget) -> bool:
        """Return whether `constraints()` widens a bucket's range to cover a limit.

        `constraints()` widens the range of a bucket without a power yet to cover
        each limit for that bucket alone, so that the bucket can take 0 W where the
        walk moved its bounds out of its exclusion bounds to 0 W.  Limits for several
        buckets never widen a range.

        Args:
            limit: The limit.

        Returns:
            Whether the limit is for a single bucket without a power yet, and reaches
                outside the bucket's range.
        """
        if len(limit.buckets) != 1:
            return False
        (bucket,) = limit.buckets
        if bucket not in self.ranges or bucket in self.fixed:
            return False
        low, high = self.ranges[bucket]
        return limit.lower < low or limit.upper > high


class OverlappingMatryoshka(BucketAlgorithm[_State]):
    """The matryoshka algorithm, for pools that share components."""

    def __init__(
        self, max_proposal_age: timedelta, default_power: DefaultPower
    ) -> None:
        """Create a new instance of the algorithm.

        Args:
            max_proposal_age: How long a proposal is kept without being updated.
            default_power: The default power of the components.
        """
        super().__init__(max_proposal_age, default_power)
        # The walks for the reports of pools whose buckets the walk counts at 0 W, by
        # the pool's buckets, until the pools, bounds or proposals change.
        self._report_walks: dict[frozenset[Bucket], dict[int, _State]] = {}
        # The placement warnings of the last allocation, and those of the current one,
        # so that a warning is logged once while it lasts, not on every allocation.
        self._last_warnings: set[tuple[ProposalKey, str, str]] = set()
        self._warnings: set[tuple[ProposalKey, str, str]] = set()

    @override
    def _clear_caches(self) -> None:
        """Forget the results that depend on the pools, bounds or proposals."""
        super()._clear_caches()
        self._report_walks.clear()

    @override
    def _allocate(self) -> _Allocation:
        """Allocate the proposals to the buckets.

        Returns:
            The target power of the buckets with proposals, and the power set for each
                proposal.
        """
        self._last_warnings, self._warnings = self._warnings, set()
        proposals, stops = self._walk_stops()
        state = stops[len(proposals)]
        placement = self._placement(state, state.candidates, self._covered(proposals))
        self._place_in_order(placement)
        # The candidates are spread over their buckets in the order they were placed,
        # so that the lower ones in a pool have their powers before the higher ones
        # put what is left in their own buckets.
        for index in list(placement.unspread_totals):
            self._spread(placement, index)
        self._place_defaults(placement, proposals)
        self._warn_broken_bounds(placement)
        return _Allocation(
            targets={
                bucket: Power.from_watts(target)
                for bucket, target in placement.fixed.items()
            },
            allocated={
                key: Power.from_watts(power)
                for key, power in placement.allocated.items()
            },
        )

    @override
    def _available_bounds(
        self, buckets: tuple[Bucket, ...], priority: int
    ) -> timeseries.Bounds[Power] | None:
        """Return the bounds available to an actor for a pool's buckets.

        The bounds are the range of the pool's total power that a proposal with this
        priority is placed in, if no lower priority sets any of the pool's buckets:
        the candidates placed before it have their power, the other buckets are free
        within their bounds, and the bounds above the lowest priority placed hold.
        The pool's buckets count as set by the actor's proposal, even where no
        proposal sets them yet.

        Args:
            buckets: The buckets of the pool.
            priority: The priority of the actor.

        Returns:
            The range of the pool's total power, or `None` if none of the pool's
                buckets has inclusion bounds, or if the proposals leave no powers that
                keep all of their bounds.
        """
        if not any(
            (bounds := self._bounds.get(bucket)) is not None
            and bounds.inclusion_bounds is not None
            for bucket in buckets
        ):
            return None
        proposals, stops = self._walk_stops()
        state = stops[len(proposals)]
        if not (state.zero & self._covered(proposals)).isdisjoint(buckets):
            # The walk counts some of the pool's buckets at 0 W, because no proposal
            # with a power sets them, and that can leave out the bounds of lower
            # priorities that hold once the actor proposes a power.  So the report
            # comes from a walk in which the pool's buckets are set.  Buckets that no
            # proposal covers change nothing in the walk.
            also_set = frozenset(buckets)
            if also_set not in self._report_walks:
                self._report_walks[also_set] = self._walk(proposals, also_set=also_set)
            stops = self._report_walks[also_set]
            state = stops[len(proposals)]
        # The report is for a proposal with a power for the pool, walked before the
        # proposals with this priority.
        before = stops[self._first_at_or_below(proposals, priority)]
        index = len(before.candidates)
        candidates = list(state.candidates)
        candidates.insert(
            index,
            _Candidate(
                proposal=None,
                buckets=buckets,
                ranges={bucket: before.ranges[bucket] for bucket in buckets},
                limit_count=len(before.limits),
            ),
        )
        placement = self._placement(
            state, candidates, self._covered(proposals) | set(buckets), index
        )
        available = self._place_in_order(placement, stop=index)
        if available is None:
            return None
        return timeseries.Bounds(
            lower=Power.from_watts(available[0]), upper=Power.from_watts(available[1])
        )

    def _placement(
        self,
        state: _State,
        candidates: list[_Candidate],
        covered: abc.Set[Bucket],
        report: int | None = None,
    ) -> _Placement:
        """Prepare the placement of the candidates' powers.

        A candidate puts what is left of its power after the lower candidates that own
        buckets of its pool, so it is placed after them.  Of the candidates whose
        lower ones are placed, the one with the highest priority is placed first,
        because the bounds of lower priorities never limit its power.  Ties keep the
        walk order.

        Args:
            state: The state after the walk.
            candidates: The candidates, from the highest priority down.
            covered: The buckets of the pools of the proposals that can be used.
            report: The index of the candidate a report is for, which owns all buckets
                of its pool.

        Returns:
            The placement, with no powers placed yet.
        """
        owned = self._owned_buckets(candidates)
        if report is not None:
            # A report gives the bounds for the pool's own power, as if no lower
            # priority set the power of its buckets, as for a single pool.
            pool = set(candidates[report].buckets)
            owned = {
                index: rest
                for index, buckets in owned.items()
                if (rest := [bucket for bucket in buckets if bucket not in pool])
            }
            owned[report] = sorted(pool, key=min)
        owner = {
            bucket: index for index, buckets in owned.items() for bucket in buckets
        }
        after = {
            index: {
                owner[bucket]
                for bucket in candidates[index].buckets
                if bucket in owner and owner[bucket] != index
            }
            for index in owned
        }
        order: list[int] = []
        while len(order) < len(owned):
            placed = set(order)
            order.append(
                min(
                    index
                    for index in owned
                    if index not in placed and after[index] <= placed
                )
            )
        ranges: dict[Bucket, tuple[float, float]] = {}
        fixed: dict[Bucket, float] = {}
        for bucket in covered:
            if bucket not in owner and self._default_power is DefaultPower.ZERO:
                fixed[bucket] = 0.0
            else:
                ranges[bucket] = self._inclusion_range(bucket)
        return _Placement(
            state=state,
            candidates=candidates,
            owned=owned,
            order=order,
            ranges=ranges,
            fixed=fixed,
            allocated={
                proposal_key(candidate.proposal): 0.0
                for candidate in candidates
                if candidate.proposal is not None
            },
        )

    def _place_in_order(
        self, placement: _Placement, stop: int | None = None
    ) -> tuple[float, float] | None:
        """Place candidates in order, and return the range left for the stop candidate.

        All candidates are placed, or those before the stop candidate.  Each candidate
        is placed with the limits of all proposals above the lowest priority placed so
        far, itself included, so that a lower candidate placed early keeps the limits
        it relied on.

        Args:
            placement: The placement.
            stop: The index of the candidate to stop at, or `None` to place all
                candidates.  Neither the stop candidate nor the ones after it in
                the order are placed.

        Returns:
            With a stop candidate: the range of the total power of its pool, with the
                candidates before it placed and the limits that bind it kept, narrowed
                again if those powers break them, or `None` if no powers keep them.
                Without a stop candidate: `None`.
        """
        for index in placement.order:
            candidate = placement.candidates[index]
            placement.bind_limits(candidate.limit_count)
            if index == stop:
                return placement.space(candidate.buckets)[1]
            placement.placed_limit_counts[index] = len(placement.binding_limits)
            # The placement for a report logs nothing; the allocation logs its own
            # placement.
            self._place(placement, index, log=stop is None)
        return None

    def _place(self, placement: _Placement, index: int, *, log: bool) -> None:
        """Set the total power of a candidate's pool.

        The total is as close to the candidate's power as the bounds allow.  The lower
        candidates in the pool set their buckets, and only the rest goes into the
        buckets this one owns.  A pool with several buckets keeps its total while the
        candidates below are placed, and is spread over its buckets at the end.

        Args:
            placement: The placement.
            index: The index of the candidate.
            log: Whether to warn when the bounds leave no powers for the candidate.
        """
        candidate = placement.candidates[index]
        assert candidate.proposal is not None
        power = candidate.proposal.preferred_power
        assert power is not None
        _, available = placement.space(candidate.buckets)
        if len(candidate.buckets) == 1:
            (bucket,) = candidate.buckets
            if available is None and log:
                # Only a bucket with empty bounds, or totals broken by powers moved
                # out of their exclusion bounds, can leave no powers here.
                self._warn(
                    candidate.proposal,
                    "OverlappingMatryoshka: The bounds that the proposal of %s for "
                    "component IDs %s is placed with can't be kept with the powers "
                    "set before it, so it is placed within its components' bounds and "
                    "those of the proposals above it for only these components.",
                )
            closest = self._closest_allowed_power(
                power, available or candidate.ranges[bucket], bucket
            )
            placement.fixed[bucket] = 0.0 if closest is None else closest
            placement.allocated[proposal_key(candidate.proposal)] = placement.fixed[
                bucket
            ]
            return
        if available is None:
            if log:
                self._warn(
                    candidate.proposal,
                    "OverlappingMatryoshka: The bounds that the proposal of %s for "
                    "component IDs %s is placed with leave no powers for its buckets "
                    "%s, which get the default power.",
                    [sorted(bucket) for bucket in placement.owned[index]],
                )
            return
        placement.unspread_totals[index] = min(
            max(power.as_watts(), available[0]), available[1]
        )

    def _spread(self, placement: _Placement, index: int) -> None:
        """Spread what is left of a candidate's total over the buckets it owns.

        The lower candidates in its pool have their powers already.  The rest is
        spread in proportion to the room of the buckets.  The limits that only bind
        later candidates or the default powers are kept too, where the totals set so
        far allow it.  Only the limits that bound the candidate when it was placed
        can move its total, when the powers placed after it broke them.

        Args:
            placement: The placement.
            index: The index of the candidate.
        """
        candidate = placement.candidates[index]
        assert candidate.proposal is not None
        own = placement.owned[index]
        space, available, total = placement.spread_space(index)
        # The rest is within the range, up to rounding.
        rest = total - math.fsum(
            placement.fixed.get(bucket, 0.0)
            for bucket in candidate.buckets
            if bucket not in own
        )
        powers = (
            None
            if available is None
            else space.spread(min(max(rest, available[0]), available[1]), own)
        )
        if powers is None:
            self._warn(
                candidate.proposal,
                "OverlappingMatryoshka: The power of the proposal of %s for component "
                "IDs %s could not be spread over its buckets %s, which get the default "
                "power.",
                [sorted(bucket) for bucket in own],
            )
            return
        powers = self._snap(
            space, powers, {bucket: candidate.ranges[bucket] for bucket in own}
        )
        placement.fixed.update(powers)
        placement.allocated[proposal_key(candidate.proposal)] = sum(powers.values())

    def _warn_broken_bounds(self, placement: _Placement) -> None:
        """Warn about the proposals whose bounds the targets break.

        When a limit starts to bind, it is narrowed to the totals nearest to it that
        the limits above it and the powers placed so far allow, as for a single pool,
        and without a warning.  The powers placed so far are those of higher
        priorities, the proposal's own and those of the buckets at 0 W.  The powers
        placed after that can break the limit: for example, a power moved out of its
        exclusion bounds, or one at 0 W because its range is inside them or by
        default.  A proposal is warned about when the total of its pool ends up
        outside its own bounds, with open sides unbounded, and further from them, on
        either side, than the limit as narrowed when it started to bind.

        Only proposals with a limit are checked.  A proposal has no limit when it is
        not used, or when its bounds are inside the exclusion bounds or don't overlap
        the bounds above it.  Bounds that are open on both sides can't be broken, and
        for a pool of several buckets they set no limit.  For a single bucket, bounds
        set no limit when narrowing the bucket's range by them, and moving it out of
        the exclusion bounds, leaves it as it was.  Such bounds are not checked, even
        when the bucket ends up outside them, for example when a spread moves it to
        make up for another bucket's exclusion bounds.

        Args:
            placement: The placement, with all buckets set.
        """
        for when_bound, proposal in zip(
            placement.limits_when_bound, placement.state.limit_proposals, strict=True
        ):
            lower = watts(proposal.bounds.lower)
            upper = watts(proposal.bounds.upper)
            bounds = (
                -math.inf if lower is None else lower,
                math.inf if upper is None else upper,
            )
            total = math.fsum(
                placement.fixed.get(bucket, 0.0) for bucket in when_bound.buckets
            )
            if _gap((total, total), bounds) > (
                _gap((when_bound.lower, when_bound.upper), bounds) + EPSILON
            ):
                self._warn(
                    proposal,
                    "OverlappingMatryoshka: The bounds of the proposal of %s for "
                    "component IDs %s can't be kept with the powers that its "
                    "components can take, so their total power is outside them.",
                )

    def _warn(self, proposal: Proposal, message: str, *args: object) -> None:
        """Warn about a proposal once while the warning lasts.

        A warning that the last allocation logged too, with the same arguments, is
        logged at DEBUG level, so that a warning shows once while it lasts, and again
        once it comes back or its arguments change.  A warning that this allocation
        logged already is not logged again.  The log record points at the caller.

        Args:
            proposal: The proposal the warning is about.
            message: The message.  Its first two arguments are the proposal's source
                and its sorted component IDs.
            *args: The other arguments of the message.
        """
        key = (proposal_key(proposal), message, repr(args))
        if key in self._warnings:
            # This allocation logged it already.
            return
        self._warnings.add(key)
        level = logging.DEBUG if key in self._last_warnings else logging.WARNING
        _logger.log(
            level,
            message,
            proposal.source_id,
            sorted(proposal.component_ids),
            *args,
            stacklevel=2,
        )

    def _place_defaults(
        self, placement: _Placement, proposals: abc.Iterable[Proposal]
    ) -> None:
        """Give the default power to the buckets that no candidate set a power for.

        All limits bind the default powers.

        Args:
            placement: The placement, with all candidates placed.
            proposals: The proposals that can be used.
        """
        placement.bind_limits(len(placement.state.limits))
        unset = sorted(placement.ranges.keys() - placement.fixed.keys(), key=min)
        if not unset:
            return
        if self._default_power is DefaultPower.ZERO:
            placement.fixed.update(dict.fromkeys(unset, 0.0))
            return
        space, available = placement.space(unset)
        defaults: dict[Bucket, float] | None = None
        if available is not None:
            defaults = space.spread(
                self._default_power.for_bounds(
                    Power.from_watts(available[0]), Power.from_watts(available[1])
                ).as_watts(),
                unset,
            )
        if defaults is None:
            # The bounds of the unset buckets can't be kept together.
            defaults = dict.fromkeys(unset, 0.0)
        # As for a single pool, the default power of a bucket that only pools of a
        # single bucket cover is not moved out of its exclusion bounds.
        sharing_a_pool = self._buckets_sharing_a_pool(proposals)
        placement.fixed.update(defaults)
        placement.fixed.update(
            self._snap(
                space,
                {
                    bucket: power
                    for bucket, power in defaults.items()
                    if bucket in sharing_a_pool
                },
                {bucket: placement.state.ranges[bucket] for bucket in unset},
            )
        )

    @override
    def _walk(
        self, proposals: list[Proposal], also_set: abc.Set[Bucket] = frozenset()
    ) -> dict[int, _State]:
        """Narrow the bounds of the buckets, from the highest priority down.

        With a default power of 0 W, the buckets that no used proposal sets a power
        for stay at 0 W.  Which proposals are used depends on that, so the walk is
        repeated with more buckets at 0 W until no more are found.  If counting more
        buckets at 0 W lets a proposal be used that sets one of them, they would not
        stay at 0 W, so the walk before is kept.

        Args:
            proposals: The proposals that can be used, from the highest priority down.
            also_set: Buckets that count as set by a proposal with a power, even if
                none of the proposals sets them.

        Returns:
            A copy of the state before the first proposal of each priority, and the
                state at the end, with the narrowed bounds and the proposals with a
                power, by the index of the proposal.
        """
        zero: frozenset[Bucket] = frozenset()
        if self._default_power is DefaultPower.ZERO:
            zero = (
                self.buckets
                - also_set
                - self._covered(
                    proposal
                    for proposal in proposals
                    if proposal.preferred_power is not None
                )
            )
        stops = self._walk_with(proposals, zero)
        while self._default_power is DefaultPower.ZERO:
            unset = self._unset(stops[len(proposals)]) - also_set
            if unset <= zero:
                break
            grown = self._walk_with(proposals, zero | unset)
            if not zero | unset <= self._unset(grown[len(proposals)]):
                break
            zero, stops = zero | unset, grown
        return stops

    def _unset(self, state: _State) -> frozenset[Bucket]:
        """Return the buckets that no proposal with a power covers after a walk.

        Args:
            state: The state at the end of the walk.

        Returns:
            The buckets outside the pools of all candidates.
        """
        return self.buckets - {
            bucket for candidate in state.candidates for bucket in candidate.buckets
        }

    def _walk_with(
        self, proposals: list[Proposal], zero: frozenset[Bucket]
    ) -> dict[int, _State]:
        """Narrow the bounds of the buckets, with some buckets at 0 W.

        Args:
            proposals: The proposals that can be used, from the highest priority down.
            zero: The buckets that stay at 0 W.

        Returns:
            A copy of the state before the first proposal of each priority, and the
                state at the end, by the index of the proposal.
        """
        stops: dict[int, _State] = {}
        state = _State(
            ranges={bucket: self._inclusion_range(bucket) for bucket in self.buckets},
            zero=zero,
        )
        for index, proposal in enumerate(proposals):
            if index == 0 or proposals[index - 1].priority != proposal.priority:
                stops[index] = dataclasses.replace(
                    state,
                    ranges=dict(state.ranges),
                    limits=list(state.limits),
                    limit_proposals=list(state.limit_proposals),
                    closed=set(state.closed),
                    candidates=list(state.candidates),
                )
            buckets = self.buckets_of(proposal.component_ids)
            # Once a proposal's bounds don't overlap the bounds above it, the proposals
            # below it are not used.
            if any(
                bucket in state.closed
                or state.ranges[bucket][1] < state.ranges[bucket][0]
                for bucket in buckets
            ):
                continue
            if proposal.preferred_power is not None:
                state.candidates.append(
                    _Candidate(
                        proposal=proposal,
                        buckets=buckets,
                        ranges={bucket: state.ranges[bucket] for bucket in buckets},
                        limit_count=len(state.limits),
                    )
                )

            if len(buckets) > 1:
                self._narrow_total(state, buckets, proposal)
            else:
                (bucket,) = buckets
                self._narrow_bucket(state, bucket, proposal)
        stops[len(proposals)] = state
        return stops

    def _narrow_total(
        self, state: _State, buckets: tuple[Bucket, ...], proposal: Proposal
    ) -> None:
        """Narrow the total power of several buckets by the bounds of a proposal.

        Args:
            state: The state of the walk.
            buckets: The buckets of the proposal's pool.
            proposal: The proposal.
        """
        if proposal.bounds.lower is None and proposal.bounds.upper is None:
            return
        available = state.constraints(buckets).range(buckets)
        if available is None:
            state.closed.update(buckets)
            return
        lower_bound, upper_bound = available
        proposal_lower = watts(proposal.bounds.lower)
        proposal_upper = watts(proposal.bounds.upper)
        lower = lower_bound if proposal_lower is None else proposal_lower
        upper = upper_bound if proposal_upper is None else proposal_upper
        # As for a single bucket, bounds that are fully within the exclusion bounds of
        # the buckets together are not used.
        if (
            _bounds.check_exclusion_bounds_overlap(
                Power.from_watts(lower),
                Power.from_watts(upper),
                self._total_exclusion_bounds(buckets),
            )
            is _bounds.ExclusionOverlap.BOTH
        ):
            return
        lower = max(lower_bound, lower)
        upper = min(upper_bound, upper)
        if lower > upper + EPSILON:
            state.closed.update(buckets)
        else:
            # Bounds that touch the end of the range, to within the solver's
            # tolerance, keep that end.
            state.add_limit(
                Budget(frozenset(buckets), min(lower, upper), max(lower, upper)),
                proposal,
            )

    def _narrow_bucket(self, state: _State, bucket: Bucket, proposal: Proposal) -> None:
        """Narrow the bounds of a bucket by a proposal for that bucket alone.

        Args:
            state: The state of the walk.
            bucket: The bucket.
            proposal: The proposal.
        """
        exclusion_bounds = self._exclusion_bounds(bucket)
        lower_bound = Power.from_watts(state.ranges[bucket][0])
        upper_bound = Power.from_watts(state.ranges[bucket][1])
        proposal_lower = proposal.bounds.lower or lower_bound
        proposal_upper = proposal.bounds.upper or upper_bound
        # If the bounds from the current proposal are fully within the exclusion
        # bounds, then don't use them to narrow the bounds further. This allows
        # subsequent proposals to not be blocked by the current proposal.
        if self._inside_exclusion(
            (proposal_lower.as_watts(), proposal_upper.as_watts()), bucket
        ):
            return
        calc_lower_bound = max(lower_bound, proposal_lower)
        calc_upper_bound = min(upper_bound, proposal_upper)
        if calc_lower_bound > calc_upper_bound:
            state.closed.add(bucket)
            return
        narrowed = (calc_lower_bound.as_watts(), calc_upper_bound.as_watts())
        # The powers the budgets allow for the bucket, given the other buckets.
        allowed = state.constraints([bucket]).range([bucket])
        if allowed is None or not _ranges_intersect(narrowed, allowed):
            state.closed.add(bucket)
            return
        lower_bound, upper_bound = _bounds.adjust_exclusion_bounds(
            calc_lower_bound, calc_upper_bound, exclusion_bounds
        )
        adjusted = (lower_bound.as_watts(), upper_bound.as_watts())
        # Moving the bounds out of the exclusion bounds is given up if the budgets
        # can't be kept with it.
        in_budget = any(bucket in budget.buckets for budget in state.budgets)
        if in_budget and not _ranges_intersect(adjusted, allowed):
            adjusted = narrowed
        if adjusted != state.ranges[bucket]:
            state.ranges[bucket] = adjusted
            state.add_limit(Budget(frozenset([bucket]), *adjusted), proposal)

    def _owned_buckets(self, candidates: list[_Candidate]) -> dict[int, list[Bucket]]:
        """Return the buckets whose power each candidate sets.

        A bucket's power belongs to the lowest-priority proposal with a power that
        covers it.  A proposal for a single bucket whose power can't be placed in its
        bounds, because they are inside the exclusion bounds, leaves the bucket to the
        proposal above it.

        Args:
            candidates: The candidates, from the highest priority down.

        Returns:
            The buckets owned by each candidate that owns any, by its index.
        """
        owned: dict[int, list[Bucket]] = {}
        for bucket in sorted(self.buckets, key=min):
            for index in reversed(range(len(candidates))):
                candidate = candidates[index]
                if bucket not in candidate.buckets:
                    continue
                if len(candidate.buckets) == 1 and self._inside_exclusion(
                    candidate.ranges[bucket], bucket
                ):
                    continue
                owned.setdefault(index, []).append(bucket)
                break
        return owned

    def _inside_exclusion(self, bounds: tuple[float, float], bucket: Bucket) -> bool:
        """Return whether a bucket's bounds are inside its exclusion bounds.

        Args:
            bounds: The bounds of the bucket.
            bucket: The bucket, for its exclusion bounds.

        Returns:
            Whether no power within the bounds is outside the exclusion bounds.
        """
        exclusion = self._exclusion_bounds(bucket)
        return (
            exclusion is not None
            and _bounds.check_exclusion_bounds_overlap(
                Power.from_watts(bounds[0]), Power.from_watts(bounds[1]), exclusion
            )
            is _bounds.ExclusionOverlap.BOTH
        )

    def _closest_allowed_power(
        self, power: Power, bounds: tuple[float, float], bucket: Bucket
    ) -> float | None:
        """Return the power closest to the given power that a bucket can take.

        Args:
            power: The power.
            bounds: The bounds of the bucket.
            bucket: The bucket, for its exclusion bounds.

        Returns:
            The closest power, or `None` if no power within the bounds is outside
                the exclusion bounds.
        """
        below, above = _bounds.clamp_to_bounds(
            power,
            Power.from_watts(bounds[0]),
            Power.from_watts(bounds[1]),
            self._exclusion_bounds(bucket),
        )
        if below is None:
            return None if above is None else above.as_watts()
        if above is None or power - below <= above - power:
            return below.as_watts()
        return above.as_watts()

    def _snap(
        self,
        space: Constraints,
        powers: dict[Bucket, float],
        ranges: abc.Mapping[Bucket, tuple[float, float]],
    ) -> dict[Bucket, float]:
        """Move the powers out of the buckets' exclusion bounds, keeping the budgets.

        Each power inside its bucket's exclusion bounds goes to the nearer edge within
        the bucket's bounds, and then the buckets' powers are moved as little as needed
        to keep the budgets and their total.

        Args:
            space: The constraints the powers were placed in.
            powers: The power of each bucket.
            ranges: The bounds of each bucket.

        Returns:
            The power of each bucket.
        """
        preferred: dict[Bucket, float] = {}
        exclusions: dict[Bucket, tuple[float, float]] = {}
        for bucket, power in powers.items():
            edges = self._exclusion_range(bucket)
            if edges is None:
                continue
            exclusions[bucket] = edges
            if abs(power) <= EPSILON or not edges[0] < power < edges[1]:
                continue
            lower, upper = ranges[bucket]
            options = [
                edge for edge in edges if lower - EPSILON <= edge <= upper + EPSILON
            ]
            if options:
                preferred[bucket] = min((abs(edge - power), edge) for edge in options)[
                    1
                ]
        return space.snap(powers, preferred, exclusions, [list(powers)])


def _gap(first: tuple[float, float], second: tuple[float, float]) -> float:
    """Return how far apart two ranges are, or 0 if they overlap.

    Args:
        first: A range.
        second: Another range.

    Returns:
        The distance between their nearest powers, which is never negative: 0 if
            they overlap.
    """
    return max(second[0] - first[1], first[0] - second[1], 0.0)


def _ranges_intersect(first: tuple[float, float], second: tuple[float, float]) -> bool:
    """Return whether two ranges overlap.

    Args:
        first: A range.
        second: Another range.

    Returns:
        Whether some power is in both, give or take `EPSILON`.
    """
    return first[0] <= second[1] + EPSILON and second[0] <= first[1] + EPSILON


def _narrow_to_reachable(space: Constraints, limit: Budget) -> Budget:
    """Return a limit, narrowed to the totals that some constraints allow.

    Args:
        space: The constraints.
        limit: The limit.

    Returns:
        The limit, with its bounds moved into the range of totals of its buckets
            that the constraints allow.  A limit that doesn't overlap that range
            becomes the end of the range nearest to it.  If the constraints leave no
            powers, the limit as it is.
    """
    reach = space.range(limit.buckets)
    if reach is None:
        return limit
    low, high = reach
    return Budget(
        limit.buckets,
        min(max(limit.lower, low), high),
        min(max(limit.upper, low), high),
    )
