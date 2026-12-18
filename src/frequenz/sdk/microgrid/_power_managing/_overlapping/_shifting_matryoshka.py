# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""A power manager implementation that uses the shifting matryoshka algorithm."""

from __future__ import annotations

import dataclasses
import logging
import typing
from collections import abc

from frequenz.quantities import Power
from typing_extensions import override

from frequenz.sdk.timeseries._base_types import Bounds

from .._base_classes import DefaultPower, Proposal
from .._shifting_matryoshka import _get_nearest_possible_power
from ._allocation import (
    EPSILON,
    Bucket,
    Budget,
    Constraints,
    circulating_power,
    nearest_zero,
    walk_order,
    watts,
)
from ._base_algorithm import BucketAlgorithm, ProposalKey, _Allocation, proposal_key

_logger = logging.getLogger(__name__)

_ReportWalk = typing.Literal["current", "positive", "negative"]
"""The walk that a state of a report comes from: the one of the current proposals,
or one in which the pool's proposals want positive or negative power."""

_SIGNED_WALKS: tuple[tuple[float, _ReportWalk], ...] = (
    (1.0, "positive"),
    (-1.0, "negative"),
)
"""The sign of the power of each walk other than the current one."""


@dataclasses.dataclass(frozen=True)
class _ProposalBounds:
    """A proposal's bounds on the total power of its pool's buckets."""

    index: int
    """The index of the proposal, from the highest priority down."""

    buckets: frozenset[Bucket]
    """The buckets of the proposal's pool."""

    lower: float
    """The lowest total power of the proposal and the proposals below it."""

    upper: float
    """The highest total power of the proposal and the proposals below it."""


@dataclasses.dataclass
class _State:
    """The state of the buckets while the proposals are walked."""

    ranges: dict[Bucket, tuple[float, float]]
    """The power each bucket can still take, after the shares placed so far."""

    budgets: list[Budget] = dataclasses.field(default_factory=list)
    """The bounds of the proposals walked so far, with what is left of them."""

    limits: list[_ProposalBounds] = dataclasses.field(default_factory=list)
    """The bounds of the proposals walked so far, as they were set."""

    top_ranges: dict[Bucket, tuple[float, float]] = dataclasses.field(
        default_factory=dict
    )
    """The range of each bucket when the first proposal with a non-zero power that
    covers it was walked."""

    shares: dict[ProposalKey, dict[Bucket, float]] = dataclasses.field(
        default_factory=dict
    )
    """The power each proposal placed in each of its buckets, in walk order."""


class OverlappingShiftingMatryoshka(BucketAlgorithm[_State]):
    """The shifting matryoshka algorithm, for pools that share components.

    When there are multiple actors trying to control the same set of components, this
    algorithm will reconcile the different proposals and calculate the target power.

    Details about the algorithm can be found in the [microgrid module documentation](https://frequenz-floss.github.io/frequenz-sdk-python/v1.0-dev/user-guide/microgrid-concepts/#frequenz.sdk.microgrid--setting-power).

    When pools share components, the proposals are walked from the highest priority
    down, as for a single pool, and each proposal's power is spread over its pool's
    buckets.  Proposals with the same priority are walked in the order of their source
    IDs, and then of their component IDs, from the highest down.

    Each proposal's bounds limit the total power of its pool's buckets, for itself and
    the proposals below it.  A proposal keeps those limits with its own power, without
    counting on the proposals below it to move their power, so that the limits hold
    once it is placed.  Buckets that no proposal has placed power in yet count with
    the power closest to 0 W in their bounds.

    A proposal fills its buckets in this order: first the buckets that lower-priority
    proposals want only in the other direction, because power there makes room for
    them, then the buckets no lower-priority proposal wants, and last the buckets that
    lower-priority proposals want in the same direction, even if others want them in
    the other direction, giving up the room of the lowest priority first.  The
    direction is that of the move from the powers closest to 0 W that keep all bounds.

    If that spread breaks a limit, the nearest spread that keeps them all is used.
    Once all proposals are placed, each proposal's power is spread over its buckets
    again, in proportion to the room the other proposals leave, without changing what
    any proposal gets, and without making more power flow from some buckets into
    others than before.

    Exclusion bounds are applied to each bucket's target power at the end, as for a
    single pool, and then the buckets move as little as they can to keep the limits
    and each proposal's total power.  When only powers inside the exclusion bounds can
    keep the limits, the limits can be broken.

    This doesn't always find the best result: a lower-priority proposal can get less
    than it could.
    """  # noqa: E501 (line too long)

    @override
    def _allocate(self) -> _Allocation:  # pylint: disable=too-many-locals
        """Allocate the proposals to the buckets.

        Returns:
            The target power of the buckets with proposals, and the power set for each
                proposal.
        """
        proposals, stops = self._walk_stops()
        state = _copy(stops[len(proposals)])
        self._respread(state, proposals)
        covered = self._covered(proposals)

        totals = _bucket_totals(state.shares.values())
        allocations: dict[Bucket, dict[str, float]] = {}
        for key, shares in state.shares.items():
            for bucket, share in shares.items():
                by_source = allocations.setdefault(bucket, {})
                by_source[key.source_id] = by_source.get(key.source_id, 0.0) + share

        unset = sorted(covered - totals.keys(), key=min)
        defaults: dict[Bucket, float] = {}
        default_space: Constraints | None = None
        if self._default_power is not DefaultPower.ZERO and unset:
            # What the proposals' bounds leave for the buckets without shares.
            default_space = Constraints(
                {bucket: state.ranges[bucket] for bucket in unset},
                self._final_budgets(state, proposals, with_shares=False),
            )
            available = default_space.range(unset)
            if available is not None:
                defaults = (
                    default_space.spread(
                        self._default_power.for_bounds(
                            Power.from_watts(available[0]),
                            Power.from_watts(available[1]),
                        ).as_watts(),
                        unset,
                    )
                    or {}
                )

        # Buckets that share a pool with other buckets get their exclusion bounds
        # applied within their system bounds, and then the buckets they share pools
        # with make up for the change.  The others get them applied as for a single
        # pool.
        sharing_a_pool = self._buckets_sharing_a_pool(proposals)
        powers: dict[Bucket, float] = {}
        preferred: dict[Bucket, float] = {}
        exclusions: dict[Bucket, tuple[float, float]] = {}
        for bucket in sorted(covered, key=min):
            bounds = self._bounds[bucket]
            if bucket in totals:
                target = totals[bucket]
                available = state.top_ranges.get(bucket, self._inclusion_range(bucket))
            elif default_space is not None and bucket in defaults:
                # No proposal sets a power, so a `MIN` or `MAX` default power is the
                # target power, within the bounds set by the proposals.
                target = defaults[bucket]
                available = default_space.box(bucket)
            else:
                # A `ZERO` default keeps the 0 W target and the system bounds, so that
                # the clamping below doesn't move it into the bounds set by the
                # proposals.
                target = 0.0
                available = self._inclusion_range(bucket)
            powers[bucket] = target
            if bucket in sharing_a_pool:
                available = self._inclusion_range(bucket)
            # Apply the exclusion bounds to the target power.
            preferred[bucket] = _get_nearest_possible_power(
                Power.from_watts(target),
                Power.from_watts(available[0]),
                Power.from_watts(available[1]),
                bounds.exclusion_bounds,
            ).as_watts()
            if (exclusion := self._exclusion_range(bucket)) is not None:
                exclusions[bucket] = exclusion
        # The shares are in walk order, so their totals go from the highest priority
        # down.
        snapped = Constraints(
            {bucket: self._inclusion_range(bucket) for bucket in powers},
            self._final_budgets(state, proposals, with_shares=True),
        ).snap(
            powers,
            preferred,
            exclusions,
            [frozenset(shares) for shares in state.shares.values()],
        )

        targets = {bucket: Power.from_watts(power) for bucket, power in snapped.items()}
        _log_allocations(targets, allocations, self._target_power)

        return _Allocation(
            targets=targets,
            allocated={
                key: Power.from_watts(sum(shares.values()))
                for key, shares in state.shares.items()
            },
        )

    @override
    def _available_bounds(
        self, buckets: tuple[Bucket, ...], priority: int
    ) -> Bounds[Power] | None:
        """Return the bounds available to an actor for a pool's buckets.

        The proposals with higher priorities fill their buckets in an order that
        depends on the direction of the powers that the lower proposals want, so the
        bounds they leave for the pool depend on the direction of the actor's own
        proposal.  The bounds cover both directions and the pool's current proposals:
        they reach from the lowest to the highest power that the higher priorities
        leave for the pool when its proposals at this priority want positive power,
        when they want negative power, and when they are as they are.

        The bounds are those before all proposals with this priority.  So proposals
        of other pools with this priority that are walked first can leave the pool less
        or more room, and then its power can be outside the bounds.

        Args:
            buckets: The buckets of the pool.
            priority: The priority of the actor.

        Returns:
            The bounds that the proposals with higher priorities leave for the pool, or
                `None` if they leave no powers that keep all of their bounds.
        """
        ranges = [
            self._constraints(state, buckets).range(buckets)
            for state in self._report_states(buckets, priority).values()
        ]
        found = [available for available in ranges if available is not None]
        if not found:
            return None
        return Bounds(
            lower=Power.from_watts(min(lower for lower, _ in found)),
            upper=Power.from_watts(max(upper for _, upper in found)),
        )

    def _report_states(
        self, buckets: tuple[Bucket, ...], priority: int
    ) -> dict[_ReportWalk, _State]:
        """Return the states of the walk that the bounds of a pool's report come from.

        Each state is the one before the first proposal with the report's priority or
        lower.

        Args:
            buckets: The buckets of the pool.
            priority: The priority of the report.

        Returns:
            The state of the walk of the current proposals, as `"current"`.  If a
                proposal with a higher priority spreads its power over several
                buckets, some of which are the pool's, then also the states of the
                walks in which the pool's proposals at this priority are replaced by
                one that wants positive power, as `"positive"`, and by one that
                wants negative power, as `"negative"`, unless the current proposals
                want only that direction.  A direction left out has the walk of the
                current proposals.
        """
        proposals, _ = self._walk_stops()
        # The current proposals set the power the pool gets, so their walk is kept
        # too: proposals of 0 W or with bounds only want neither direction, and
        # proposals that want both match neither of the walks below.
        states: dict[_ReportWalk, _State] = {"current": self._state_before(priority)}
        if not any(
            proposal.priority > priority
            and proposal.preferred_power is not None
            and len(spread := self.buckets_of(proposal.component_ids)) > 1
            and not set(spread).isdisjoint(buckets)
            for proposal in proposals
        ):
            # The direction of the pool's proposals changes no spread above them.
            return states
        pool = frozenset().union(*buckets)
        others: list[Proposal] = []
        wanted: set[bool] = set()
        for proposal in proposals:
            if proposal.component_ids != pool or proposal.priority != priority:
                others.append(proposal)
            elif proposal.preferred_power is not None and (
                power := proposal.preferred_power.as_watts()
            ):
                wanted.add(power > 0.0)
        for sign, walk in _SIGNED_WALKS:
            if wanted == {sign > 0.0}:
                # The pool's proposals want only this direction, so the walk of the
                # current proposals is the same.
                continue
            # Only the direction of the pool's proposals matters for the proposals
            # above them, so all of them are replaced by one that wants 1 W or -1 W.
            assumed = walk_order(
                [
                    *others,
                    Proposal(
                        component_ids=pool,
                        source_id="",
                        preferred_power=Power.from_watts(sign),
                        bounds=Bounds(None, None),
                        priority=priority,
                        creation_time=0.0,
                    ),
                ]
            )
            first = self._first_at_or_below(assumed, priority)
            states[walk] = self._walk(assumed, until=first)[first]
        return states

    def _nearest_zero_powers(self, buckets: set[Bucket]) -> dict[Bucket, float]:
        """Return the power of buckets that nobody places power in.

        Args:
            buckets: The buckets.

        Returns:
            The power closest to 0 W within each bucket's system bounds.
        """
        return {
            bucket: nearest_zero(*self._inclusion_range(bucket)) for bucket in buckets
        }

    def _constraints(self, state: _State, buckets: tuple[Bucket, ...]) -> Constraints:
        """Return the shares that a proposal can place in its pool's buckets.

        Args:
            state: The state of the walk.
            buckets: The buckets of the proposal's pool.

        Returns:
            The constraints on the shares: the range left in each bucket, and the
                bounds of the proposals walked so far that cover any of the buckets.
                Buckets outside the pool keep the shares placed so far, and the
                buckets without any count with the power closest to 0 W.
        """
        budgets = [
            budget for budget in state.budgets if not budget.buckets.isdisjoint(buckets)
        ]
        return Constraints(
            {bucket: state.ranges[bucket] for bucket in buckets},
            budgets,
            self._nearest_zero_powers(
                _untouched(budgets, {*_placed(state.shares), *buckets})
            ),
        )

    def _final_budgets(
        self, state: _State, proposals: list[Proposal], *, with_shares: bool
    ) -> list[Budget]:
        """Return the bounds of the proposals, after all shares are placed.

        Args:
            state: The state after the walk.
            proposals: The proposals that were walked, from the highest priority down.
            with_shares: Whether to give the bounds on the total power of the
                buckets, shares included, by adding the shares of the proposals above
                each one, or on what is left for the buckets that have no shares.

        Returns:
            A budget for each proposal's bounds.
        """
        index = {proposal_key(proposal): i for i, proposal in enumerate(proposals)}
        budgets: list[Budget] = []
        for limit in state.limits:
            shift = 0.0
            for key, shares in state.shares.items():
                if (index[key] < limit.index) == with_shares:
                    shift += _shares_within([shares], limit.buckets)
            if not with_shares:
                shift = -shift
            budgets.append(
                Budget(limit.buckets, limit.lower + shift, limit.upper + shift)
            )
        return budgets

    def _tiers(
        self, proposals: list[Proposal]
    ) -> dict[int, tuple[list[set[Bucket]], list[set[Bucket]]]]:
        """Return the order in which each proposal fills its buckets, in each direction.

        Args:
            proposals: The proposals, from the highest priority down.

        Returns:
            For each proposal with a power, by its index, and for a positive and for a
                negative power, its buckets, grouped into tiers to fill one after the
                other: the buckets that lower proposals want only in the other
                direction, the buckets they don't want, and the buckets they want in
                the same direction, by the highest priority that wants them, from the
                lowest up.
        """
        tiers: dict[int, tuple[list[set[Bucket]], list[set[Bucket]]]] = {}
        # The highest priority of the proposals below that want each bucket's power
        # positive, and negative.
        positive: dict[Bucket, int] = {}
        negative: dict[Bucket, int] = {}
        for index in reversed(range(len(proposals))):
            proposal = proposals[index]
            if proposal.preferred_power is None:
                continue
            buckets = self.buckets_of(proposal.component_ids)
            tiers[index] = (
                _order(
                    {
                        bucket: _rank(positive.get(bucket), bucket in negative)
                        for bucket in buckets
                    }
                ),
                _order(
                    {
                        bucket: _rank(negative.get(bucket), bucket in positive)
                        for bucket in buckets
                    }
                ),
            )
            power = proposal.preferred_power.as_watts()
            if power == 0.0:
                continue
            wanting = positive if power > 0 else negative
            for bucket in buckets:
                wanting[bucket] = max(
                    wanting.get(bucket, proposal.priority), proposal.priority
                )
        return tiers

    @override
    def _walk(  # pylint: disable=too-many-locals,too-many-branches
        self, proposals: list[Proposal], until: int | None = None
    ) -> dict[int, _State]:
        """Place the proposals' powers in the buckets, from the highest priority down.

        Args:
            proposals: The proposals that can be used, from the highest priority down.
            until: The index of the first proposal of a priority, to end the walk
                before it, if the states after it are not needed.

        Returns:
            A copy of the state of the buckets before the first proposal of each
                priority, and the state at the end, by the index of the proposal, up
                to the given index.
        """
        stops: dict[int, _State] = {}
        state = _State(
            ranges={bucket: self._inclusion_range(bucket) for bucket in self.buckets}
        )
        tiers = self._tiers(proposals)

        for index, proposal in enumerate(proposals):
            if index == 0 or proposals[index - 1].priority != proposal.priority:
                stops[index] = _copy(state)
                if index == until:
                    return stops
            buckets = self.buckets_of(proposal.component_ids)
            space = self._constraints(state, buckets)
            available = space.range(buckets)

            # When no powers keep the bounds above, there's no room to process this
            # proposal.
            if available is None:
                continue
            lower_bound, upper_bound = available

            resolved = _resolve_bounds(proposal, lower_bound, upper_bound)
            if resolved is None:
                continue
            proposal_lower, proposal_upper = resolved

            # The proposal's bounds limit the total power of its buckets, for itself
            # and the proposals below it.
            lower_bound = max(lower_bound, proposal_lower)
            upper_bound = min(upper_bound, proposal_upper)
            if proposal.bounds.lower is not None or proposal.bounds.upper is not None:
                members = frozenset(buckets)
                state.budgets.append(Budget(members, lower_bound, upper_bound))
                state.limits.append(
                    _ProposalBounds(index, members, lower_bound, upper_bound)
                )
                if proposal.preferred_power is not None:
                    # The new budget limits the shares too.
                    space = self._constraints(state, buckets)

            if proposal.preferred_power is None:
                continue
            power = proposal.preferred_power.as_watts()

            # For each bucket, hold on to the range available to the first proposal
            # with a non-zero power that covers it, for use when applying the
            # exclusion bounds to the target power at the end.
            if power != 0.0:
                for bucket in buckets:
                    if bucket not in state.top_ranges:
                        state.top_ranges[bucket] = _bucket_range(state, bucket)

            # Clamp the proposal power to its available bounds, and spread it over the
            # buckets.
            power = min(max(power, lower_bound), upper_bound)
            shares = space.spread(power, buckets, *tiers[index])
            if shares is None:
                continue

            # Shift the available bounds by the shares, and add the shares to the
            # target power (aka shift in the opposite direction).
            for bucket, share in shares.items():
                bucket_lower, bucket_upper = state.ranges[bucket]
                state.ranges[bucket] = (bucket_lower - share, bucket_upper - share)
            state.budgets = [_consume(budget, shares) for budget in state.budgets]
            state.shares[proposal_key(proposal)] = shares
        # The walk is done, so the state is not changed any more.
        stops[len(proposals)] = state
        return stops

    def _respread(  # pylint: disable=too-many-locals
        self, state: _State, proposals: list[Proposal]
    ) -> None:
        """Spread each proposal's power over its buckets again, more evenly.

        From the highest priority down, each proposal's power is spread over its
        buckets in proportion to the room the other proposals leave there, keeping
        what every proposal gets and the bounds of all proposals.

        Args:
            state: The state after the walk.
            proposals: The proposals that were walked, from the highest priority down.
        """
        index = {proposal_key(proposal): i for i, proposal in enumerate(proposals)}
        placed = _placed(state.shares)
        for key, shares in state.shares.items():
            if len(shares) < 2:
                continue
            others = {
                other: other_shares
                for other, other_shares in state.shares.items()
                if other != key
            }
            power = sum(shares.values())
            ranges: dict[Bucket, tuple[float, float]] = {}
            kept: dict[Bucket, tuple[float, float]] = {}
            for bucket, current in shares.items():
                lower, upper = self._inclusion_range(bucket)
                used = sum(other.get(bucket, 0.0) for other in others.values())
                lower, upper = lower - used, upper - used
                ranges[bucket] = (lower, upper)
                # Against the proposal's direction, a bucket's total moves at most to
                # 0 W, so that no power flows from one bucket into another.
                if power >= 0.0:
                    lower = max(lower, min(current, -used))
                if power <= 0.0:
                    upper = min(upper, max(current, -used))
                kept[bucket] = (lower, upper)
            budgets = [
                Budget(
                    limit.buckets,
                    limit.lower - used,
                    limit.upper - used,
                )
                for limit in state.limits
                if limit.index <= index[key] and not limit.buckets.isdisjoint(shares)
                for used in [
                    _shares_within(
                        (
                            other_shares
                            for other, other_shares in others.items()
                            if index[other] >= limit.index
                        ),
                        limit.buckets,
                    )
                ]
            ]
            untouched_powers = self._nearest_zero_powers(_untouched(budgets, placed))
            spread = Constraints(ranges, budgets, untouched_powers).spread(
                power, list(shares)
            )
            if (
                spread is not None
                and _shares_circulating_power([spread, *others.values()])
                > _shares_circulating_power([shares, *others.values()]) + EPSILON
            ):
                # The new spread makes some buckets charge from others more than the
                # walk did, so it is spread again without moving any bucket's total
                # further against the proposal's direction than 0 W.
                spread = Constraints(kept, budgets, untouched_powers).spread(
                    power, list(shares)
                )
            if spread is not None:
                state.shares[key] = spread


def _log_allocations(
    targets: dict[Bucket, Power],
    allocations: dict[Bucket, dict[str, float]],
    last: dict[Bucket, Power],
) -> None:
    """Log the allocations of the buckets whose target power changed, in one line.

    Each bucket is logged in the format of the single-pool algorithm, and the buckets
    are separated by semicolons.

    Args:
        targets: The new target power of each bucket.
        allocations: The power each source placed in each bucket.
        last: The last target power of each bucket.
    """
    changed: list[str] = []
    for bucket, target in targets.items():
        if not (placed := allocations.get(bucket)) or last.get(bucket) == target:
            continue
        powers = {
            source_id: str(Power.from_watts(share))
            for source_id, share in placed.items()
        }
        changed.append(f"{sorted(bucket)}: {powers}, target power: {target}")
    if changed:
        _logger.info(
            "PowerManager allocations for component IDs: %s", "; ".join(changed)
        )


def _copy(state: _State) -> _State:
    """Return a copy of the state of a walk, that the walk doesn't change.

    Args:
        state: The state.

    Returns:
        The copy.
    """
    return _State(
        ranges=dict(state.ranges),
        budgets=list(state.budgets),
        limits=list(state.limits),
        top_ranges=dict(state.top_ranges),
        shares=dict(state.shares),
    )


def _placed(shares: dict[ProposalKey, dict[Bucket, float]]) -> set[Bucket]:
    """Return the buckets that proposals placed power in.

    Args:
        shares: The shares of the proposals.

    Returns:
        The buckets with a share of any proposal.
    """
    return {bucket for by_bucket in shares.values() for bucket in by_bucket}


def _untouched(
    budgets: abc.Iterable[Budget], placed: abc.Container[Bucket]
) -> set[Bucket]:
    """Return the buckets of some budgets that nobody places power in.

    Args:
        budgets: The budgets.
        placed: The buckets that have power placed in them, or will have.

    Returns:
        The buckets of the budgets that are not placed.
    """
    return {
        bucket
        for budget in budgets
        for bucket in budget.buckets
        if bucket not in placed
    }


def _bucket_totals(
    shares: abc.Iterable[abc.Mapping[Bucket, float]],
) -> dict[Bucket, float]:
    """Return the total of the shares in each bucket.

    Args:
        shares: The shares of some proposals.

    Returns:
        The sum of the shares in each bucket that has any.
    """
    totals: dict[Bucket, float] = {}
    for by_bucket in shares:
        for bucket, share in by_bucket.items():
            totals[bucket] = totals.get(bucket, 0.0) + share
    return totals


def _shares_circulating_power(
    shares: abc.Iterable[abc.Mapping[Bucket, float]],
) -> float:
    """Return the power that flows between the buckets with the shares of proposals.

    The shares are summed per bucket first, so shares that cancel out in a bucket
    make no power flow.

    Args:
        shares: The shares of some proposals.

    Returns:
        The power that flows between the buckets, charging some from others, with
            the total of the shares in each bucket.
    """
    return circulating_power(_bucket_totals(shares).values())


def _shares_within(
    shares: abc.Iterable[abc.Mapping[Bucket, float]], buckets: abc.Set[Bucket]
) -> float:
    """Return the sum of the shares of some proposals in some buckets.

    Args:
        shares: The shares of the proposals.
        buckets: The buckets to count.

    Returns:
        The sum of the shares in the given buckets.
    """
    return sum(
        share
        for by_bucket in shares
        for bucket, share in by_bucket.items()
        if bucket in buckets
    )


def _rank(
    same_direction_priority: int | None, other_direction: bool
) -> tuple[int, int]:
    """Return the rank of a bucket in the order in which a proposal fills its buckets.

    Args:
        same_direction_priority: The highest priority of the lower proposals that
            want the bucket in the same direction as the proposal, if any does.
        other_direction: Whether any lower proposal wants it in the other direction.

    Returns:
        The rank: lower ranks are filled first.
    """
    if same_direction_priority is not None:
        return (2, same_direction_priority)
    return (0, 0) if other_direction else (1, 0)


def _order(ranks: dict[Bucket, tuple[int, int]]) -> list[set[Bucket]]:
    """Group buckets into tiers by their rank.

    Args:
        ranks: The rank of each bucket.

    Returns:
        The buckets of each rank, from the lowest rank up.
    """
    return [
        {bucket for bucket, rank in ranks.items() if rank == tier}
        for tier in sorted(set(ranks.values()))
    ]


def _bucket_range(state: _State, bucket: Bucket) -> tuple[float, float]:
    """Return the range of a bucket, limited by the bounds of its own pools.

    Args:
        state: The state of the walk.
        bucket: The bucket.

    Returns:
        The bucket's remaining range, within the budgets that cover only it.
    """
    lower, upper = state.ranges[bucket]
    for budget in state.budgets:
        if budget.buckets == {bucket}:
            lower, upper = max(lower, budget.lower), min(upper, budget.upper)
    return lower, upper


def _consume(budget: Budget, shares: dict[Bucket, float]) -> Budget:
    """Use up a budget by the shares placed in its buckets.

    Args:
        budget: The budget.
        shares: The shares placed in some buckets.

    Returns:
        What is left of the budget.
    """
    used = _shares_within([shares], budget.buckets)
    if used == 0.0:
        return budget
    return Budget(budget.buckets, budget.lower - used, budget.upper - used)


def _resolve_bounds(
    proposal: Proposal, lower_bound: float, upper_bound: float
) -> tuple[float, float] | None:
    """Return a proposal's bounds, fitted to the available bounds.

    Args:
        proposal: The proposal.
        lower_bound: The lower available bound.
        upper_bound: The upper available bound.

    Returns:
        The proposal's bounds, or `None` if they don't make sense.
    """
    # Bounds the proposal leaves open are taken from the currently available bounds,
    # unless the bound the proposal does set is already past them, in which case the
    # proposal collapses to that single value.
    proposal_lower = watts(proposal.bounds.lower)
    proposal_upper = watts(proposal.bounds.upper)
    if proposal_lower is None:
        if proposal_upper is None:
            proposal_lower = lower_bound
            proposal_upper = upper_bound
        elif proposal_upper < lower_bound:
            proposal_lower = proposal_upper
        else:
            proposal_lower = lower_bound
    elif proposal_upper is None:
        if proposal_lower > upper_bound:
            proposal_upper = proposal_lower
        else:
            proposal_upper = upper_bound

    # Make sure that if the proposal specified bounds, they make sense.
    if proposal_upper < proposal_lower:
        return None

    # If the proposal bounds are outside the available bounds, we need to adjust the
    # proposal bounds to fit within the available bounds.
    if proposal_lower >= upper_bound:
        return upper_bound, upper_bound
    if proposal_upper <= lower_bound:
        return lower_bound, lower_bound
    return proposal_lower, proposal_upper
