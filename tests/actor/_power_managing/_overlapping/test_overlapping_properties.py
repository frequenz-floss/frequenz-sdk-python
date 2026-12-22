# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Property tests for proposals from pools that share components."""

import itertools
import math
import typing
from collections import abc
from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power
from hypothesis import example, given, settings
from hypothesis import strategies as st

from frequenz.sdk import timeseries
from frequenz.sdk.microgrid._power_managing import _bounds
from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower, Proposal
from frequenz.sdk.microgrid._power_managing._overlapping._allocation import (
    Bucket,
    Budget,
    Constraints,
)
from frequenz.sdk.microgrid._power_managing._overlapping._base_algorithm import (
    BucketAlgorithm,
    proposal_key,
)
from frequenz.sdk.microgrid._power_managing._overlapping._matryoshka import (
    OverlappingMatryoshka,
)
from frequenz.sdk.microgrid._power_managing._overlapping._shifting_matryoshka import (
    OverlappingShiftingMatryoshka,
)
from frequenz.sdk.timeseries import _base_types


def _system_bounds(
    lower: float, upper: float, exclusion: tuple[float, float]
) -> _base_types.SystemBounds:
    return _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(lower), upper=Power.from_watts(upper)
        ),
        exclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(exclusion[0]), upper=Power.from_watts(exclusion[1])
        ),
    )


_Kind = tuple[float, float, float, float]
"""A component's lowest and highest power, and its exclusion bounds."""

_Case = tuple[
    dict[ComponentId, _Kind],
    DefaultPower,
    list[tuple[int, frozenset[ComponentId], float | None, tuple[float | None, ...]]],
]


@st.composite
def _components(draw: st.DrawFn, kinds: tuple[str, ...]) -> dict[ComponentId, _Kind]:
    """Draw 2 to 4 components of the given kinds.

    Kinds: `battery` (both directions, with or without exclusion bounds), `full` and
    `empty` (batteries that can go in one direction only), `pv` (one-sided, negative),
    `load` (a minimum load above 0 W) and `ev` (exclusion bounds from 0 W up).
    """
    components: dict[ComponentId, _Kind] = {}
    for index in range(draw(st.integers(2, 4))):
        size = draw(st.sampled_from([50.0, 100.0, 200.0]))
        kind = draw(st.sampled_from(kinds))
        if kind == "battery":
            gap = draw(st.sampled_from([0.0, 5.0, 10.0]))
            bounds = (-size, size, -gap, gap)
        elif kind == "full":
            bounds = (-size, 0.0, 0.0, 0.0)
        elif kind == "empty":
            bounds = (0.0, size, 0.0, 0.0)
        elif kind == "pv":
            bounds = (-size, 0.0, 0.0, 0.0)
        elif kind == "load":
            bounds = (10.0, size, 0.0, 0.0)
        else:
            bounds = (0.0, size, 0.0, draw(st.sampled_from([0.0, 20.0])))
        components[ComponentId(index + 1)] = bounds
    return components


@st.composite
def _cases(  # pylint: disable=too-many-locals
    draw: st.DrawFn, kinds: tuple[str, ...], ties: bool = False
) -> _Case:
    """Draw components, nested, crossing or random pools, and proposals."""
    components = draw(_components(kinds))
    ids = sorted(components)
    layout = draw(st.sampled_from(["nested", "crossing", "random"]))
    if layout == "nested":
        pools = [frozenset(ids[:size]) for size in range(1, len(ids) + 1)]
    elif layout == "crossing":
        pools = [frozenset(ids[i : i + 2]) for i in range(len(ids) - 1)]
        pools.append(frozenset(ids))
    else:
        pools = [
            frozenset(draw(st.lists(st.sampled_from(ids), min_size=1, unique=True)))
            for _ in range(3)
        ]
    count = draw(st.integers(2, 5))
    priorities = draw(
        st.lists(st.integers(1, 3 if ties else 20), min_size=count, max_size=count)
        if ties
        else st.lists(st.integers(1, 20), min_size=count, max_size=count, unique=True)
    )
    proposals = []
    for priority in sorted(priorities, reverse=True):
        pool = draw(st.sampled_from(pools))
        low = sum(components[component][0] for component in pool)
        high = sum(components[component][1] for component in pool)
        span = max(high - low, 10.0)
        value = st.floats(low - 0.2 * span, high + 0.2 * span).map(
            lambda x: round(x, 1)
        )
        bounds: tuple[float | None, ...] = (None, None)
        shape = draw(st.sampled_from(["none", "both", "lower", "upper"]))
        if shape == "both":
            first, second = draw(value), draw(value)
            bounds = (min(first, second), max(first, second))
        elif shape == "lower":
            bounds = (draw(value), None)
        elif shape == "upper":
            bounds = (None, draw(value))
        power = draw(
            st.none()
            | st.floats(low - 0.5 * span, high + 0.5 * span).map(lambda x: round(x, 1))
        )
        proposals.append((priority, pool, power, bounds))
    return components, draw(st.sampled_from(list(DefaultPower))), proposals


def _algorithm(
    case: _Case,
    algorithm_type: type[BucketAlgorithm[typing.Any]],
    reverse: bool = False,
) -> BucketAlgorithm[typing.Any]:
    """Return an algorithm with the case's pools, bounds and proposals."""
    components, default_power, proposals = case
    algorithm = algorithm_type(timedelta(seconds=60.0), default_power)
    for _, pool, _, _ in proposals:
        algorithm.add_pool(pool)
    for bucket in algorithm.buckets:
        algorithm.update_bounds(
            bucket,
            _system_bounds(
                sum(components[component][0] for component in bucket),
                sum(components[component][1] for component in bucket),
                (
                    sum(components[component][2] for component in bucket),
                    sum(components[component][3] for component in bucket),
                ),
            ),
        )
    # Proposals with the same pool, priority and source replace each other, so only
    # the first one is sent.
    order: dict[tuple[frozenset[ComponentId], int, str], int] = {}
    for number, (priority, pool, _, _) in enumerate(proposals):
        order.setdefault((pool, priority, f"actor-{number % 2}"), number)
    numbers = sorted(order.values(), reverse=reverse)
    for number in numbers:
        priority, pool, power, bounds = proposals[number]
        algorithm.update_proposal(
            Proposal(
                component_ids=pool,
                source_id=f"actor-{number % 2}",
                preferred_power=None if power is None else Power.from_watts(power),
                bounds=timeseries.Bounds(
                    None if bounds[0] is None else Power.from_watts(bounds[0]),
                    None if bounds[1] is None else Power.from_watts(bounds[1]),
                ),
                priority=priority,
                creation_time=0.0,
            )
        )
    return algorithm


def _targets(algorithm: BucketAlgorithm[typing.Any]) -> dict[Bucket, float]:
    """Return the targets of the algorithm in watts."""
    return {
        bucket: power.as_watts()
        for bucket, power in algorithm.calculate_targets().items()
    }


def _buckets_without_multi_bucket_proposals(
    algorithm: BucketAlgorithm[typing.Any], proposals: list[Proposal]
) -> set[Bucket]:
    """Return the buckets that no proposal for a pool of several buckets covers.

    They get the targets that the single-pool algorithms would set, which can be
    outside the inclusion bounds and the proposals' bounds in some cases.  Buckets
    without proposals count too.
    """
    return {
        bucket
        for bucket in algorithm.buckets
        if all(
            len(algorithm.buckets_of(proposal.component_ids)) == 1
            for proposal in proposals
            if bucket in algorithm.buckets_of(proposal.component_ids)
        )
    }


def _check_targets(
    algorithm: BucketAlgorithm[typing.Any],
    targets: dict[Bucket, float],
    single: abc.Set[Bucket] = frozenset(),
    zero: abc.Set[Bucket] = frozenset(),
) -> None:
    """Check that the targets are within the inclusion and outside the exclusion bounds.

    Args:
        algorithm: The algorithm.
        targets: The targets.
        single: Buckets with targets from the single-pool algorithms, which are not
            checked.
        zero: Buckets that may get 0 W outside their inclusion bounds.
    """
    # pylint: disable=protected-access
    for bucket, target in targets.items():
        if bucket in single:
            continue
        low, high = algorithm._inclusion_range(bucket)
        exclusion = algorithm._exclusion_bounds(bucket)
        # As for a single pool, a bucket gets 0 W when the bounds left for it are
        # inside its exclusion bounds.
        if exclusion is not None and target == 0.0:
            continue
        if not (bucket in zero and target == 0.0):
            assert low - 1e-6 <= target <= high + 1e-6, (bucket, target)
        if exclusion is not None and abs(target) > 1e-6:
            assert not (
                exclusion.lower.as_watts() + 1e-6
                < target
                < exclusion.upper.as_watts() - 1e-6
            ), (bucket, target)
    # pylint: enable=protected-access


def _sides(
    algorithm: BucketAlgorithm[typing.Any], bucket: Bucket
) -> list[tuple[float, float]]:
    """Return the parts of a bucket's range outside its exclusion bounds."""
    # pylint: disable=protected-access
    low, high = algorithm._inclusion_range(bucket)
    exclusion = algorithm._exclusion_bounds(bucket)
    # pylint: enable=protected-access
    if exclusion is None:
        return [(low, high)]
    lower, upper = exclusion.lower.as_watts(), exclusion.upper.as_watts()
    sides = [(low, min(high, lower)), (max(low, upper), high)]
    return [(first, second) for first, second in sides if first <= second]


def _can_keep_budgets(
    algorithm: BucketAlgorithm[typing.Any],
    budgets: list[Budget],
    fixed: dict[Bucket, float],
    exclusion: bool,
) -> bool:
    """Return whether powers within the buckets' bounds can keep all budgets.

    Args:
        algorithm: The algorithm.
        budgets: The budgets.
        fixed: Buckets with a fixed power.
        exclusion: Whether the powers must also be outside the exclusion bounds.
            Powers of 0 W, which exclusion bounds allow, are left out.

    Returns:
        Whether some powers within the buckets' bounds keep all budgets.
    """
    if any(
        budget.buckets <= fixed.keys()
        and not _within_budget(budget, _total(fixed, budget.buckets))
        for budget in budgets
    ):
        return False
    buckets = sorted(
        {bucket for budget in budgets for bucket in budget.buckets} - fixed.keys(),
        key=min,
    )
    # pylint: disable=protected-access
    choices = (
        itertools.product(*(_sides(algorithm, bucket) for bucket in buckets))
        if exclusion
        else [[algorithm._inclusion_range(bucket) for bucket in buckets]]
    )
    # pylint: enable=protected-access
    for choice in choices:
        space = Constraints(dict(zip(buckets, choice)), budgets, fixed)
        if space.range(buckets) is not None:
            return True
    return False


def _total(targets: dict[Bucket, float], buckets: abc.Iterable[Bucket]) -> float:
    """Return the total target of some buckets."""
    return sum(targets[bucket] for bucket in buckets)


def _within_budget(budget: Budget, total: float) -> bool:
    """Return whether a total is within a budget, to a relative tolerance."""
    # Open ends of the budget are infinite, and don't count for the tolerance.
    tolerance = 1e-6 * max(
        [
            1.0,
            *(
                abs(edge)
                for edge in (budget.lower, budget.upper)
                if math.isfinite(edge)
            ),
        ]
    )
    return budget.lower - tolerance <= total <= budget.upper + tolerance


@given(_cases(("battery", "full", "empty", "load")))
@example(
    # The bounds at priority 3 make the 0 W at priority 2 a 1 W over buckets 1 and 3,
    # and the bounds at priority 1 keep the 0.5 W that bucket 1 got.  Moving bucket 1
    # out of its exclusion bounds keeps them only if bucket 2 crosses its own too.
    (
        {
            ComponentId(1): (-50.0, 50.0, -5.0, 5.0),
            ComponentId(2): (-50.0, 50.0, -5.0, 5.0),
            ComponentId(3): (0.0, 50.0, 0.0, 0.0),
        },
        DefaultPower.ZERO,
        [
            (3, frozenset({ComponentId(1), ComponentId(3)}), None, (1.0, None)),
            (2, frozenset({ComponentId(1), ComponentId(3)}), 0.0, (0.0, 0.0)),
            (1, frozenset({ComponentId(1), ComponentId(2)}), None, (0.0, 0.0)),
        ],
    )
)
@settings(max_examples=400, deadline=None)
def test_shifting_bounds_kept(case: _Case) -> None:  # pylint: disable=too-many-locals
    """Each proposal's bounds hold, and targets stay within their buckets' bounds."""
    algorithm = _algorithm(case, OverlappingShiftingMatryoshka)
    assert isinstance(algorithm, OverlappingShiftingMatryoshka)
    rounded: list[dict[Bucket, float]] = []
    snap = Constraints.snap

    def record(
        space: Constraints, powers: dict[Bucket, float], *args: typing.Any
    ) -> dict[Bucket, float]:
        rounded.append(dict(powers))
        return snap(space, powers, *args)

    with mock.patch.object(Constraints, "snap", record):
        targets = _targets(algorithm)
    # pylint: disable=protected-access
    ready = algorithm._ready_proposals()
    single = _buckets_without_multi_bucket_proposals(algorithm, ready)
    _check_targets(algorithm, targets, single)

    state = algorithm._walk(ready)[len(ready)]
    algorithm._respread(state, ready)
    budgets = algorithm._final_budgets(state, ready, with_shares=True)
    index = {proposal_key(proposal): i for i, proposal in enumerate(ready)}
    used = {bucket for shares in state.shares.values() for bucket in shares}
    for limit in state.limits:
        below = [
            share
            for key, shares in state.shares.items()
            if index[key] >= limit.index
            for bucket, share in shares.items()
            if bucket in limit.buckets
        ]
        # A limit is kept with the shares of its proposal and the ones below, once
        # any of them placed power in its buckets.  Buckets without shares count at
        # their power closest to 0 W.
        untouched = algorithm._nearest_zero_powers(set(limit.buckets) - used)
        if below:
            total = sum(below) + sum(untouched.values())
            assert limit.lower - 1e-6 <= total <= limit.upper + 1e-6
    # pylint: enable=protected-access

    # Rounding out of the exclusion bounds keeps the limits that the powers before
    # it keep, if that is possible.
    if not rounded:
        return
    assert len(rounded) == 1
    powers = rounded[0]
    # Buckets that only single-bucket pools cover are rounded as for a single pool.
    kept = [
        budget
        for budget in budgets
        if budget.buckets <= powers.keys()
        and not budget.buckets <= single
        and _within_budget(budget, _total(powers, budget.buckets))
    ]
    if not all(
        _within_budget(budget, _total(targets, budget.buckets)) for budget in kept
    ):
        assert not _can_keep_budgets(algorithm, kept, {}, exclusion=True)


def _placed_first(  # pylint: disable=too-many-locals
    algorithm: BucketAlgorithm[typing.Any],
    ready: list[Proposal],
    candidates: list[Proposal],
    targets: dict[Bucket, float],
    last: int,
) -> tuple[dict[Bucket, float], list[Budget]]:
    """Return what the proposals placed before a proposal's bounds bind have set.

    The bounds of the proposal at walk position `last` bind once the first proposal
    with a power below it is placed.  A proposal is placed only after the lower
    proposals that set buckets of its pool.  So the proposals placed before the bounds
    bind are those up to `last` that don't wait for a proposal below `last`, directly
    or through others.

    Args:
        algorithm: The matryoshka algorithm.
        ready: The proposals, in walk order.
        candidates: The proposals with a power that the walk uses, in walk order.
        targets: The targets.
        last: The walk position of the proposal with the bounds.

    Returns:
        The powers that the proposals for a single bucket among them set, by bucket,
            and the total powers of the pools of the others, as budgets, because
            those are spread over their buckets only at the end.
    """
    position = {id(proposal): number for number, proposal in enumerate(ready)}
    pools = {
        id(proposal): set(algorithm.buckets_of(proposal.component_ids))
        for proposal in candidates
    }
    # A bucket's power belongs to the lowest proposal with a power that covers it.
    owner = {
        bucket: id(proposal)
        for proposal in candidates
        for bucket in pools[id(proposal)]
    }
    own = {
        key: {bucket for bucket in pool if owner[bucket] == key}
        for key, pool in pools.items()
    }
    after = {
        key: {owner[bucket] for bucket in pool} - {key} for key, pool in pools.items()
    }
    first: set[int] = set()
    # The lower proposals a proposal waits for come later in the walk.
    for proposal in reversed(candidates):
        key = id(proposal)
        if position[key] <= last and after[key] <= first:
            first.add(key)
    powers: dict[Bucket, float] = {}
    totals: list[Budget] = []
    for key in first:
        if not own[key]:
            continue
        if len(pools[key]) == 1:
            powers.update({bucket: targets[bucket] for bucket in own[key]})
        else:
            total = _total(targets, pools[key])
            totals.append(Budget(frozenset(pools[key]), total, total))
    return powers, totals


@given(_cases(("battery", "pv", "load", "ev")))
@example(
    # Bucket 2 is moved out of its exclusion bounds to 5 W, so that bucket 1 can't
    # make up for it and priority 3's bounds break.  Priority 1's buckets can't keep
    # them either, because bucket 4 takes at least 10 W, so the limits are moved to
    # what the powers allow, instead of bucket 4 getting 0 W.
    (
        {
            ComponentId(1): (-50.0, 50.0, -0.0, 0.0),
            ComponentId(2): (-50.0, 50.0, -5.0, 5.0),
            ComponentId(3): (0.0, 50.0, 0.0, 0.0),
            ComponentId(4): (10.0, 50.0, 0.0, 0.0),
        },
        DefaultPower.ZERO,
        [
            (5, frozenset({ComponentId(1), ComponentId(2)}), None, (None, None)),
            (4, frozenset({ComponentId(2), ComponentId(3)}), None, (1.0, 5.0)),
            (3, frozenset(map(ComponentId, (1, 2, 3, 4))), None, (None, -36.0)),
            (2, frozenset({ComponentId(1), ComponentId(2)}), 0.0, (None, None)),
            (1, frozenset({ComponentId(3), ComponentId(4)}), 0.0, (None, None)),
        ],
    )
)
@example(
    # Priority 3's bounds for buckets 1 and 3 alone are moved out of their exclusion
    # bounds, to at most -5 W, so priority 2's bounds can't be kept with them, and
    # priority 1 is not used, as for a single pool.
    (
        {
            ComponentId(1): (-50.0, 50.0, -0.0, 0.0),
            ComponentId(2): (-50.0, 0.0, 0.0, 0.0),
            ComponentId(3): (-50.0, 50.0, -5.0, 5.0),
        },
        DefaultPower.MIN,
        [
            (3, frozenset({ComponentId(1), ComponentId(3)}), None, (None, 0.0)),
            (2, frozenset(map(ComponentId, (1, 2, 3))), None, (0.0, None)),
            (1, frozenset({ComponentId(2)}), None, (0.0, None)),
        ],
    )
)
@settings(max_examples=400, deadline=None)
def test_matryoshka_bounds_kept(case: _Case) -> None:  # pylint: disable=too-many-locals
    """Each proposal's bounds hold when they can be kept with the bounds above them."""
    algorithm = _algorithm(case, OverlappingMatryoshka)
    assert isinstance(algorithm, OverlappingMatryoshka)
    targets = _targets(algorithm)

    # pylint: disable=protected-access
    ready = algorithm._ready_proposals()
    # The proposals with a power that the walk uses.
    candidates = [
        candidate.proposal
        for candidate in algorithm._walk(ready)[len(ready)].candidates
        if candidate.proposal is not None
    ]
    owned = {
        bucket
        for proposal in candidates
        for bucket in algorithm.buckets_of(proposal.component_ids)
    }
    # A default power of 0 W stays 0 W, even outside the bounds.
    zero = (
        set(algorithm.buckets) - owned
        if algorithm._default_power is DefaultPower.ZERO
        else set()
    )
    single = _buckets_without_multi_bucket_proposals(algorithm, ready)
    _check_targets(algorithm, targets, single, zero)
    fixed = {bucket: 0.0 for bucket in zero}
    budgets: list[Budget] = []
    for number, proposal in enumerate(ready):
        buckets = algorithm.buckets_of(proposal.component_ids)
        low, high = proposal.bounds.lower, proposal.bounds.upper
        if low is None and high is None:
            continue
        lower = -math.inf if low is None else low.as_watts()
        upper = math.inf if high is None else high.as_watts()
        # As for a single pool, a proposal's bounds are checked against the bounds of
        # its own buckets, even of those that stay at 0 W.
        others = {
            bucket: power for bucket, power in fixed.items() if bucket not in buckets
        }
        # The bounds a proposal leaves open are those its pool can reach.
        reach = Constraints(
            {
                bucket: algorithm._inclusion_range(bucket)
                for bucket in algorithm.buckets
                if bucket not in others
            },
            budgets,
            others,
        ).range(buckets)
        if reach is None:
            break
        if (
            _bounds.check_exclusion_bounds_overlap(
                Power.from_watts(reach[0] if low is None else lower),
                Power.from_watts(reach[1] if high is None else upper),
                (
                    algorithm._exclusion_bounds(buckets[0])
                    if len(buckets) == 1
                    else algorithm._total_exclusion_bounds(buckets)
                ),
            )
            is _bounds.ExclusionOverlap.BOTH
        ):
            # Bounds inside the exclusion bounds are not used.
            continue
        if len(buckets) == 1 and max(lower, reach[0]) <= min(upper, reach[1]):
            # As for a single pool, the bounds of a single bucket are moved out of its
            # exclusion bounds, unless the bounds above can't be kept with that.
            adjusted = _bounds.adjust_exclusion_bounds(
                Power.from_watts(max(lower, reach[0])),
                Power.from_watts(min(upper, reach[1])),
                algorithm._exclusion_bounds(buckets[0]),
            )
            if adjusted[0].as_watts() <= reach[1] + 1e-6 and reach[0] - 1e-6 <= (
                adjusted[1].as_watts()
            ):
                lower, upper = adjusted[0].as_watts(), adjusted[1].as_watts()
        budget = Budget(frozenset(buckets), lower, upper)
        budgets.append(budget)
        if not _can_keep_budgets(algorithm, budgets, others, exclusion=True):
            # These bounds can't be kept with the ones above, outside the exclusion
            # bounds, so neither they nor the ones below are checked.  As for a
            # single pool, bounds of a bucket that the exclusion bounds cut off from
            # the bounds above are not used.
            break
        if not set(buckets) <= targets.keys() or set(buckets) <= single:
            continue
        # The bounds of a proposal limit the proposals below it, so they bind from
        # when the first of them is placed, or the default powers are.  They hold if
        # they can be kept with what the proposals placed before that have set.
        powers, totals = _placed_first(algorithm, ready, candidates, targets, number)
        if not _can_keep_budgets(
            algorithm, [*totals, *budgets], {**fixed, **powers}, exclusion=True
        ):
            continue
        # Exclusion bounds are best effort: the proposals are placed one after the
        # other, and an earlier one doesn't leave room for the exclusion bounds of
        # the buckets placed after it.  So the bounds can be broken when a bucket of
        # theirs, or of a pool below them that shares one, has exclusion bounds.
        placed = set(buckets).union(
            *(
                algorithm.buckets_of(other.component_ids)
                for other in ready[number:]
                if not set(algorithm.buckets_of(other.component_ids)).isdisjoint(
                    buckets
                )
            )
        )
        assert _within_budget(budget, _total(targets, buckets)) or any(
            algorithm._exclusion_bounds(bucket) is not None for bucket in placed
        ), (proposal, targets)


@given(_cases(("battery", "full", "load"), ties=True))
@settings(max_examples=200, deadline=None)
def test_shifting_order_of_equal_priorities(case: _Case) -> None:
    """The targets don't depend on the order the proposals were sent in."""
    first = _targets(_algorithm(case, OverlappingShiftingMatryoshka))
    second = _targets(_algorithm(case, OverlappingShiftingMatryoshka, reverse=True))
    assert first.keys() == second.keys()
    for bucket, target in first.items():
        assert target == pytest.approx(second[bucket], abs=1e-6)


@given(_cases(("battery", "pv", "ev"), ties=True))
@settings(max_examples=200, deadline=None)
def test_matryoshka_order_of_equal_priorities(case: _Case) -> None:
    """The targets don't depend on the order the proposals were sent in."""
    first = _targets(_algorithm(case, OverlappingMatryoshka))
    second = _targets(_algorithm(case, OverlappingMatryoshka, reverse=True))
    assert first.keys() == second.keys()
    for bucket, target in first.items():
        assert target == pytest.approx(second[bucket], abs=1e-6)


@given(_cases(("full", "empty", "pv", "load")))
@settings(max_examples=200, deadline=None)
def test_matryoshka_reported_edges_are_reachable(case: _Case) -> None:
    """An actor that proposes either edge of its reported bounds gets that power.

    The bounds are for the pool's own power, so this holds for the proposals that set
    all buckets of their pool.  The components have no exclusion bounds, which can
    move the powers placed.
    """
    algorithm = _algorithm(case, OverlappingMatryoshka)
    # pylint: disable=protected-access
    ready = algorithm._ready_proposals()
    candidates = [
        candidate.proposal
        for candidate in algorithm._walk(ready)[len(ready)].candidates
        if candidate.proposal is not None
    ]
    # pylint: enable=protected-access
    for number, proposal in enumerate(candidates):
        pool, priority = proposal.component_ids, proposal.priority
        buckets = set(algorithm.buckets_of(pool))
        # A lower proposal that covers a bucket of the pool sets its power there.
        if any(
            not buckets.isdisjoint(algorithm.buckets_of(other.component_ids))
            for other in candidates[number + 1 :]
        ):
            continue
        bounds = algorithm.get_status(pool, priority).bounds
        if bounds is None:
            continue
        assert bounds.lower <= bounds.upper, bounds
        for edge in (bounds.lower, bounds.upper):
            moved = _algorithm(case, OverlappingMatryoshka)
            moved.update_proposal(
                Proposal(
                    component_ids=pool,
                    source_id=proposal.source_id,
                    preferred_power=edge,
                    bounds=proposal.bounds,
                    priority=priority,
                    creation_time=0.0,
                )
            )
            moved.calculate_targets()
            report = moved.get_status(pool, priority)
            assert report.allocated_power is not None
            assert report.allocated_power.as_watts() == pytest.approx(
                edge.as_watts(), abs=1e-6
            ), (proposal, bounds, report.allocated_power)


@given(_cases(("battery", "full", "empty", "load")))
@example(
    # Priority 2's bounds get the lowest total that priority 3's bounds leave, 0 W,
    # which the solver finds a few femtowatts below it, so that bucket 1's range,
    # narrowed by both, is the wrong way round.
    (
        {
            ComponentId(1): (0.0, 50.0, 0.0, 0.0),
            ComponentId(2): (10.0, 100.0, 0.0, 0.0),
        },
        DefaultPower.ZERO,
        [
            (3, frozenset({ComponentId(1), ComponentId(2)}), 0.0, (13.0, None)),
            (2, frozenset({ComponentId(1), ComponentId(2)}), None, (None, -1.0)),
            (1, frozenset({ComponentId(1)}), 0.0, (None, None)),
        ],
    )
)
@example(
    # The pool's proposal wants negative power, so its walk is the current one, and
    # only the walk for positive power is added: the last two states are not those
    # for positive and negative power.
    (
        {
            ComponentId(1): (-50.0, 0.0, 0.0, 0.0),
            ComponentId(2): (-50.0, 0.0, 0.0, 0.0),
            ComponentId(3): (0.0, 50.0, 0.0, 0.0),
        },
        DefaultPower.ZERO,
        [
            (3, frozenset({ComponentId(1), ComponentId(2)}), -49.0, (None, None)),
            (2, frozenset({ComponentId(1), ComponentId(2)}), None, (-2.0, -2.0)),
            (1, frozenset({ComponentId(2), ComponentId(3)}), -1.0, (None, None)),
        ],
    )
)
@settings(max_examples=400, deadline=None)
def test_shifting_reported_edges_are_reachable(  # pylint: disable=too-many-locals
    case: _Case,
) -> None:
    """An actor that proposes an edge of its bounds for a direction gets that power.

    The proposals above an actor fill their buckets by the direction of the actor's
    proposal, so the bounds left for it depend on that direction.  The reported
    bounds reach from the lowest to the highest edge of the bounds left in the walk
    of the current proposals and in the walks where the actor wants positive and
    negative power.  An actor that proposes the negative lower edge or the positive
    upper edge of the bounds left for its direction gets that power.
    """
    algorithm = _algorithm(case, OverlappingShiftingMatryoshka)
    assert isinstance(algorithm, OverlappingShiftingMatryoshka)
    # pylint: disable=protected-access
    for proposal in algorithm._ready_proposals():
        pool, priority = proposal.component_ids, proposal.priority
        buckets = algorithm.buckets_of(pool)
        ranges = {
            direction: algorithm._constraints(state, buckets).range(buckets)
            for direction, state in algorithm._report_states(buckets, priority).items()
        }
        found = [available for available in ranges.values() if available is not None]
        bounds = algorithm.get_status(pool, priority).bounds
        if not found:
            assert bounds is None
            continue
        assert bounds is not None
        assert bounds.lower.as_watts() == min(lower for lower, _ in found)
        assert bounds.upper.as_watts() == max(upper for _, upper in found)
        # A direction without its own walk has the walk of the current proposals.
        positive = ranges.get("positive", ranges["current"])
        negative = ranges.get("negative", ranges["current"])
        for available, edge in ((positive, 1), (negative, 0)):
            if available is None:
                continue
            assert available[0] <= available[1], available
            power = available[edge]
            if (power > 0.0) != (edge == 1) or power == 0.0:
                continue
            moved = _algorithm(case, OverlappingShiftingMatryoshka)
            moved.update_proposal(
                Proposal(
                    component_ids=pool,
                    source_id=proposal.source_id,
                    preferred_power=Power.from_watts(power),
                    bounds=timeseries.Bounds(None, None),
                    priority=priority,
                    creation_time=0.0,
                )
            )
            moved.calculate_targets()
            report = moved.get_status(pool, priority)
            assert report.allocated_power is not None
            assert report.allocated_power.as_watts() == pytest.approx(
                power, abs=1e-6
            ), (proposal, available, report.allocated_power)
    # pylint: enable=protected-access


@pytest.mark.parametrize(
    "powers", [[None], [-100.0], [100.0], [0.0], [50.0, -50.0]], ids=str
)
def test_shifting_bounds_independent_of_own_direction(
    powers: list[float | None],
) -> None:
    """A lower priority's bounds don't depend on the direction of its own proposals.

    The higher proposal fills B first when the lower one wants B to go the other way,
    and A first otherwise, so B has -200 W to 0 W left when the lower proposal wants
    negative power, and -100 W to 100 W when it wants positive power.  Proposals of
    0 W want neither direction, and two proposals with the same priority can want
    both.
    """
    high, low = frozenset({ComponentId(1), ComponentId(2)}), frozenset({ComponentId(2)})

    def algorithm(lowers: list[float | None]) -> OverlappingShiftingMatryoshka:
        tester = OverlappingShiftingMatryoshka(
            timedelta(seconds=60.0), DefaultPower.ZERO
        )
        tester.add_pool(high)
        tester.add_pool(low)
        for bucket in tester.buckets:
            tester.update_bounds(bucket, _system_bounds(-100.0, 100.0, (0.0, 0.0)))
        # The bounds reported before the proposals come are not kept.
        assert tester.get_status(low, 5).bounds == timeseries.Bounds(
            Power.from_watts(-100.0), Power.from_watts(100.0)
        )
        for pool, priority, value, source in (
            (high, 10, 100.0, "actor-10"),
            *((low, 5, lower, f"actor-5-{i}") for i, lower in enumerate(lowers)),
        ):
            tester.update_proposal(
                Proposal(
                    component_ids=pool,
                    source_id=source,
                    preferred_power=None if value is None else Power.from_watts(value),
                    bounds=timeseries.Bounds(None, None),
                    priority=priority,
                    creation_time=0.0,
                )
            )
        tester.calculate_targets()
        return tester

    report = algorithm(powers).get_status(low, 5)
    assert report.bounds == timeseries.Bounds(
        Power.from_watts(-200.0), Power.from_watts(100.0)
    )
    for edge in (-200.0, 100.0):
        allocated = algorithm([edge]).get_status(low, 5).allocated_power
        assert allocated is not None
        assert allocated.as_watts() == pytest.approx(edge)


@given(_cases(("battery", "full", "empty", "load")))
@example(
    # Priority 4 wants bucket 2 negative, so priority 5 fills bucket 1 first only
    # when priority 3 wants neither direction.  The walks where priority 3 wants
    # 1 W or -1 W both leave it 0 W to 34.5 W, but its 0 W proposal, held up by its
    # bounds, gets 39 W.
    (
        {
            ComponentId(1): (-150.0, 300.0, 0.0, 0.0),
            ComponentId(2): (-100.0, 100.0, 0.0, 0.0),
        },
        DefaultPower.ZERO,
        [
            (5, frozenset({ComponentId(1), ComponentId(2)}), 490.0, (342.0, 382.0)),
            (4, frozenset({ComponentId(2)}), -40.0, (-41.0, -19.0)),
            (3, frozenset({ComponentId(1), ComponentId(2)}), 0.0, (121.0, 204.0)),
        ],
    ),
)
@settings(max_examples=400, deadline=None)
def test_shifting_allocated_within_bounds(case: _Case) -> None:
    """The power an actor gets is within the bounds reported to it.

    Priorities are unique, so no other pool's proposal shares the actor's priority.
    """
    algorithm = _algorithm(case, OverlappingShiftingMatryoshka)
    algorithm.calculate_targets()
    # pylint: disable=protected-access
    for proposal in algorithm._ready_proposals():
        report = algorithm.get_status(proposal.component_ids, proposal.priority)
        if report.allocated_power is None:
            continue
        assert report.bounds is not None, proposal
        allocated = report.allocated_power.as_watts()
        assert (
            report.bounds.lower.as_watts() - 1e-6
            <= allocated
            <= report.bounds.upper.as_watts() + 1e-6
        ), (proposal, report.bounds, allocated)
    # pylint: enable=protected-access


def test_shifting_equal_priority_of_another_pool_can_break_bounds() -> None:
    """The report for a priority shows the bounds before all its proposals.

    Another pool's proposal with the same priority is walked first, because its
    source ID is greater.  It puts most of its 150 W into component 1, so the actor's
    -150 W for component 1 fits.  The report shows the bounds before both proposals,
    as for proposals of the same pool, so the power the actor gets is outside them.
    """
    both, one = frozenset({ComponentId(1), ComponentId(2)}), frozenset({ComponentId(1)})
    # The proposals' source IDs are `actor-0` and `actor-1` by their order, so the
    # second one is walked first.
    algorithm = _algorithm(
        (
            dict.fromkeys(both, (-100.0, 100.0, 0.0, 0.0)),
            DefaultPower.ZERO,
            [(5, one, -150.0, (None, None)), (5, both, 150.0, (None, None))],
        ),
        OverlappingShiftingMatryoshka,
    )
    algorithm.calculate_targets()
    report = algorithm.get_status(one, 5)
    assert report.bounds == timeseries.Bounds(
        Power.from_watts(-100.0), Power.from_watts(100.0)
    )
    assert report.allocated_power == Power.from_watts(-150.0)
