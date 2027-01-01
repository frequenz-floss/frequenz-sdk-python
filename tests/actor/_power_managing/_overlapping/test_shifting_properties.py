# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Property tests for the shifting matryoshka algorithm."""

import dataclasses
import math
from datetime import timedelta

import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power
from hypothesis import example, given, reject, settings

from frequenz.sdk import timeseries
from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower, Proposal
from frequenz.sdk.microgrid._power_managing._overlapping._bucket_algorithm import (
    BucketAlgorithm,
    bounds_range,
)
from frequenz.sdk.microgrid._power_managing._overlapping._buckets import Bucket
from frequenz.sdk.microgrid._power_managing._overlapping._shifting_matryoshka import (
    OverlappingShiftingMatryoshka,
)

from ....utils.power_managing import proposal as new_proposal
from .harness import Harness
from .properties import (
    Case,
    assert_power_is_allocated,
    cases,
    check_targets,
    new_algorithm,
    power_range,
    ready_proposals,
    single_pool_buckets,
    targets_of,
)


def _best_powers(  # pylint: disable=too-many-locals
    algorithm: BucketAlgorithm, proposals: list[Proposal]
) -> dict[int, float] | None:
    """Return the powers that batteries should get, one priority after the other.

    Each proposal in turn gets the power closest to its own, while the ones above keep
    theirs.  The split over the buckets of its pool is free, but no part of a power goes
    against its direction.

    Args:
        algorithm: The algorithm, with the pools and the bounds of their buckets.
        proposals: The proposals, from the highest priority down.

    Returns:
        The power by priority, or `None` if the bounds can't all be kept, or need a part
            against the direction of its power, which have their own rules.
    """
    # pylint: disable=protected-access
    ranges = {
        bucket: algorithm._inclusion_range(bucket) for bucket in algorithm.buckets
    }
    # pylint: enable=protected-access
    parts: list[tuple[int, Bucket]] = []
    limits: list[tuple[list[tuple[int, Bucket]], float, float]] = []
    powers: dict[int, float] = {}
    free: dict[tuple[int, Bucket], tuple[float, float]] = {}
    active: list[tuple[Proposal, frozenset[Bucket], float, float]] = []
    for proposal in proposals:
        buckets = frozenset(algorithm.buckets_of(proposal.component_ids))
        lower, upper = bounds_range(proposal)
        if (lower, upper) != (-math.inf, math.inf):
            active.append((proposal, buckets, lower, upper))
        own = [(proposal.priority, bucket) for bucket in buckets]
        # Without a power, its bounds must still leave room for one.
        probe = [*parts, *own]
        new = [
            ([part for part in probe if part[1] == bucket], *ranges[bucket])
            for bucket in buckets
        ]
        new += [
            (
                [p for p in probe if p[0] <= other.priority and p[1] in covered],
                lower,
                upper,
            )
            for other, covered, lower, upper in active
            if not covered.isdisjoint(buckets)
        ]
        found = power_range(
            {**free, **dict.fromkeys(own, (-1e4, 1e4))}, [*limits, *new], own
        )
        if found is None:
            return None
        if proposal.preferred_power is None:
            continue
        power = min(max(proposal.preferred_power.as_watts(), found[0]), found[1])
        powers[proposal.priority] = power
        parts = probe
        limits += [*new, (own, power, power)]
        free.update(dict.fromkeys(own, (min(0.0, power) * 1e4, max(0.0, power) * 1e4)))
        if power_range(free, limits, own) is None:
            return None
    return powers


@given(cases(("full", "empty", "both")))
@settings(max_examples=400, deadline=None)
def test_shifting_powers_are_the_best_by_priority(case: Case) -> None:
    """Each priority gets the best power that those above it leave possible."""
    algorithm = new_algorithm(case, OverlappingShiftingMatryoshka)
    targets = targets_of(algorithm)
    proposals = ready_proposals(algorithm)
    best = _best_powers(algorithm, proposals)
    if best is None:
        reject()
    for proposal in proposals:
        report = algorithm.get_status(proposal.component_ids, proposal.priority)
        if proposal.preferred_power is None:
            assert report.allocated_power is None
            continue
        assert report.allocated_power is not None
        assert report.allocated_power.as_watts() == pytest.approx(
            best[proposal.priority], abs=1e-3
        ), proposal
    # As for a single pool, the target of a pool that shares no components can be less
    # than what its proposals add up to.
    if not single_pool_buckets(algorithm, proposals):
        assert sum(targets.values()) == pytest.approx(sum(best.values()), abs=1e-3)


@given(cases(("battery", "full", "empty", "load")))
@settings(max_examples=400, deadline=None)
def test_shifting_targets_are_allowed(case: Case) -> None:
    """The targets are powers that the power distributor accepts."""
    algorithm = new_algorithm(case, OverlappingShiftingMatryoshka)
    targets = targets_of(algorithm)
    ready = ready_proposals(algorithm)
    check_targets(algorithm, targets, single_pool_buckets(algorithm, ready))


@given(cases(("battery", "full", "load"), ties=True))
@settings(max_examples=200, deadline=None)
def test_shifting_order_of_equal_priorities(case: Case) -> None:
    """The targets don't depend on the order the proposals were sent in."""
    first = targets_of(new_algorithm(case, OverlappingShiftingMatryoshka))
    second = targets_of(
        new_algorithm(case, OverlappingShiftingMatryoshka, reverse=True)
    )
    assert first.keys() == second.keys()
    for bucket, target in first.items():
        assert target == pytest.approx(second[bucket], abs=1e-6)


@given(cases(("battery", "full", "empty", "load")))
@settings(max_examples=300, deadline=None)
def test_shifting_reported_edges_are_reachable(case: Case) -> None:
    """An actor that proposes an edge or the middle of its bounds gets that power."""
    algorithm = new_algorithm(case, OverlappingShiftingMatryoshka)
    for proposal in ready_proposals(algorithm):
        pool, priority = proposal.component_ids, proposal.priority
        bounds = algorithm.get_status(pool, priority).bounds
        if bounds is None:
            continue
        assert bounds.lower <= bounds.upper, bounds
        for edge in (bounds.lower, bounds.upper, (bounds.lower + bounds.upper) * 0.5):
            assert_power_is_allocated(
                case,
                OverlappingShiftingMatryoshka,
                dataclasses.replace(proposal, bounds=timeseries.Bounds(None, None)),
                edge,
                tolerance=1e-5,
            )


@pytest.mark.parametrize(
    "powers", [[None], [-100.0], [100.0], [0.0], [50.0, -50.0]], ids=str
)
def test_shifting_bounds_independent_of_own_direction(
    powers: list[float | None],
) -> None:
    """A lower priority's bounds don't depend on the direction of its own proposals.

    The split of the higher proposal stays open, so the bounds cover both directions:
    from -200 W, with all of its 100 W in component 2, to 100 W, with none there.
    """
    high, low = frozenset({ComponentId(1), ComponentId(2)}), frozenset({ComponentId(2)})

    def algorithm(lowers: list[float | None]) -> OverlappingShiftingMatryoshka:
        tester = OverlappingShiftingMatryoshka(
            timedelta(seconds=60.0), DefaultPower.ZERO
        )
        Harness(tester, dict.fromkeys(high, (-100.0, 100.0)), [high, low])
        # The bounds reported before the proposals come are not kept.
        assert tester.get_status(low, 5).bounds == timeseries.Bounds(
            Power.from_watts(-100.0), Power.from_watts(100.0)
        )
        for pool, priority, value, source in (
            (high, 10, 100.0, "actor-10"),
            *((low, 5, lower, f"actor-5-{i}") for i, lower in enumerate(lowers)),
        ):
            tester.update_proposal(
                new_proposal(pool, priority, value, source_id=source, creation_time=0.0)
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


@given(cases(("battery", "full", "empty", "load")))
@example(
    # Priority 3 proposes 0 W, but its bounds need more, so it gets 39 W, the edge of
    # its reported bounds.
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
def test_shifting_allocated_within_bounds(case: Case) -> None:
    """The power an actor gets is within the bounds reported to it.

    Priorities are unique, so no other pool's proposal shares the actor's priority.
    """
    algorithm = new_algorithm(case, OverlappingShiftingMatryoshka)
    algorithm.calculate_targets()
    # pylint: disable=protected-access
    for proposal in ready_proposals(algorithm):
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


def test_shifting_equal_priority_of_another_pool_can_break_bounds() -> None:
    """Reported bounds don't count other proposals with the same priority.

    Another pool's proposal with the same priority is placed first, because its
    source ID is greater.  It puts most of its 150 W into component 1, so the actor's
    -150 W for component 1 fits.  The report shows the bounds before both proposals,
    as for proposals of the same pool, so the power the actor gets is outside them.
    """
    both, one = frozenset({ComponentId(1), ComponentId(2)}), frozenset({ComponentId(1)})
    # The proposals' source IDs are `actor-0` and `actor-1` by their order, so the
    # second one is placed first.
    algorithm = new_algorithm(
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
