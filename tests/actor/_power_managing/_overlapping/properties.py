# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Random cases and checks for the property tests of the algorithms."""

import dataclasses
import math
import typing
from collections import abc
from datetime import timedelta

import highspy
import numpy as np
import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power
from hypothesis import strategies as st

from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower, Proposal
from frequenz.sdk.microgrid._power_managing._overlapping._bucket_algorithm import (
    BucketAlgorithm,
)
from frequenz.sdk.microgrid._power_managing._overlapping._buckets import Bucket

from ....utils.power_managing import proposal as new_proposal
from ....utils.power_managing import system_bounds


def power_range(
    ranges: abc.Mapping[typing.Any, tuple[float, float]],
    limits: abc.Iterable[tuple[abc.Iterable[typing.Any], float, float]],
    total: abc.Iterable[typing.Any],
) -> tuple[float, float] | None:
    """Return the range of a total of powers that keep some limits.

    This is a plain linear program, as a reference that shares no code with the
    algorithms.

    Args:
        ranges: The range of each power.
        limits: The powers of each limit, and the lowest and highest total.
        total: The powers of the total.

    Returns:
        The lowest and highest total, or `None` if no powers keep the limits.
    """
    index = {power: number for number, power in enumerate(ranges)}
    model = highspy.Highs()  # type: ignore[no-untyped-call]
    model.setOptionValue("output_flag", False)
    for lower, upper in ranges.values():
        model.addVar(lower, upper)
    for powers, lower, upper in limits:
        columns = np.array(sorted(index[power] for power in powers), dtype=np.int32)
        slack = 1e-7 * max(1.0, *(abs(x) for x in (lower, upper) if math.isfinite(x)))
        model.addRow(
            lower - slack, upper + slack, len(columns), columns, np.ones(len(columns))
        )
    for power in total:
        model.changeColCost(index[power], 1.0)
    found: list[float] = []
    for sense in (highspy.ObjSense.kMinimize, highspy.ObjSense.kMaximize):
        model.changeObjectiveSense(sense)
        model.run()
        if model.getModelStatus() != highspy.HighsModelStatus.kOptimal:
            return None
        found.append(float(model.getObjectiveValue()))
    return found[0], found[1]


_ComponentBounds = tuple[float, float, float, float]
"""A component's lowest and highest power, and its exclusion bounds."""


Case = tuple[
    dict[ComponentId, _ComponentBounds],
    DefaultPower,
    list[tuple[int, frozenset[ComponentId], float | None, tuple[float | None, ...]]],
]


@st.composite
def _components(
    draw: st.DrawFn, kinds: tuple[str, ...]
) -> dict[ComponentId, _ComponentBounds]:
    """Draw 2 to 4 components of the given kinds.

    Kinds: `battery` (both directions, with or without exclusion bounds), `both` (a
    battery without exclusion bounds), `full` and `empty` (batteries that can go in one
    direction only) and `load` (a minimum load above 0 W).
    """
    components: dict[ComponentId, _ComponentBounds] = {}
    for index in range(draw(st.integers(2, 4))):
        size = draw(st.sampled_from([50.0, 200.0 / 3, 100.0, 200.0]))
        kind = draw(st.sampled_from(kinds))
        if kind == "battery":
            gap = draw(st.sampled_from([0.0, 5.0, 10.0]))
            bounds = (-size, size, -gap, gap)
        elif kind == "both":
            bounds = (-size, size, 0.0, 0.0)
        elif kind == "full":
            bounds = (-size, 0.0, 0.0, 0.0)
        elif kind == "empty":
            bounds = (0.0, size, 0.0, 0.0)
        else:
            bounds = (10.0, size, 0.0, 0.0)
        components[ComponentId(index + 1)] = bounds
    return components


@st.composite
def cases(  # pylint: disable=too-many-locals
    draw: st.DrawFn,
    kinds: tuple[str, ...],
    ties: bool = False,
) -> Case:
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
        st.lists(
            st.integers(1, 3 if ties else 20),
            min_size=count,
            max_size=count,
            unique=not ties,
        )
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
    return components, DefaultPower.ZERO, proposals


def new_algorithm(
    case: Case,
    algorithm_type: type[BucketAlgorithm],
    reverse: bool = False,
) -> BucketAlgorithm:
    """Return an algorithm with the case's pools, bounds and proposals."""
    components, default_power, proposals = case
    algorithm = algorithm_type(timedelta(seconds=60.0), default_power)
    for _, pool, _, _ in proposals:
        algorithm.add_pool(pool)
    for bucket in algorithm.buckets:
        algorithm.update_bounds(
            bucket,
            system_bounds(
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
            new_proposal(
                pool,
                priority,
                power,
                (bounds[0], bounds[1]),
                source_id=f"actor-{number % 2}",
                creation_time=0.0,
            )
        )
    return algorithm


def targets_of(algorithm: BucketAlgorithm) -> dict[Bucket, float]:
    """Return the targets of the algorithm in watts."""
    return {
        bucket: power.as_watts()
        for bucket, power in algorithm.calculate_targets().items()
    }


def single_pool_buckets(
    algorithm: BucketAlgorithm, proposals: list[Proposal]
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


def check_targets(
    algorithm: BucketAlgorithm,
    targets: dict[Bucket, float],
    single: abc.Set[Bucket] = frozenset(),
) -> None:
    """Check that the targets are within the inclusion and outside the exclusion bounds.

    There is no tolerance, because the power distributor has none either.

    Args:
        algorithm: The algorithm.
        targets: The targets.
        single: Buckets with targets from the single-pool algorithms, which are not
            checked.
    """
    # pylint: disable=protected-access
    for bucket, target in targets.items():
        if bucket in single:
            continue
        low, high = algorithm._inclusion_range(bucket)
        exclusion = algorithm._exclusion_range(bucket)
        # As for a single pool, a bucket gets 0 W when the bounds left for it are
        # inside its exclusion bounds.
        if exclusion is not None and target == 0.0:
            continue
        assert low <= target <= high, (bucket, target)
        if exclusion is not None:
            assert not exclusion[0] < target < exclusion[1], (bucket, target)


def ready_proposals(algorithm: BucketAlgorithm) -> list[Proposal]:
    """Return the proposals that can be used, those of linked pools in placing order."""
    return [
        proposal
        for linked_pools in algorithm._linked_pools()  # pylint: disable=protected-access
        for proposal in linked_pools.proposals
    ]


def assert_power_is_allocated(
    case: Case,
    algorithm_type: type[BucketAlgorithm],
    proposal: Proposal,
    power: Power,
    tolerance: float,
) -> None:
    """Check that a proposal gets a power when it is sent again with that power.

    Args:
        case: The case to set up a new algorithm with.
        algorithm_type: The type of the algorithm.
        proposal: The proposal to send after those of the case.
        power: The preferred power to send it with.
        tolerance: How far the allocated power can be from `power`, in watts.
    """
    algorithm = new_algorithm(case, algorithm_type)
    algorithm.update_proposal(dataclasses.replace(proposal, preferred_power=power))
    algorithm.calculate_targets()
    report = algorithm.get_status(proposal.component_ids, proposal.priority)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(
        power.as_watts(), abs=tolerance
    ), (proposal, power, report.allocated_power)
