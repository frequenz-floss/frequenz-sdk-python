# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for proposals from pools that share components."""

# pylint: disable=too-many-lines

import asyncio
import logging
import typing
from datetime import datetime, timedelta, timezone

import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power
from hypothesis import example, given, settings
from hypothesis import strategies as st

from frequenz.sdk import timeseries
from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower, Proposal
from frequenz.sdk.microgrid._power_managing._overlapping._allocation import (
    Bucket,
)
from frequenz.sdk.microgrid._power_managing._overlapping._base_algorithm import (
    BucketAlgorithm,
    proposal_key,
)
from frequenz.sdk.microgrid._power_managing._overlapping._shifting_matryoshka import (
    OverlappingShiftingMatryoshka,
    _shares_circulating_power,
)
from frequenz.sdk.timeseries import _base_types

A = ComponentId(1)
B = ComponentId(2)
C = ComponentId(3)
D = ComponentId(4)


def _ids(*ids: ComponentId) -> frozenset[ComponentId]:
    return frozenset(ids)


def _system_bounds(
    lower: float, upper: float, exclusion: tuple[float, float] = (0.0, 0.0)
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


class Harness:
    """Drives an algorithm with pools of components that each have their own bounds."""

    def __init__(
        self,
        algorithm: BucketAlgorithm[typing.Any],
        bounds: dict[ComponentId, tuple[float, float]],
        pools: list[frozenset[ComponentId]],
        exclusion: tuple[float, float] = (0.0, 0.0),
    ) -> None:
        """Create a harness, with the pools and the bounds of each component."""
        self.algorithm = algorithm
        for pool in pools:
            algorithm.add_pool(pool)
        for bucket in algorithm.buckets:
            algorithm.update_bounds(
                bucket,
                _system_bounds(
                    sum(bounds[cid][0] for cid in bucket),
                    sum(bounds[cid][1] for cid in bucket),
                    (len(bucket) * exclusion[0], len(bucket) * exclusion[1]),
                ),
            )
        self.targets: dict[Bucket, Power] = {}

    def propose(  # pylint: disable=too-many-arguments
        self,
        pool: frozenset[ComponentId],
        priority: int,
        power: float | None,
        bounds: tuple[float | None, float | None] = (None, None),
        creation_time: float | None = None,
    ) -> dict[Bucket, Power]:
        """Send a proposal and return the targets of the buckets sent."""
        self.algorithm.update_proposal(
            Proposal(
                component_ids=pool,
                source_id=f"actor-{priority}",
                preferred_power=None if power is None else Power.from_watts(power),
                bounds=timeseries.Bounds(
                    None if bounds[0] is None else Power.from_watts(bounds[0]),
                    None if bounds[1] is None else Power.from_watts(bounds[1]),
                ),
                priority=priority,
                creation_time=(
                    asyncio.get_event_loop().time()
                    if creation_time is None
                    else creation_time
                ),
            )
        )
        return self.calculate()

    def calculate(self) -> dict[Bucket, Power]:
        """Recalculate the targets and return the ones sent."""
        sent = self.algorithm.calculate_targets()
        self.targets.update(sent)
        return sent

    def target(self, *ids: ComponentId) -> float:
        """Return the last target of the bucket with these components, in watts."""
        return self.targets[_ids(*ids)].as_watts()


@pytest.fixture
def batteries() -> Harness:
    """Three batteries of 100 W, with pools {A, B} and {B, C}."""
    return Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(B, C)],
    )


async def test_partition(batteries: Harness) -> None:
    """Pools are split into buckets of components with the same pools."""
    assert batteries.algorithm.buckets == {_ids(A), _ids(B), _ids(C)}
    assert batteries.algorithm.buckets_of(_ids(A, B)) == (_ids(A), _ids(B))
    assert batteries.algorithm.buckets_of(_ids(B, C)) == (_ids(B), _ids(C))
    assert batteries.algorithm.buckets_of(_ids(A, C)) == ()


async def test_shifting_single_pool_spreads_by_room(batteries: Harness) -> None:
    """A proposal is spread over its pool's buckets in proportion to their room."""
    sent = batteries.propose(_ids(A, B), priority=5, power=50.0)
    # Buckets that never had a proposal are not commanded.
    assert set(sent) == {_ids(A), _ids(B)}
    assert batteries.target(A) == pytest.approx(25.0)
    assert batteries.target(B) == pytest.approx(25.0)


async def test_shifting_lower_priority_shares_the_rest(batteries: Harness) -> None:
    """A lower-priority pool's share lands in the room left by higher priorities."""
    batteries.propose(_ids(B, C), priority=1, power=20.0)
    batteries.propose(_ids(A, B), priority=5, power=50.0)
    # The trader first goes to A, which the peak shaver doesn't want, and the peak
    # shaver splits evenly over B and C.  Then each is spread again over the room the
    # other leaves: the trader over 100 W in A and 90 W in B, and the peak shaver
    # over what the trader leaves in B, and C.
    trader_b = 50.0 * 90.0 / 190.0
    shaver_b = 20.0 * (100.0 - trader_b) / (200.0 - trader_b)
    assert batteries.target(A) == pytest.approx(50.0 * 100.0 / 190.0)
    assert batteries.target(B) == pytest.approx(trader_b + shaver_b)
    assert batteries.target(C) == pytest.approx(20.0 - shaver_b)

    report = batteries.algorithm.get_status(_ids(A, B), 5)
    assert report.target_power is not None
    assert report.target_power.as_watts() == pytest.approx(
        batteries.target(A) + batteries.target(B)
    )
    assert report.allocated_power == Power.from_watts(50.0)

    report = batteries.algorithm.get_status(_ids(B, C), 1)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(20.0)


async def test_shifting_routes_around_lower_priority(batteries: Harness) -> None:
    """A higher-priority proposal moves out of room a lower one needs."""
    batteries.propose(_ids(B, C), priority=1, power=190.0)
    batteries.propose(_ids(A, B), priority=5, power=50.0)
    # The trader goes to A, which the peak shaver doesn't want.  Spread again over
    # the room the peak shaver's 95 W in B leaves, it puts most of its power in A.
    assert batteries.target(A) == pytest.approx(50.0 * 100.0 / 105.0)
    assert batteries.target(B) + batteries.target(C) == pytest.approx(
        50.0 * 5.0 / 105.0 + 190.0
    )
    assert batteries.target(B) <= 100.0 + 1e-6
    assert batteries.target(C) <= 100.0 + 1e-6

    report = batteries.algorithm.get_status(_ids(B, C), 1)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(190.0)


async def test_shifting_gives_up_lowest_priority_room_first() -> None:
    """Room reserved by the lowest priority is used before the room of others."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [_ids(A, B), _ids(A), _ids(B)],
    )
    tester.propose(_ids(A), priority=1, power=100.0)
    tester.propose(_ids(B), priority=2, power=100.0)
    tester.propose(_ids(A, B), priority=3, power=100.0)
    # The pool {A, B} has to use reserved room, and takes the room of the pool {A},
    # with the lowest priority.
    assert tester.target(A) == pytest.approx(100.0)
    assert tester.target(B) == pytest.approx(100.0)
    report = tester.algorithm.get_status(_ids(B), 2)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(100.0)
    report = tester.algorithm.get_status(_ids(A), 1)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(0.0)


async def test_shifting_makes_room_in_the_other_direction() -> None:
    """Power goes first where it makes room for lower priorities going the other way."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [_ids(A, B), _ids(A)],
    )
    tester.propose(_ids(A), priority=1, power=-200.0)
    tester.propose(_ids(A, B), priority=3, power=100.0)
    # Charging all of A lets the pool {A} discharge A by 200 W in its shifted bounds.
    assert tester.target(A) == pytest.approx(-100.0)
    assert tester.target(B) == pytest.approx(0.0)
    report = tester.algorithm.get_status(_ids(A), 1)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(-200.0)
    report = tester.algorithm.get_status(_ids(A, B), 3)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(100.0)


async def test_shifting_higher_priority_wins(batteries: Harness) -> None:
    """When there isn't room for both, the higher priority gets its power."""
    batteries.propose(_ids(B, C), priority=1, power=200.0)
    batteries.propose(_ids(A, B), priority=5, power=150.0)
    assert batteries.target(A) == pytest.approx(100.0)
    assert batteries.target(B) == pytest.approx(100.0)
    assert batteries.target(C) == pytest.approx(100.0)

    report = batteries.algorithm.get_status(_ids(B, C), 1)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(150.0)
    assert report.bounds is not None
    # B is full with the trader's 50 W, so only C's room is left.
    assert report.bounds.upper.as_watts() == pytest.approx(150.0)


async def test_shifting_bounds_span_buckets() -> None:
    """Bounds of a pool limit the total of all its buckets for the pools below."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B, C), _ids(A, B), _ids(B, C)],
    )
    tester.propose(_ids(A, B, C), priority=10, power=None, bounds=(-120.0, 120.0))
    tester.propose(_ids(A, B), priority=5, power=50.0)
    tester.propose(_ids(B, C), priority=1, power=190.0)
    total = tester.target(A) + tester.target(B) + tester.target(C)
    assert total == pytest.approx(120.0)
    report = tester.algorithm.get_status(_ids(A, B), 5)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(50.0)
    report = tester.algorithm.get_status(_ids(B, C), 1)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(70.0)
    assert report.bounds is not None
    assert report.bounds.upper.as_watts() == pytest.approx(70.0)


async def test_shifting_bucket_gets_default_when_proposal_goes() -> None:
    """A bucket gets the default power once, when its last proposal is withdrawn."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(B, C)],
    )
    tester.propose(_ids(A, B), priority=5, power=50.0)
    tester.propose(_ids(B, C), priority=1, power=20.0)

    sent = tester.propose(_ids(A, B), priority=5, power=None)
    # A lost its only proposal and gets 0 W; B and C keep the peak shaver's power.
    assert sent[_ids(A)] == Power.zero()
    assert tester.target(B) + tester.target(C) == pytest.approx(20.0)

    sent = tester.calculate()
    assert _ids(A) not in sent


async def test_shifting_bucket_keeps_power_when_proposal_expires() -> None:
    """As with the default power manager, nothing is sent when a proposal expires."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(B, C)],
    )
    now = asyncio.get_event_loop().time()
    tester.propose(_ids(A, B), priority=5, power=50.0, creation_time=now - 70.0)
    tester.propose(_ids(B, C), priority=1, power=20.0)

    tester.algorithm.drop_old_proposals(now)
    # A lost its target power with its last proposal, as with the default power
    # manager, and B keeps the target of the last calculation.
    report = tester.algorithm.get_status(_ids(A, B), 5)
    assert report.allocated_power is None
    assert report.target_power == tester.targets[_ids(B)]
    sent = tester.calculate()
    assert _ids(A) not in sent
    assert tester.target(B) + tester.target(C) == pytest.approx(20.0)
    assert _ids(A) not in tester.calculate()


async def test_shifting_proposal_waits_for_bounds() -> None:
    """Proposals touching a bucket without bounds wait for its bounds."""
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    algorithm.add_pool(_ids(A, B))
    algorithm.update_bounds(_ids(A, B), _system_bounds(-200.0, 200.0))
    algorithm.add_pool(_ids(B, C))
    algorithm.update_bounds(_ids(A), _system_bounds(-100.0, 100.0))
    algorithm.update_proposal(
        Proposal(
            component_ids=_ids(A, B),
            source_id="actor",
            preferred_power=Power.from_watts(50.0),
            bounds=timeseries.Bounds(None, None),
            priority=1,
            creation_time=asyncio.get_event_loop().time(),
        )
    )
    assert not algorithm.calculate_targets()
    # The actor sends a report after each calculation.
    algorithm.get_status(_ids(A, B), 1)
    algorithm.update_bounds(_ids(B), _system_bounds(-100.0, 100.0))
    targets = algorithm.calculate_targets()
    assert sum(targets.values(), Power.zero()) == Power.from_watts(50.0)


async def test_waiting_proposal_names_missing_buckets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A waiting proposal's warning names the buckets whose bounds it waits for."""
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    tester = Harness(algorithm, {A: (-100.0, 100.0)}, [_ids(A)])
    algorithm.add_pool(_ids(C, B, A))
    algorithm.update_bounds(_ids(B, C), _system_bounds(-100.0, 100.0))
    algorithm.add_pool(_ids(C, D))
    tester.propose(_ids(C, B, A), priority=2, power=10.0)
    # The pool {A} has bounds, but waits with the pool {A, B, C}, which shares A.  D
    # has no bounds either, but no waiting pool has it.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(A), priority=1, power=10.0)
    assert caplog.messages == [
        "OverlappingPowerManagingActor: The proposal of actor-1 for component IDs "
        "[ComponentId(1)] waits for the first bounds of the buckets "
        "[[ComponentId(2)], [ComponentId(3)]], and is used once they come."
    ]


async def test_shifting_bound_inside_pool() -> None:
    """Bounds over some of a pool's buckets hold for the pool's power."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-10.0, 10.0), B: (-10.0, 10.0)},
        [_ids(A), _ids(B), _ids(A, B)],
    )
    tester.propose(_ids(A), priority=10, power=None, bounds=(5.0, 10.0))
    tester.propose(_ids(A, B), priority=5, power=-5.0)
    assert tester.target(A) == pytest.approx(5.0)
    assert tester.target(B) == pytest.approx(-10.0)
    report = tester.algorithm.get_status(_ids(A, B), 5)
    assert report.allocated_power == Power.from_watts(-5.0)
    assert report.bounds is not None
    assert report.bounds.lower.as_watts() == pytest.approx(-5.0)


async def test_shifting_lower_priority_keeps_its_power() -> None:
    """Power in the other direction elsewhere in a bound's buckets makes room."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-10.0, 10.0), B: (-10.0, 10.0)},
        [_ids(A), _ids(B), _ids(A, B)],
    )
    tester.propose(_ids(A, B), priority=10, power=1.0, bounds=(None, 3.0))
    tester.propose(_ids(B), priority=5, power=-5.0)
    tester.propose(_ids(A), priority=1, power=6.0)
    assert tester.target(A) + tester.target(B) == pytest.approx(1.0 - 5.0 + 6.0)
    report = tester.algorithm.get_status(_ids(A), 1)
    assert report.allocated_power == Power.from_watts(6.0)


async def test_shifting_rounding_keeps_lower_proposal() -> None:
    """A range that rounding leaves the wrong way round doesn't drop a proposal.

    The bounds at priority 5 get the lowest total that the bounds at priority 10
    leave, 0 W, which the solver finds a few femtowatts below it.  A's range, narrowed
    by both, comes out the wrong way round by that much, which must not drop the
    proposal for A.
    """
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 50.0), B: (10.0, 100.0)},
        [_ids(A, B), _ids(A)],
    )
    tester.propose(_ids(A, B), priority=10, power=0.0, bounds=(13.0, None))
    tester.propose(_ids(A, B), priority=5, power=None, bounds=(None, -1.0))
    tester.propose(_ids(A), priority=1, power=0.0)
    report = tester.algorithm.get_status(_ids(A), 1)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(0.0, abs=1e-9)
    assert report.bounds is not None
    assert report.bounds.lower <= report.bounds.upper


@st.composite
def _shifting_cases(
    draw: st.DrawFn,
) -> tuple[
    dict[ComponentId, float],
    list[tuple[int, frozenset[ComponentId], float | None, tuple[float, float] | None]],
]:
    """Draw batteries and overlapping pools with proposals.

    Any proposal can set bounds, and they don't always include 0 W.
    """
    components = [ComponentId(i) for i in range(1, draw(st.integers(2, 4)) + 1)]
    capacity = {
        component: draw(st.sampled_from([50.0, 100.0, 200.0]))
        for component in components
    }
    priorities = draw(st.lists(st.integers(1, 20), min_size=2, max_size=4, unique=True))
    proposals = []
    for priority in sorted(priorities, reverse=True):
        pool = frozenset(
            draw(st.lists(st.sampled_from(components), min_size=1, unique=True))
        )
        total = sum(capacity[component] for component in pool)
        bounds = None
        if draw(st.booleans()):
            lower = draw(st.floats(-total, total).map(lambda x: round(x, 1)))
            upper = draw(st.floats(lower, total).map(lambda x: round(x, 1)))
            bounds = (lower, max(lower, upper))
        power: float | None = draw(
            st.floats(-1.5 * total, 1.5 * total).map(lambda x: round(x, 1))
        )
        if bounds is not None:
            assert power is not None
            power = min(max(power, bounds[0]), bounds[1])
            if draw(st.booleans()):
                power = None
        proposals.append((priority, pool, power, bounds))
    return capacity, proposals


@given(_shifting_cases())
@example(
    # The proposal of priority 1 wants negative power, and only the walk in which it
    # wants positive power leaves it -201 W.
    (
        {ComponentId(1): 200.0, ComponentId(2): 200.0, ComponentId(3): 50.0},
        [
            (
                4,
                frozenset({ComponentId(1), ComponentId(2), ComponentId(3)}),
                -201.0,
                (-201.0, 0.0),
            ),
            (3, frozenset({ComponentId(1)}), 0.0, None),
            (2, frozenset({ComponentId(1)}), 201.0, None),
            (1, frozenset({ComponentId(1)}), -201.0, None),
        ],
    )
)
@settings(max_examples=500, deadline=None)
def test_shifting_properties(  # pylint: disable=too-many-locals
    case: tuple[
        dict[ComponentId, float],
        list[
            tuple[int, frozenset[ComponentId], float | None, tuple[float, float] | None]
        ],
    ],
) -> None:
    """Check the results that hold in all cases."""
    capacity, proposals = case
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {component: (-cap, cap) for component, cap in capacity.items()},
        [pool for _, pool, _, _ in proposals],
    )
    for priority, pool, power, bounds in proposals:
        tester.propose(pool, priority, power, bounds or (None, None), creation_time=0.0)
    algorithm = tester.algorithm
    assert isinstance(algorithm, OverlappingShiftingMatryoshka)

    # No bucket goes past its bounds.
    for bucket in algorithm.buckets:
        if bucket in tester.targets:
            limit = sum(capacity[component] for component in bucket)
            assert -limit - 1e-6 <= tester.target(*bucket) <= limit + 1e-6

    # Each proposal's bounds hold for the shares from it down, once any of them
    # placed power in its buckets.
    # pylint: disable=protected-access
    ready = algorithm._ready_proposals()
    state = algorithm._walk(ready)[len(ready)]
    algorithm._respread(state, ready)
    # pylint: enable=protected-access
    index = {proposal_key(proposal): i for i, proposal in enumerate(ready)}
    for bound in state.limits:
        placed = [
            share
            for key, shares in state.shares.items()
            if index[key] >= bound.index
            for bucket, share in shares.items()
            if bucket in bound.buckets
        ]
        if placed:
            assert bound.lower - 1e-6 <= sum(placed) <= bound.upper + 1e-6

    for priority, pool, power, _ in proposals:
        report = algorithm.get_status(pool, priority)
        if power is None:
            assert report.allocated_power is None
            continue
        if report.allocated_power is None:
            continue
        allocated = report.allocated_power.as_watts()
        assert report.bounds is not None
        # An actor gets the power closest to its proposal within the bounds it is
        # told.
        lower = report.bounds.lower.as_watts()
        upper = report.bounds.upper.as_watts()
        assert lower - 1e-6 <= allocated <= upper + 1e-6
        if lower <= power <= upper:
            # The bounds also cover the walk in which the actor wants power in the
            # other direction, and a power that only that walk leaves isn't always
            # reached.  So the power must be reached only where the walk of the
            # current proposals, the one for the actor's direction, leaves it.
            buckets = algorithm.buckets_of(pool)
            # pylint: disable-next=protected-access
            state = algorithm._state_before(priority)
            # pylint: disable-next=protected-access
            own = algorithm._constraints(state, buckets).range(buckets)
            if own is not None and own[0] - 1e-6 <= power <= own[1] + 1e-6:
                assert allocated == pytest.approx(power, abs=1e-6)
        elif lower <= 0.0 <= upper:
            assert abs(allocated) <= abs(power) + 1e-6
            assert allocated * power >= -1e-6

    # The highest priority gets the most it can.
    priority, pool, power, bounds = proposals[0]
    if power is not None:
        room = sum(capacity[component] for component in pool)
        lower, upper = bounds or (-room, room)
        report = algorithm.get_status(pool, priority)
        assert report.allocated_power is not None
        assert report.allocated_power.as_watts() == pytest.approx(
            min(max(power, lower, -room), upper, room), abs=1e-6
        )


@pytest.mark.parametrize("sign", [1.0, -1.0], ids=["charge", "discharge"])
async def test_shifting_respread_keeps_power_in_place(sign: float) -> None:
    """Spreading a proposal again doesn't make one bucket charge from another."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [_ids(A, B), _ids(B)],
    )
    tester.propose(_ids(A, B), priority=10, power=sign * 100.0)
    tester.propose(_ids(B), priority=5, power=-sign * 100.0)
    # The higher proposal goes to B, where it cancels the lower one.  Spreading it
    # over A as well would move power between A and B.
    assert tester.target(A) == pytest.approx(0.0)
    assert tester.target(B) == pytest.approx(0.0)


async def test_shifting_logs_allocations_of_changed_buckets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The allocations are logged for the buckets whose target power changed."""
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    tester = Harness(
        algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A), _ids(B)]
    )
    with caplog.at_level(logging.INFO, logger=OverlappingShiftingMatryoshka.__module__):
        tester.propose(_ids(A), priority=1, power=10.0)
        tester.propose(_ids(B), priority=1, power=20.0)
        # The same bounds again recalculate the targets, which don't change.
        algorithm.update_bounds(_ids(A), _system_bounds(-100.0, 100.0))
        tester.calculate()
    assert [record.getMessage() for record in caplog.records] == [
        "PowerManager allocations for component IDs: [ComponentId(1)]: "
        "{'actor-1': '10 W'}, target power: 10 W",
        "PowerManager allocations for component IDs: [ComponentId(2)]: "
        "{'actor-1': '20 W'}, target power: 20 W",
    ]


@given(_shifting_cases())
@settings(max_examples=500, deadline=None)
def test_shifting_respread_adds_no_circulating_power(
    case: tuple[
        dict[ComponentId, float],
        list[
            tuple[int, frozenset[ComponentId], float | None, tuple[float, float] | None]
        ],
    ],
) -> None:
    """Spreading the proposals again doesn't add to the power flowing between buckets."""
    capacity, proposals = case
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {component: (-cap, cap) for component, cap in capacity.items()},
        [pool for _, pool, _, _ in proposals],
    )
    for priority, pool, power, bounds in proposals:
        tester.propose(pool, priority, power, bounds or (None, None), creation_time=0.0)
    algorithm = tester.algorithm
    assert isinstance(algorithm, OverlappingShiftingMatryoshka)
    # pylint: disable=protected-access
    ready = algorithm._ready_proposals()
    state = algorithm._walk(ready)[len(ready)]
    walked = _shares_circulating_power(state.shares.values())
    algorithm._respread(state, ready)
    # pylint: enable=protected-access
    respread = _shares_circulating_power(state.shares.values())
    assert respread <= walked + 1e-6


async def test_shifting_exclusion_keeps_bounds() -> None:
    """Moving powers out of exclusion bounds keeps the bounds of a pool."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-10.0, 10.0)},
        [_ids(A, B), _ids(B)],
        exclusion=(-5.0, 5.0),
    )
    tester.propose(_ids(A, B), priority=10, power=12.0, bounds=(None, 12.0))
    # 6 W each would be spread by room, but B can't be below 5 W, and both can't be
    # moved up, so A makes up for B.
    assert tester.target(A) == pytest.approx(7.0)
    assert tester.target(B) == pytest.approx(5.0)
    report = tester.algorithm.get_status(_ids(A, B), 10)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(12.0)


async def test_shifting_exclusion_keeps_power_of_other_pool() -> None:
    """Moving powers out of exclusion bounds doesn't move a pool without the bucket.

    A's power falls inside its exclusion bounds and goes up to 10 W; B, shared with
    the pool {B, C}, makes up for it in {A, B}, and C then makes up for B in {B, C},
    so that both pools have the power they have without A's exclusion bounds.
    """

    def run(exclusion: tuple[float, float]) -> Harness:
        tester = Harness(
            OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
            {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
            [_ids(A, B), _ids(B, C)],
        )
        tester.algorithm.update_bounds(
            _ids(A), _system_bounds(-100.0, 100.0, exclusion)
        )
        tester.propose(_ids(A, B), priority=2, power=15.0)
        tester.propose(_ids(B, C), priority=1, power=30.0)
        return tester

    free = run((0.0, 0.0))
    assert -10.0 < free.target(A) < 10.0
    snapped = run((-10.0, 10.0))
    assert snapped.target(A) == pytest.approx(10.0)
    assert snapped.target(A) + snapped.target(B) == pytest.approx(
        free.target(A) + free.target(B)
    )
    assert snapped.target(B) + snapped.target(C) == pytest.approx(
        free.target(B) + free.target(C)
    )


async def test_shifting_exclusion_adds_no_circulating_power() -> None:
    """Moving out of exclusion bounds keeps no total by charging from another bucket.

    The proposal for {A, D} spreads 31 W over each bucket.  D's 31 W is inside its
    exclusion bounds and goes to 0 W, so A takes 62 W.  Keeping the 31 W of {A, B},
    which no moved bucket is in and which comes after {A, D}, would make B discharge
    31 W into A, so B stays at 0 W.
    """
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 100.0), B: (-100.0, 50.0), D: (0.0, 100.0)},
        [_ids(A), _ids(A, B), _ids(A, D)],
    )
    tester.algorithm.update_bounds(_ids(A), _system_bounds(0.0, 100.0, (0.0, 29.0)))
    tester.algorithm.update_bounds(_ids(D), _system_bounds(0.0, 100.0, (0.0, 54.0)))
    tester.propose(_ids(A, D), priority=8, power=62.0)
    tester.propose(_ids(A, B), priority=2, power=0.0)
    assert [tester.target(cid) for cid in (A, B, D)] == pytest.approx([62.0, 0.0, 0.0])


async def test_shifting_exclusion_keeps_the_top_pools_total() -> None:
    """A lower proposal's total kept through exclusion bounds doesn't break the top's.

    Pool {A, C} keeps its 5 W only with C at -56 W and A at 61 W, and the bounds of
    {A, B} then take B to -68.33 W.  D makes up for it, so that the top pool {B, D}
    keeps its 5 W, though the batteries circulate more power.
    """
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-50.0, 200.0), B: (-100.0, 50.0), C: (-150.0, 400.0), D: (-100.0, 100.0)},
        [_ids(A, B), _ids(A, C), _ids(B, D)],
    )
    tester.algorithm.update_bounds(_ids(A), _system_bounds(-50.0, 200.0, (-13.0, 7.0)))
    tester.algorithm.update_bounds(
        _ids(C), _system_bounds(-150.0, 400.0, (-56.0, 56.0))
    )
    tester.propose(_ids(B, D), priority=8, power=5.0)
    tester.propose(_ids(A, C), priority=2, power=5.0)
    tester.propose(_ids(A, B), priority=5, power=None, bounds=(-41.0, -9.0))
    assert tester.target(B) + tester.target(D) == pytest.approx(5.0)
    assert tester.target(A) + tester.target(C) == pytest.approx(5.0)


async def test_shifting_tiers_follow_the_move() -> None:
    """Tiers are chosen by the direction of the move from the powers closest to 0 W."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0), D: (-40.0, 100.0)},
        [_ids(A, B), _ids(A, B, C, D), _ids(C), _ids(D), _ids(A)],
    )
    tester.propose(_ids(A, B), priority=10, power=None, bounds=(40.0, None))
    tester.propose(_ids(A, B, C, D), priority=8, power=10.0)
    tester.propose(_ids(C), priority=5, power=50.0)
    tester.propose(_ids(D), priority=3, power=-50.0)
    # {A, B} needs at least 40 W, so the pool of all four moves down by 30 W from
    # there, first in C, which a lower priority wants to move up.
    assert [tester.target(cid) for cid in (A, B, C, D)] == pytest.approx(
        [20.0, 20.0, 20.0, -40.0]
    )
    allocated = {
        priority: tester.algorithm.get_status(pool, priority).allocated_power
        for pool, priority in ((_ids(A, B, C, D), 8), (_ids(C), 5), (_ids(D), 3))
    }
    assert allocated == {
        8: Power.from_watts(10.0),
        5: Power.from_watts(50.0),
        3: Power.from_watts(-40.0),
    }
