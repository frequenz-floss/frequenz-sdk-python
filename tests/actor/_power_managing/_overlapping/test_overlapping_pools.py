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
from pytest_mock import MockerFixture

from frequenz.sdk import timeseries
from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower, Proposal
from frequenz.sdk.microgrid._power_managing._overlapping._allocation import (
    Bucket,
    Constraints,
)
from frequenz.sdk.microgrid._power_managing._overlapping._base_algorithm import (
    BucketAlgorithm,
    proposal_key,
)
from frequenz.sdk.microgrid._power_managing._overlapping._matryoshka import (
    OverlappingMatryoshka,
    _Placement,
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


def _mirrored(sign: float, low: float, high: float) -> tuple[float, float]:
    """Return the range from `low` to `high`, mirrored around 0 W if `sign` is -1."""
    return (min(sign * low, sign * high), max(sign * low, sign * high))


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


_ZERO_DEFAULT = pytest.mark.parametrize(
    "factory",
    [
        lambda: OverlappingShiftingMatryoshka(
            timedelta(seconds=60.0), DefaultPower.ZERO
        ),
        lambda: OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
    ],
    ids=["shifting", "override"],
)
"""A new algorithm for each test, with a default power of 0 W."""


@_ZERO_DEFAULT
async def test_resent_proposal_keeps_results_and_renews_age(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]],
) -> None:
    """A resent proposal that changes nothing keeps the walk, and doesn't expire."""
    algorithm = factory()
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(B, C)],
    )
    now = asyncio.get_event_loop().time()
    tester.propose(_ids(A, B), priority=5, power=50.0, creation_time=now - 50.0)
    tester.propose(_ids(B, C), priority=1, power=20.0, creation_time=now - 50.0)
    # pylint: disable=protected-access
    walked = algorithm._walked
    assert walked is not None

    tester.propose(_ids(A, B), priority=5, power=50.0, creation_time=now)
    assert algorithm._walked is walked

    algorithm.drop_old_proposals(now + 20.0)
    assert algorithm.get_status(_ids(A, B), 5).allocated_power is not None
    assert algorithm.get_status(_ids(B, C), 1).allocated_power is None

    tester.calculate()
    walked = algorithm._walked
    tester.propose(_ids(A, B), priority=5, power=40.0, creation_time=now)
    assert algorithm._walked is not walked
    # pylint: enable=protected-access


@_ZERO_DEFAULT
async def test_resent_proposal_with_new_bounds_changes_results(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]],
) -> None:
    """A resent proposal with the same power and new bounds is used."""
    algorithm = factory()
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(B, C)],
    )
    tester.propose(_ids(A, B), priority=5, power=None, bounds=(-50.0, 50.0))
    tester.propose(_ids(B, C), priority=1, power=150.0)
    assert tester.target(B) + tester.target(C) == pytest.approx(150.0)

    tester.propose(_ids(A, B), priority=5, power=None, bounds=(-20.0, 20.0))
    assert tester.target(A) + tester.target(B) <= 20.0 + 1e-6
    assert tester.target(B) + tester.target(C) == pytest.approx(120.0)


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


@pytest.mark.parametrize(
    "algorithm",
    [
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
    ],
    ids=["shifting", "override"],
)
async def test_split_keeps_targets_until_bounds(
    algorithm: BucketAlgorithm[typing.Any],
) -> None:
    """A split bucket keeps its target power until its parts have bounds."""
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B, C), _ids(A)],
    )
    tester.propose(_ids(A, B, C), priority=2, power=-150.0)
    tester.propose(_ids(A), priority=1, power=60.0)
    pool_target = algorithm.get_status(_ids(A, B, C), 2).target_power

    # A new pool splits {B, C}.  Until both parts have bounds, nothing is sent for
    # the buckets of the pools that share them, and the reports don't change.
    algorithm.add_pool(_ids(C))
    tester.propose(_ids(C), priority=3, power=-20.0)
    assert not tester.algorithm.calculate_targets()
    assert algorithm.get_status(_ids(A, B, C), 2).target_power == pool_target
    assert algorithm.get_status(_ids(A), 1).allocated_power is not None
    algorithm.update_bounds(_ids(B), _system_bounds(-100.0, 100.0))
    assert not tester.algorithm.calculate_targets()

    algorithm.update_bounds(_ids(C), _system_bounds(-100.0, 100.0))
    sent = tester.calculate()
    assert set(sent) == {_ids(A), _ids(B), _ids(C)}


@_ZERO_DEFAULT
async def test_split_keeps_reported_bounds_until_parts_have_bounds(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]],
) -> None:
    """A pool reports its last bounds until the parts of a split bucket have bounds."""
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    tester.propose(_ids(A, B), priority=1, power=30.0)
    full = timeseries.Bounds(Power.from_watts(-200.0), Power.from_watts(200.0))
    assert algorithm.get_status(_ids(A, B), 1).bounds == full

    # Only A has bounds yet, so B would count as 0 W to 0 W.
    algorithm.add_pool(_ids(B))
    algorithm.update_bounds(_ids(A), _system_bounds(-100.0, 100.0))
    assert not tester.calculate()
    assert algorithm.get_status(_ids(A, B), 1).bounds == full

    algorithm.update_bounds(_ids(B), _system_bounds(-50.0, 50.0))
    assert tester.calculate()
    assert algorithm.get_status(_ids(A, B), 1).bounds == timeseries.Bounds(
        Power.from_watts(-150.0), Power.from_watts(150.0)
    )


@_ZERO_DEFAULT
async def test_pool_without_proposals_keeps_bounds_while_sharing_pool_waits(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]],
) -> None:
    """A pool without proposals keeps its last bounds while a sharing pool waits."""
    algorithm = factory()
    bounds = {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)}
    tester = Harness(algorithm, bounds, [_ids(A, B, C), _ids(C)])
    tester.propose(_ids(A, B, C), priority=10, power=150.0, bounds=(120.0, 180.0))
    before = algorithm.get_status(_ids(C), 1).bounds
    assert before is not None
    assert before != algorithm.get_status(_ids(A, B, C), 10).bounds

    # {A} splits {A, B}, so {A, B, C} waits.  {C} has its bounds and no proposals,
    # but its bounds depend on the proposal that waits.
    algorithm.add_pool(_ids(A))
    assert not tester.calculate()
    assert algorithm.get_status(_ids(C), 1).bounds == before
    algorithm.update_bounds(_ids(A), _system_bounds(*bounds[A]))
    assert not tester.calculate()
    assert algorithm.get_status(_ids(C), 1).bounds == before

    algorithm.update_bounds(_ids(B), _system_bounds(*bounds[B]))
    assert tester.calculate()
    assert algorithm.get_status(_ids(C), 1).bounds == before


@_ZERO_DEFAULT
async def test_new_report_of_waiting_pool_has_no_bounds(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]],
) -> None:
    """A report with no last bounds has none while its pool waits."""
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    tester.propose(_ids(A, B), priority=10, power=50.0, bounds=(40.0, 60.0))

    algorithm.add_pool(_ids(A))
    algorithm.update_bounds(_ids(A), _system_bounds(-100.0, 100.0))
    assert not tester.calculate()
    # {A} has had bounds, but shares A with {A, B}, which waits for B, and a new
    # priority of {A, B} would count B as 0 W to 0 W.  Neither has a last report.
    assert algorithm.get_status(_ids(A), 1).bounds is None
    assert algorithm.get_status(_ids(A, B), 3).bounds is None

    algorithm.update_bounds(_ids(B), _system_bounds(-100.0, 100.0))
    assert tester.calculate()
    for pool, priority in ((_ids(A), 1), (_ids(A, B), 3)):
        report = algorithm.get_status(pool, priority).bounds
        assert report is not None
        assert report.upper.as_watts() <= 100.0 * len(pool)


@_ZERO_DEFAULT
async def test_withdrawn_proposal_of_waiting_pool_has_no_allocated_power(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]],
) -> None:
    """A proposal withdrawn while its pool waits has no allocated power any more."""
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    tester.propose(_ids(A, B), priority=10, power=30.0, bounds=(0.0, 100.0))
    tester.propose(_ids(A, B), priority=5, power=20.0)
    assert algorithm.get_status(_ids(A, B), 10).allocated_power is not None
    kept = algorithm.get_status(_ids(A, B), 5).allocated_power
    assert kept is not None

    algorithm.add_pool(_ids(B))
    assert not tester.propose(_ids(A, B), priority=10, power=None)
    assert algorithm.get_status(_ids(A, B), 10).allocated_power is None
    # The other proposal keeps the power of the last calculation.
    assert algorithm.get_status(_ids(A, B), 5).allocated_power == kept

    for bucket in algorithm.buckets:
        algorithm.update_bounds(bucket, _system_bounds(-100.0, 100.0))
    tester.calculate()
    assert algorithm.get_status(_ids(A, B), 10).allocated_power is None
    assert algorithm.get_status(_ids(A, B), 5).allocated_power == Power.from_watts(20.0)


_ALGORITHM_AND_DEFAULT = pytest.mark.parametrize(
    "factory, default",
    [
        (
            lambda: OverlappingShiftingMatryoshka(
                timedelta(seconds=60.0), DefaultPower.ZERO
            ),
            0.0,
        ),
        (
            lambda: OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
            100.0,
        ),
    ],
    ids=["shifting", "override"],
)
"""A new algorithm for each test, with the default power of its buckets in watts."""


@_ALGORITHM_AND_DEFAULT
async def test_split_bucket_gets_default_after_withdrawal(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]], default: float
) -> None:
    """A withdrawal while split buckets wait sends the default once bounds come."""
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    tester.propose(_ids(A, B), priority=1, power=60.0)
    algorithm.add_pool(_ids(B))
    assert not tester.calculate()
    assert not tester.propose(_ids(A, B), priority=1, power=None)
    algorithm.update_bounds(_ids(A), _system_bounds(-100.0, 100.0))
    assert tester.calculate() == {_ids(A): Power.from_watts(default)}
    algorithm.update_bounds(_ids(B), _system_bounds(-100.0, 100.0))
    assert tester.calculate() == {_ids(B): Power.from_watts(default)}
    assert not tester.calculate()


@_ALGORITHM_AND_DEFAULT
async def test_split_bucket_keeps_power_after_expiry(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]], default: float
) -> None:
    """An expiry while split buckets wait sends nothing once bounds come."""
    del default
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    now = asyncio.get_event_loop().time()
    tester.propose(_ids(A, B), priority=1, power=60.0, creation_time=now - 59.0)
    algorithm.add_pool(_ids(B))
    algorithm.drop_old_proposals(now + 2.0)
    assert not tester.calculate()
    for bucket in algorithm.buckets:
        algorithm.update_bounds(bucket, _system_bounds(-100.0, 100.0))
    assert not tester.calculate()


@_ALGORITHM_AND_DEFAULT
async def test_split_bucket_new_proposal_wins_over_pending_default(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]], default: float
) -> None:
    """A proposal that covers a waiting bucket again sets its power, not the default."""
    del default
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    tester.propose(_ids(A, B), priority=1, power=60.0)
    algorithm.add_pool(_ids(B))
    tester.propose(_ids(A, B), priority=1, power=None)
    tester.propose(_ids(A, B), priority=1, power=40.0)
    for bucket in algorithm.buckets:
        algorithm.update_bounds(bucket, _system_bounds(-100.0, 100.0))
    sent = tester.calculate()
    assert sum(sent.values(), Power.zero()) == Power.from_watts(40.0)


@_ALGORITHM_AND_DEFAULT
async def test_split_bucket_without_inclusion_bounds_gets_nothing(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]], default: float
) -> None:
    """A bucket whose first bounds are unavailable gets no default, as for one pool."""
    del default
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    tester.propose(_ids(A, B), priority=1, power=60.0)
    algorithm.add_pool(_ids(B))
    tester.propose(_ids(A, B), priority=1, power=None)
    algorithm.update_bounds(
        _ids(B),
        _base_types.SystemBounds(
            timestamp=datetime.now(tz=timezone.utc),
            inclusion_bounds=None,
            exclusion_bounds=None,
        ),
    )
    assert not tester.calculate()
    algorithm.update_bounds(_ids(B), _system_bounds(-100.0, 100.0))
    assert not tester.calculate()


@_ALGORITHM_AND_DEFAULT
async def test_pending_default_dropped_by_new_proposal_then_expiry(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]], default: float
) -> None:
    """A waiting default that a proposal replaced is not sent when that one expires."""
    del default
    algorithm = factory()
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_ids(A, B)])
    now = asyncio.get_event_loop().time()
    tester.propose(_ids(A, B), priority=1, power=60.0)
    algorithm.add_pool(_ids(B))
    tester.propose(_ids(A, B), priority=1, power=None)
    tester.propose(_ids(A, B), priority=1, power=40.0, creation_time=now - 59.0)
    for bucket in algorithm.buckets:
        algorithm.update_bounds(bucket, _system_bounds(-100.0, 100.0))
    assert tester.calculate()
    algorithm.drop_old_proposals(now + 2.0)
    assert not tester.calculate()


@_ALGORITHM_AND_DEFAULT
async def test_pending_default_survives_another_split(
    factory: typing.Callable[[], BucketAlgorithm[typing.Any]], default: float
) -> None:
    """A bucket split again while its default waits passes it on to its parts."""
    algorithm = factory()
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B, C)],
    )
    tester.propose(_ids(A, B, C), priority=1, power=60.0)
    algorithm.add_pool(_ids(C))
    tester.propose(_ids(A, B, C), priority=1, power=None)
    algorithm.add_pool(_ids(B))
    for bucket in algorithm.buckets:
        algorithm.update_bounds(bucket, _system_bounds(-100.0, 100.0))
    assert tester.calculate() == {
        _ids(A): Power.from_watts(default),
        _ids(B): Power.from_watts(default),
        _ids(C): Power.from_watts(default),
    }


async def test_sharing_pools_wait_with_a_waiting_pool() -> None:
    """Pools that share buckets with a waiting pool, directly or not, wait with it."""
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(B, C)],
    )
    tester.propose(_ids(A, B), priority=2, power=50.0)
    tester.propose(_ids(B, C), priority=1, power=20.0)
    # D has no bounds yet, so {C, D} waits, {B, C} with it, because it shares C, and
    # {A, B} with them, because it shares B.
    algorithm.add_pool(_ids(C, D))
    assert not tester.propose(_ids(C, D), priority=3, power=10.0)
    assert not tester.propose(_ids(B, C), priority=1, power=150.0)
    algorithm.update_bounds(_ids(D), _system_bounds(-100.0, 100.0))
    sent = tester.calculate()
    assert set(sent) == {_ids(A), _ids(B), _ids(C), _ids(D)}
    assert sum(sent.values(), Power.zero()).as_watts() == pytest.approx(210.0)


async def test_pool_without_proposals_does_not_make_sharing_pools_wait() -> None:
    """A pool without proposals doesn't make the pools it shares buckets with wait.

    D has no bounds yet, so {A, D} waits.  {A, B} shares A with it and B with
    {B, C}, but has no proposals, so {B, C} doesn't wait.
    """
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(B, C)],
    )
    tester.propose(_ids(B, C), priority=1, power=20.0)
    algorithm.add_pool(_ids(A, D))
    tester.propose(_ids(A, D), priority=3, power=10.0)
    sent = tester.propose(_ids(B, C), priority=1, power=30.0)
    assert set(sent) == {_ids(B), _ids(C)}
    assert sum(sent.values(), Power.zero()).as_watts() == pytest.approx(30.0)


async def test_bucket_with_unavailable_first_bounds_takes_no_power() -> None:
    """A bucket takes no power if the first system bounds it receives are unavailable.

    They have no inclusion bounds.
    """
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    tester = Harness(algorithm, {A: (-100.0, 100.0)}, [_ids(A)])
    algorithm.add_pool(_ids(A, B))
    algorithm.update_bounds(
        _ids(B),
        _base_types.SystemBounds(
            timestamp=datetime.now(tz=timezone.utc),
            inclusion_bounds=None,
            exclusion_bounds=None,
        ),
    )
    tester.propose(_ids(A, B), priority=1, power=150.0)
    assert tester.target(A) == pytest.approx(100.0)
    assert tester.target(B) == pytest.approx(0.0)
    assert algorithm.get_status(_ids(A, B), 1).allocated_power == Power.from_watts(
        100.0
    )


async def test_unavailable_bounds_report() -> None:
    """Unavailable bounds are reported as the single-pool algorithms report them."""
    unavailable = _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=None,
        exclusion_bounds=None,
    )
    shifting = OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO)
    override = OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO)
    for algorithm in (shifting, override):
        algorithm.add_pool(_ids(A))
        algorithm.update_bounds(_ids(A), unavailable)
    assert shifting.get_status(_ids(A), 1).bounds == timeseries.Bounds(
        Power.zero(), Power.zero()
    )
    assert override.get_status(_ids(A), 1).bounds is None


@pytest.fixture
def pv() -> Harness:
    """PV inverters A of 400 W and B of 200 W, with pools {A, B} and {B}."""
    return Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
        {A: (-400.0, 0.0), B: (-200.0, 0.0)},
        [_ids(A, B), _ids(B)],
    )


async def test_matryoshka_budget_caps_default(pv: Harness) -> None:
    """Bounds over several buckets limit default powers spread by the buckets' room."""
    pv.propose(_ids(A, B), priority=10, power=None, bounds=(-300.0, None))
    assert pv.target(A) == pytest.approx(-200.0)
    assert pv.target(B) == pytest.approx(-100.0)

    # Curtailing B leaves the rest of the budget to A.
    pv.propose(_ids(B), priority=5, power=-50.0)
    assert pv.target(A) == pytest.approx(-250.0)
    assert pv.target(B) == pytest.approx(-50.0)

    report = pv.algorithm.get_status(_ids(B), 5)
    assert report.allocated_power == Power.from_watts(-50.0)
    assert report.target_power == Power.from_watts(-50.0)
    report = pv.algorithm.get_status(_ids(A, B), 10)
    assert report.target_power is not None
    assert report.target_power.as_watts() == pytest.approx(-300.0)
    assert report.allocated_power is None


async def test_matryoshka_lower_priority_takes_budget_first(pv: Harness) -> None:
    """Lower priorities use a shared budget before the higher ones fill the rest."""
    pv.propose(_ids(A, B), priority=20, power=None, bounds=(-300.0, None))
    pv.propose(_ids(A, B), priority=10, power=-400.0)
    pv.propose(_ids(B), priority=5, power=-200.0)
    assert pv.target(B) == pytest.approx(-200.0)
    assert pv.target(A) == pytest.approx(-100.0)


async def test_matryoshka_lowest_priority_owns_bucket(pv: Harness) -> None:
    """A bucket's power belongs to the lowest-priority proposal covering it."""
    pv.propose(_ids(A, B), priority=10, power=-120.0)
    assert pv.target(A) + pv.target(B) == pytest.approx(-120.0)

    pv.propose(_ids(B), priority=5, power=-20.0)
    assert pv.target(B) == pytest.approx(-20.0)
    # The pool {A, B} keeps only A, and puts the rest of its power there, so that its
    # total stays at the power it proposed.
    assert pv.target(A) == pytest.approx(-100.0)

    report = pv.algorithm.get_status(_ids(A, B), 10)
    assert report.allocated_power == Power.from_watts(-100.0)
    assert report.target_power is not None
    assert report.target_power.as_watts() == pytest.approx(-120.0)

    # When the lower priority pool takes more than the whole proposal, the rest
    # can't be produced, so A gets 0 W.
    pv.propose(_ids(B), priority=5, power=-150.0)
    assert pv.target(B) == pytest.approx(-150.0)
    assert pv.target(A) == pytest.approx(0.0)

    # Bounds of the lower priority pool come from its own bucket.
    report = pv.algorithm.get_status(_ids(B), 5)
    assert report.bounds is not None
    assert report.bounds.lower.as_watts() == pytest.approx(-200.0)
    assert report.bounds.upper.as_watts() == pytest.approx(0.0)


async def test_no_bounds_before_system_bounds() -> None:
    """A pool without system bounds yet reports no bounds."""
    for algorithm in (
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
    ):
        algorithm.add_pool(_ids(A))
        assert algorithm.get_status(_ids(A), 1).bounds is None


async def test_empty_pool_is_ignored() -> None:
    """A proposal for a pool without components sets nothing."""
    for algorithm in (
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
    ):
        algorithm.add_pool(frozenset())
        algorithm.update_proposal(
            Proposal(
                component_ids=frozenset(),
                source_id="actor",
                preferred_power=Power.from_watts(500.0),
                bounds=timeseries.Bounds(None, None),
                priority=1,
                creation_time=asyncio.get_event_loop().time(),
            )
        )
        assert not algorithm.calculate_targets()
        assert algorithm.get_status(frozenset(), 1).allocated_power is None


async def test_unknown_pool_raises_and_unknown_bucket_is_ignored() -> None:
    """Proposals for unknown pools are refused, and bounds of unknown buckets ignored."""
    for algorithm in (
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
    ):
        algorithm.add_pool(_ids(A, B))
        with pytest.raises(ValueError):
            algorithm.update_proposal(
                Proposal(
                    component_ids=_ids(A),
                    source_id="actor",
                    preferred_power=Power.from_watts(10.0),
                    bounds=timeseries.Bounds(None, None),
                    priority=1,
                    creation_time=asyncio.get_event_loop().time(),
                )
            )
        # Bounds for A before it is a bucket of its own don't count for the bucket
        # that a new pool makes of it later.
        algorithm.update_bounds(_ids(A), _system_bounds(-100.0, 100.0))
        algorithm.add_pool(_ids(A))
        assert not algorithm.has_had_bounds(_ids(A))


async def test_matryoshka_bounds_dont_follow_own_power(pv: Harness) -> None:
    """The bounds reported to a pool don't shrink to the power it proposed."""
    pv.propose(_ids(A, B), priority=10, power=None, bounds=(-300.0, None))
    for power in (-50.0, -200.0):
        pv.propose(_ids(B), priority=5, power=power)
        report = pv.algorithm.get_status(_ids(B), 5)
        assert report.bounds is not None
        assert report.bounds.lower.as_watts() == pytest.approx(-200.0)
    assert pv.target(B) == pytest.approx(-200.0)
    assert pv.target(A) == pytest.approx(-100.0)


async def test_matryoshka_report_after_expiry() -> None:
    """A bucket whose last proposal expired has no target until it gets a new one."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(C), _ids(B, C), _ids(A, B)],
    )
    now = asyncio.get_event_loop().time()
    tester.propose(_ids(C), priority=3, power=0.0, creation_time=now - 70.0)
    tester.propose(_ids(A, B), priority=4, power=100.0, bounds=(80.0, 180.0))
    assert tester.target(C) == pytest.approx(0.0)

    tester.algorithm.drop_old_proposals(now)
    # As with the default power manager, the expired pool's report has no target.
    assert tester.algorithm.get_status(_ids(C), 3).target_power is None
    # A budget over {B, C} makes the report of {A, B} look at C, which lost its
    # last proposal and its target since the last calculation.
    tester.algorithm.update_proposal(
        Proposal(
            component_ids=_ids(B, C),
            source_id="actor-9",
            preferred_power=None,
            bounds=timeseries.Bounds(Power.from_watts(-50.0), Power.from_watts(150.0)),
            priority=9,
            creation_time=now,
        )
    )
    assert tester.algorithm.get_status(_ids(C), 3).target_power is None
    assert tester.algorithm.get_status(_ids(A, B), 4).bounds is not None


async def test_lower_priority_gets_reachable_upper_bound() -> None:
    """A lower priority gets the whole upper bound it is told it has."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {
            A: (-1.7782083075542348, 6.973820243595826),
            B: (-1.971381358846899, 2.4732846743497676),
            C: (-8.559563864315269, 4.334703999811721),
        },
        [_ids(A, B), _ids(B, C)],
    )
    tester.propose(
        _ids(B, C),
        priority=5,
        power=1.0,
        bounds=(-2.1378735286250734, 3.754561128824191),
    )
    tester.propose(_ids(A, B), priority=1, power=1e9)
    report = tester.algorithm.get_status(_ids(A, B), 1)
    assert report.allocated_power is not None
    assert report.bounds is not None
    assert report.allocated_power.as_watts() == pytest.approx(
        report.bounds.upper.as_watts(), abs=1e-6
    )


@pytest.mark.parametrize(
    "default_power", [DefaultPower.MIN, DefaultPower.MAX, DefaultPower.ZERO]
)
async def test_matryoshka_bounds_between_single_pools(
    default_power: DefaultPower,
) -> None:
    """A pool's bounds limit a lower one-bucket proposal, given a higher one's power."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), default_power),
        {A: (-400.0, 0.0), B: (-400.0, 0.0)},
        [_ids(A, B), _ids(A), _ids(B)],
    )
    tester.propose(_ids(B), priority=20, power=-200.0)
    tester.propose(_ids(A, B), priority=10, power=None, bounds=(-300.0, None))
    # Without a proposal for A, its default power keeps the bounds.
    if default_power is not DefaultPower.ZERO:
        assert tester.target(A) + tester.target(B) >= -300.0 - 1e-6
    tester.propose(_ids(A), priority=5, power=-400.0)
    # B keeps the power of priority 20, so A gets what the bounds of priority 10
    # leave: -300 W - -200 W.
    assert (tester.target(A), tester.target(B)) == pytest.approx((-100.0, -200.0))
    report = tester.algorithm.get_status(_ids(A), 5)
    assert report.bounds is not None
    assert report.bounds.lower.as_watts() == pytest.approx(-100.0)
    assert report.bounds.upper.as_watts() == pytest.approx(0.0)


async def test_matryoshka_bounds_between_single_pools_chain() -> None:
    """Each proposal for one bucket gets what the bounds and powers above it leave."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(B, C), _ids(A, B), _ids(A), _ids(B), _ids(C)],
    )
    tester.propose(_ids(C), priority=30, power=100.0)
    tester.propose(_ids(B, C), priority=25, power=None, bounds=(None, 120.0))
    tester.propose(_ids(B), priority=20, power=100.0)
    tester.propose(_ids(A, B), priority=10, power=None, bounds=(None, 50.0))
    tester.propose(_ids(A), priority=5, power=100.0)
    # B is limited by C's 100 W to 20 W, and A by B's 20 W to 30 W.
    assert (tester.target(A), tester.target(B), tester.target(C)) == pytest.approx(
        (30.0, 20.0, 100.0)
    )


async def test_matryoshka_bounds_between_single_pools_under_higher_bounds() -> None:
    """Bounds between two proposals hold when bounds above both limit the same pool."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [_ids(A, B), _ids(A), _ids(B)],
    )
    tester.propose(_ids(A, B), priority=30, power=None, bounds=(-50.0, 150.0))
    tester.propose(_ids(B), priority=20, power=100.0)
    tester.propose(_ids(A, B), priority=10, power=None, bounds=(None, 120.0))
    tester.propose(_ids(A), priority=5, power=100.0)
    # B keeps its 100 W within the bounds of priority 30, and A gets what the bounds
    # of priority 10 leave.
    assert (tester.target(A), tester.target(B)) == pytest.approx((20.0, 100.0))


async def test_matryoshka_bounds_of_a_bucket_below_bounds_of_its_pool() -> None:
    """Bounds of a pool hold over the bounds of one of its buckets below them."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 100.0), B: (0.0, 100.0)},
        [_ids(A, B), _ids(A), _ids(B)],
    )
    tester.propose(_ids(B), priority=20, power=40.0)
    tester.propose(_ids(A, B), priority=10, power=None, bounds=(None, 50.0))
    tester.propose(_ids(A), priority=7, power=None, bounds=(20.0, None))
    tester.propose(_ids(A), priority=5, power=30.0)
    # With B at 40 W, A can't keep both bounds, and those of priority 10 are higher.
    assert (tester.target(A), tester.target(B)) == pytest.approx((10.0, 40.0))


async def test_matryoshka_spread_keeps_lower_bounds() -> None:
    """A proposal spread over several buckets leaves room for the bounds below it."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 100.0), B: (0.0, 100.0), C: (0.0, 100.0), D: (0.0, 100.0)},
        [_ids(A, B), _ids(C), _ids(A, C, D), _ids(D)],
    )
    tester.propose(_ids(A, B), priority=20, power=100.0)
    tester.propose(_ids(C), priority=15, power=100.0)
    tester.propose(_ids(A, C, D), priority=10, power=None, bounds=(None, 100.0))
    tester.propose(_ids(D), priority=5, power=30.0)
    # The 100 W of priority 20 go to B, so that A, C and D can keep the bounds of
    # priority 10 with the 100 W of priority 15 in C.  D gets what is left.
    assert (
        tester.target(A),
        tester.target(B),
        tester.target(C),
        tester.target(D),
    ) == pytest.approx((0.0, 100.0, 100.0, 0.0))


async def test_matryoshka_spread_keeps_limits_of_default_powers() -> None:
    """A spread keeps the bounds of a lower pool that has no power of its own.

    The bounds of {B} bind no candidate, only the default power of B, which {A, B}
    sets, so the spread keeps B at 10 W or less: the 100 W go to A and B in
    proportion to their room of 100 W and 10 W.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [_ids(A, B), _ids(B)],
    )
    tester.propose(_ids(A, B), priority=5, power=100.0)
    tester.propose(_ids(B), priority=1, power=None, bounds=(None, 10.0))
    assert (tester.target(A), tester.target(B)) == pytest.approx(
        (100.0 * 100.0 / 110.0, 100.0 * 10.0 / 110.0)
    )


async def test_matryoshka_spread_a_higher_pool_depends_on_keeps_room() -> None:
    """A spread a higher-priority pool depends on leaves room for the bounds below it.

    The bounds of priority 10 only limit the proposals with lower priorities, but the
    spread of priority 20 keeps them where the totals set so far allow it.
    """
    e, f = ComponentId(5), ComponentId(6)
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {component: (0.0, 100.0) for component in (A, B, C, D, e, f)},
        [_ids(B, C), _ids(D, f), _ids(A, B), _ids(f), _ids(A, D, e), _ids(e)],
    )
    tester.propose(_ids(B, C), priority=30, power=150.0)
    tester.propose(_ids(D, f), priority=25, power=100.0)
    tester.propose(_ids(A, B), priority=20, power=100.0)
    tester.propose(_ids(f), priority=15, power=0.0)
    tester.propose(_ids(A, D, e), priority=10, power=None, bounds=(None, 100.0))
    tester.propose(_ids(e), priority=5, power=30.0)
    # {B, C} puts what {A, B} leaves in B into C.  The spread of {A, B} is chosen
    # with the 100 W of {D, f} in D, so that A and the 0 W left for e keep the
    # bounds of priority 10.
    assert [tester.target(c) for c in (A, B, C, D, e, f)] == pytest.approx(
        [0.0, 100.0, 50.0, 100.0, 0.0, 0.0]
    )


async def test_matryoshka_ignores_proposal_that_needs_its_buckets_at_zero() -> None:
    """A proposal is ignored when the bounds above hold only with its buckets at 0 W."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-50.0, 0.0), B: (10.0, 50.0)},
        [_ids(A, B), _ids(A)],
    )
    tester.propose(_ids(A, B), priority=5, power=None, bounds=(0.0, 0.0))
    tester.propose(_ids(A), priority=2, power=None, bounds=(0.0, 0.0))
    tester.propose(_ids(A, B), priority=1, power=0.0)
    # Used, the proposal of priority 1 would set B to at least 10 W, so that A can't
    # keep both bounds above it.  So it is ignored, and both stay at 0 W.
    assert (tester.target(A), tester.target(B)) == pytest.approx((0.0, 0.0))


async def test_matryoshka_zero_default_report_counts_own_buckets_as_set() -> None:
    """The bounds reported to a new actor are those it can reach once it proposes.

    No proposal sets B, so it stays at 0 W, and then the bounds of {A, B} need A at
    10 W or more, which leaves out the bounds of {A}.  Once the actor for {A, B}
    proposes a power, B is set and the bounds of {A} hold, so the report counts B as
    set.  New bounds of {A} change that report.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 50.0), B: (10.0, 50.0)},
        [_ids(A), _ids(B), _ids(A, B)],
    )
    tester.propose(_ids(A, B), priority=36, power=None, bounds=(-6.8, 68.1))
    tester.propose(_ids(A), priority=29, power=5.5, bounds=(1.2, 4.6))

    def report_edges() -> tuple[float, float]:
        report = tester.algorithm.get_status(_ids(A, B), 20).bounds
        assert report is not None
        return (report.lower.as_watts(), report.upper.as_watts())

    edges = report_edges()
    assert edges == pytest.approx((11.2, 54.6))
    for edge in edges:
        tester.propose(_ids(A, B), priority=20, power=edge)
        allocated = tester.algorithm.get_status(_ids(A, B), 20).allocated_power
        assert allocated is not None
        assert allocated.as_watts() == pytest.approx(edge)
    tester.propose(_ids(A, B), priority=20, power=None)
    assert report_edges() == pytest.approx((11.2, 54.6))
    tester.propose(_ids(A), priority=29, power=5.5, bounds=(2.0, 3.0))
    assert report_edges() == pytest.approx((12.0, 53.0))


async def test_matryoshka_bounds_at_the_end_of_the_range() -> None:
    """Bounds that just reach the end of the range left by the bounds above are kept."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
        {A: (-50.0, 0.0), B: (-50.0, 0.0), C: (-50.0, 0.0)},
        [_ids(A), _ids(A, B, C), _ids(A, B)],
    )
    tester.propose(_ids(A, B, C), priority=3, power=None, bounds=(-1.2, None))
    # A and B together can't go below -1.2 W, which is just what these bounds ask.
    tester.propose(_ids(A, B), priority=1, power=None, bounds=(None, -1.2))
    assert tester.target(A) + tester.target(B) == pytest.approx(-1.2)
    assert tester.target(C) == pytest.approx(0.0)


async def test_matryoshka_lower_bound_above_zero() -> None:
    """A bucket that must take some power is part of the pool's total."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
        {A: (0.0, 10_000.0), B: (0.0, 10_000.0)},
        [_ids(A), _ids(A, B)],
    )
    tester.propose(_ids(A), priority=10, power=None, bounds=(2000.0, 5000.0))
    tester.propose(_ids(A, B), priority=1, power=3000.0)
    assert tester.target(A) >= 2000.0
    assert tester.target(A) + tester.target(B) == pytest.approx(3000.0)


@pytest.mark.parametrize("sign", [1.0, -1.0])
async def test_matryoshka_bounds_moved_to_zero_keep_inclusion_bounds(
    sign: float,
) -> None:
    """A bucket whose bounds moved to 0 W stays within its bounds if it can't be 0 W.

    Bounds that are inside a bucket's exclusion bounds move to 0 W for the proposals
    below them.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
        {A: _mirrored(sign, 1000.0, 3000.0), B: _mirrored(sign, 1000.0, 3000.0)},
        [_ids(A), _ids(A, B)],
        exclusion=_mirrored(sign, 0.0, 4000.0),
    )
    tester.propose(_ids(A, B), priority=2, power=sign * 3500.0)
    # The bounds narrow A to 1000 W to 1500 W, inside its exclusion bounds, so they
    # move to 0 W for the proposals below.
    tester.propose(
        _ids(A), priority=1, power=None, bounds=_mirrored(sign, -1000.0, 1500.0)
    )
    # B can't take more than 3000 W, so A can't be at 0 W.  It takes the power of
    # its bounds nearest to 0 W, not a power between 0 W and its bounds.
    assert tester.target(A) == pytest.approx(sign * 1000.0)
    assert tester.target(B) == pytest.approx(sign * 2500.0)


@pytest.fixture
def ev_chargers() -> Harness:
    """EV chargers of 22 kW that need at least 4140 W when charging."""
    return Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
        {A: (0.0, 22_000.0), B: (0.0, 22_000.0), C: (0.0, 22_000.0)},
        [_ids(A, B), _ids(B, C)],
        exclusion=(0.0, 4140.0),
    )


@pytest.mark.parametrize("limit", [5000.0, 7000.0])
async def test_matryoshka_exclusion_keeps_higher_bounds(
    ev_chargers: Harness, limit: float
) -> None:
    """Moving power out of the exclusion bounds keeps the bounds set above."""
    ev_chargers.propose(_ids(A, B), priority=10, power=None, bounds=(None, limit))
    ev_chargers.propose(_ids(A, B), priority=1, power=limit)
    targets = [ev_chargers.target(A), ev_chargers.target(B)]
    assert sum(targets) == pytest.approx(limit)
    for target in targets:
        assert target == pytest.approx(0.0) or target >= 4140.0


async def test_matryoshka_bounds_inside_exclusion_are_ignored(
    ev_chargers: Harness,
) -> None:
    """Bounds of a pool inside its exclusion bounds are not used, as for one bucket."""
    ev_chargers.propose(_ids(A, B), priority=10, power=None, bounds=(1000.0, 2000.0))
    ev_chargers.propose(_ids(A, B), priority=1, power=10_000.0)
    assert ev_chargers.target(A) + ev_chargers.target(B) == pytest.approx(10_000.0)


def _broken_bounds_warning(priority: int, *ids: ComponentId) -> str:
    """Return the warning about the broken bounds of a proposal for some components."""
    return (
        f"OverlappingMatryoshka: The bounds of the proposal of actor-{priority} for "
        f"component IDs {sorted(ids)} can't be kept with the powers that its components "
        "can take, so their total power is outside them."
    )


def _not_spread_warning(
    priority: int, ids: list[ComponentId], buckets: list[list[ComponentId]]
) -> str:
    """Return the warning about a proposal's power that could not be spread."""
    return (
        f"OverlappingMatryoshka: The power of the proposal of actor-{priority} for "
        f"component IDs {ids} could not be spread over its buckets {buckets}, which "
        "get the default power."
    )


@pytest.fixture
async def misplaced() -> Harness:
    """Bounds of {A, B} that a proposal for A can't keep with the power set for B.

    B's 2000 W is inside its exclusion bounds, so B goes to 0 W.  With a proposal of
    priority 5 for A, A takes 9000 W, the total nearest to the bounds, and the bounds
    of priority 10 are warned about with `_broken_bounds_warning(10, A, B)`.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (8000.0, 9000.0), B: (0.0, 22_000.0), C: (0.0, 1000.0)},
        [_ids(A, B), _ids(A), _ids(B), _ids(C)],
        exclusion=(0.0, 4140.0),
    )
    tester.propose(_ids(A, B), priority=10, power=None, bounds=(10_000.0, 11_000.0))
    tester.propose(_ids(B), priority=8, power=2000.0)
    return tester


async def test_report_does_not_repeat_placement_warning(
    misplaced: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    """A placement warning is logged by the calculation, not again by the reports."""
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        misplaced.propose(_ids(A), priority=5, power=8500.0)
        # {C} is placed after the proposal for {A}, so its probe places that
        # proposal again.
        misplaced.algorithm.get_status(_ids(C), 1)
        misplaced.algorithm.get_status(_ids(A, B), 3)
    assert [record.getMessage() for record in caplog.records] == [
        _broken_bounds_warning(10, A, B)
    ]
    assert misplaced.target(A) == pytest.approx(9000.0)


async def test_placement_warning_logged_once_while_it_lasts(
    misplaced: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    """A placement warning is logged again only after an allocation without it.

    Recalculations for other changes, and a new power for the same proposal, log it at
    DEBUG level.  Once the proposal is withdrawn, its return warns again.
    """
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger=OverlappingMatryoshka.__module__):
        misplaced.propose(_ids(A), priority=5, power=8500.0)
        # Bounds of a bucket outside the proposal's pool, and a new power.
        for upper in (999.0, 998.0):
            misplaced.algorithm.update_bounds(_ids(C), _system_bounds(0.0, upper))
            misplaced.calculate()
        misplaced.propose(_ids(A), priority=5, power=8400.0)
        misplaced.propose(_ids(A), priority=5, power=None)
        misplaced.propose(_ids(A), priority=5, power=8500.0)
    warning = _broken_bounds_warning(10, A, B)
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (logging.WARNING, warning),
        (logging.DEBUG, warning),
        (logging.DEBUG, warning),
        (logging.DEBUG, warning),
        (logging.WARNING, warning),
    ]


async def test_report_does_not_repeat_multi_bucket_placement_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bounds that a proposal for several buckets can't keep are warned about once."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 22.0), B: (0.0, 100.0), C: (0.0, 22.0), D: (0.0, 1000.0)},
        [_ids(A, C), _ids(A, B, C), _ids(D)],
        exclusion=(0.0, 41.4),
    )
    tester.propose(_ids(A, B, C), priority=11, power=26.0, bounds=(81.0, 125.0))
    tester.propose(_ids(A, B, C), priority=8, power=None, bounds=(123.0, 141.0))
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        # {A, C} can't reach the top of its exclusion bounds, so it goes to 0 W, and B
        # alone can't keep the bounds of priority 8: they move to the nearest total,
        # 100 W.
        tester.propose(_ids(A, C), priority=3, power=25.0)
        tester.propose(_ids(A, B, C), priority=5, power=83.0)
        # {D} is placed after the proposal of priority 5, so its probe places that
        # proposal again.
        tester.algorithm.get_status(_ids(D), 1)
        tester.algorithm.get_status(_ids(A, C), 3)
    assert [record.getMessage() for record in caplog.records] == [
        _broken_bounds_warning(8, A, B, C)
    ]
    assert tester.target(B) == pytest.approx(100.0)


def _broken_by_zero(sign: float = 1.0) -> Harness:
    """Bounds of {A, B, C} that a power of 0 W for A breaks.

    B takes -100 W, so the bounds of {A, B, C} leave A 2 W to 8 W, inside its
    exclusion bounds, and A goes to 0 W.  Then C alone can't keep the total at -90 W:
    the nearest total is -92 W, with C at 8 W.  The bounds of priority 30 are warned
    about once that starts, so the tests log no other warning for them.  With a sign
    of -1, all powers and bounds are mirrored.
    """
    tester = Harness(
        OverlappingMatryoshka(
            timedelta(seconds=60.0), DefaultPower.MIN if sign > 0 else DefaultPower.MAX
        ),
        {
            A: (-100.0, 100.0),
            B: _mirrored(sign, -100.0, 0.0),
            C: _mirrored(sign, 2.0, 8.0),
            D: _mirrored(sign, 0.0, 100.0),
        },
        [_ids(A, B, C), _ids(A), _ids(B), _ids(C), _ids(C, D)],
    )
    tester.algorithm.update_bounds(
        _ids(A), _system_bounds(-100.0, 100.0, (-10.0, 10.0))
    )
    tester.propose(
        _ids(A, B, C), priority=30, power=None, bounds=_mirrored(sign, -90.0, -90.0)
    )
    tester.propose(_ids(B), priority=20, power=sign * -100.0)
    tester.propose(_ids(A), priority=15, power=sign * 50.0)
    assert tester.target(A) == pytest.approx(0.0)
    assert tester.target(B) == pytest.approx(sign * -100.0)
    return tester


async def test_single_bucket_keeps_moved_limit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A proposal for one bucket keeps the moved limit.

    C takes 8 W, the total that the bounds of {A, B, C} are moved to, not its 3 W.
    """
    tester = _broken_by_zero()
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(C), priority=10, power=3.0)
    assert tester.target(C) == pytest.approx(8.0)
    assert not caplog.messages


async def test_report_after_broken_limit() -> None:
    """The report for a pool after a broken limit is the moved limit, not None."""
    tester = _broken_by_zero()
    tester.propose(_ids(C), priority=10, power=3.0)
    status = tester.algorithm.get_status(_ids(C), 10)
    assert status.bounds is not None
    assert status.bounds.lower.as_watts() == pytest.approx(8.0)
    assert status.bounds.upper.as_watts() == pytest.approx(8.0)
    assert status.allocated_power is not None
    assert status.allocated_power.as_watts() == pytest.approx(8.0)


async def test_several_buckets_keep_moved_limit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A proposal for several buckets is spread within the moved limit.

    C doesn't go to 0 W, outside its inclusion bounds.
    """
    tester = _broken_by_zero()
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(C, D), priority=10, power=30.0)
    assert tester.target(C) == pytest.approx(8.0)
    assert tester.target(D) == pytest.approx(22.0)
    assert not caplog.messages


@pytest.mark.parametrize(
    "sign, bounds, warned",
    [
        (1.0, (30.0, 30.0), True),
        (1.0, (None, 30.0), True),
        (1.0, (30.0, None), False),
        (-1.0, (-30.0, -30.0), True),
        (-1.0, (-30.0, None), True),
        (-1.0, (None, -30.0), False),
    ],
    ids=[
        "closed",
        "open-away-from-total",
        "open-towards-total",
        "mirrored-closed",
        "mirrored-open-away-from-total",
        "mirrored-open-towards-total",
    ],
)
async def test_bounds_broken_after_limits_moved_twice_warn_once(
    caplog: pytest.LogCaptureFixture,
    sign: float,
    bounds: tuple[float | None, float | None],
    warned: bool,
) -> None:
    """Bounds broken after the limits above them move twice are warned about once.

    The proposal for {C, D} is placed with the moved limit of {A, B, C}, so C takes
    8 W and D 22 W of its 30 W.  E, placed after it, can then only take 5 W for the
    bounds of {D, E}, inside its exclusion bounds, so it goes to 0 W.  The spread of
    {C, D} then can't keep both the bounds of {D, E} and its own: it takes 35 W.
    That breaks its own bounds unless they are open on that side.  With a sign of
    -1, all powers and bounds are mirrored.
    """
    tester = _broken_by_zero(sign)
    e = ComponentId(5)
    tester.algorithm.add_pool(_ids(D, e))
    tester.algorithm.add_pool(_ids(e))
    tester.algorithm.update_bounds(
        _ids(e), _system_bounds(-100.0, 100.0, (-10.0, 10.0))
    )
    tester.propose(
        _ids(D, e), priority=25, power=None, bounds=_mirrored(sign, 27.0, 27.0)
    )
    tester.propose(_ids(e), priority=5, power=sign * 3.0)
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(C, D), priority=10, power=sign * 30.0, bounds=bounds)
    assert tester.target(e) == pytest.approx(0.0)
    assert tester.target(D) == pytest.approx(sign * 27.0)
    assert tester.target(C) + tester.target(D) == pytest.approx(sign * 35.0)
    assert caplog.messages == ([_broken_bounds_warning(10, C, D)] if warned else [])


async def test_defaults_after_broken_limit(caplog: pytest.LogCaptureFixture) -> None:
    """The default powers keep the moved limit; a bucket outside it gets its own.

    The proposal for {A, C} sets A at 8 W at most for the bounds of {A, B}, inside A's
    exclusion bounds, so the spread moves A to 0 W.  B can then only come nearest to
    the total of -90 W at -92 W, and D, which no bounds of several buckets limit, gets
    its own default power.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
        {A: (-100.0, 100.0), B: (-98.0, -92.0), C: (0.0, 100.0), D: (-100.0, 0.0)},
        [_ids(A, B), _ids(A, C), _ids(D)],
    )
    tester.algorithm.update_bounds(
        _ids(A), _system_bounds(-100.0, 100.0, (-10.0, 10.0))
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(A, B), priority=20, power=None, bounds=(-90.0, -90.0))
        tester.propose(_ids(D), priority=5, power=None, bounds=(-100.0, 0.0))
        tester.propose(_ids(A, C), priority=10, power=50.0)
    assert tester.target(A) == pytest.approx(0.0)
    assert tester.target(B) == pytest.approx(-92.0)
    assert tester.target(D) == pytest.approx(-100.0)
    assert caplog.messages == [_broken_bounds_warning(20, A, B)]


async def test_spread_after_broken_limit(caplog: pytest.LogCaptureFixture) -> None:
    """A spread after a limit broke keeps the moved limit.

    The bounds of {A, B, C} and of {A, C} leave B -9 W to -7 W, inside its exclusion
    bounds, so B goes to 0 W, already with default powers.  The proposal for {A, C},
    placed before B, is spread after it: the bounds of {A, C} can't be kept with the
    bounds of {A, B, C}, so {A, C} takes -99 W.  That the bounds of {A, C} are broken
    is warned about once.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A), _ids(B), _ids(C), _ids(A, C), _ids(A, B, C)],
        exclusion=(-10.0, 10.0),
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(A, B, C), priority=47, power=None, bounds=(-101.0, -99.0))
        tester.propose(_ids(A, C), priority=25, power=None, bounds=(-92.0, -92.0))
        tester.propose(_ids(B), priority=15, power=100.0)
        tester.propose(_ids(A, C), priority=21, power=200.0, bounds=(-78.0, -68.0))
    assert tester.target(B) == pytest.approx(0.0)
    assert tester.target(A) + tester.target(C) == pytest.approx(-99.0)
    assert caplog.messages == [_broken_bounds_warning(25, A, C)]


@pytest.mark.parametrize("low", [False, True])
async def test_spread_after_moved_limit_ignores_lower_priority_bounds(
    caplog: pytest.LogCaptureFixture, low: bool
) -> None:
    """Bounds below a proposal that didn't bind it when placed don't move its total.

    The bounds of {A, B, C} leave B -9 W to -7 W next to the -92 W of {A, C}, inside
    its exclusion bounds, so B goes to 0 W.  Then {A, C} can't keep -92 W: the bounds
    of {A, B, C} move it to their nearest total, -99 W.  The bounds of priority 5 for
    C, which only limit the proposals below them, don't move it to -100 W: C takes
    the -49 W nearest to them that the total of {A, C} allows.  That is where they
    are narrowed to when they start to bind, so nothing is warned about.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
        {A: (-100.0, -50.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A), _ids(B), _ids(C), _ids(A, C), _ids(A, B, C)],
        exclusion=(-10.0, 10.0),
    )
    tester.propose(_ids(A, B, C), priority=47, power=None, bounds=(-101.0, -99.0))
    if low:
        tester.propose(_ids(C), priority=5, power=None, bounds=(-50.0, -50.0))
    tester.propose(_ids(B), priority=15, power=100.0)
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger=OverlappingMatryoshka.__module__):
        tester.propose(_ids(A, C), priority=21, power=-92.0)
    assert tester.target(B) == pytest.approx(0.0)
    assert tester.target(A) + tester.target(C) == pytest.approx(-99.0)
    if low:
        assert tester.target(C) == pytest.approx(-49.0)
    assert not caplog.records
    report = tester.algorithm.get_status(_ids(A, C), 21)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(-99.0)


def _moved_limit_harness(pool: frozenset[ComponentId]) -> Harness:
    """Bounds of {B, C} and of C that leave B -8 W, inside its exclusion bounds.

    The pools are A, B, C, {A, D}, {B, C} and the given one, and each component has
    -100 W to 100 W with exclusion bounds of -10 W to 10 W.  The bounds of {B, C} at
    -25 W have priority 50, and those of C at -17 W priority 48.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
        {cid: (-100.0, 100.0) for cid in (A, B, C, D)},
        [_ids(A), _ids(B), _ids(C), _ids(A, D), _ids(B, C), pool],
        exclusion=(-10.0, 10.0),
    )
    tester.propose(_ids(B, C), priority=50, power=None, bounds=(-25.0, -25.0))
    tester.propose(_ids(C), priority=48, power=None, bounds=(-17.0, -17.0))
    return tester


@pytest.mark.parametrize("low", [None, 10, 25])
@pytest.mark.parametrize("power", [-100.0, 50.0, 100.0])
async def test_spread_after_moved_limit_keeps_its_proposed_power(
    low: int | None, power: float
) -> None:
    """Bounds below a proposal that didn't bind it when placed don't set its power.

    The bounds of {B, C} and of C leave B -8 W, inside its exclusion bounds, so B
    goes to 0 W and the limits above {A, D} are moved.  Their nearest totals leave
    {A, D} -75 W to 125 W, so it keeps its power there.  The bounds for {A, D} at
    -60 W only limit the proposals below them: with priority 25 they bind B when it
    is placed, after {A, D}, and with priority 10 nothing.
    """
    tester = _moved_limit_harness(_ids(A, C, D))
    tester.propose(_ids(A, C, D), priority=49, power=None, bounds=(-100.0, 100.0))
    tester.propose(_ids(A, D), priority=30, power=power)
    if low is not None:
        tester.propose(_ids(A, D), priority=low, power=None, bounds=(-60.0, -60.0))
    tester.propose(_ids(B), priority=20, power=-50.0)
    assert tester.target(B) == pytest.approx(0.0)
    expected = min(max(power, -75.0), 125.0)
    assert tester.target(A) + tester.target(D) == pytest.approx(expected)
    report = tester.algorithm.get_status(_ids(A, D), 30)
    assert report.allocated_power is not None
    assert report.allocated_power.as_watts() == pytest.approx(expected)


async def test_spread_after_moved_limit_keeps_bounds_it_was_placed_with(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bounds below a proposal that bound it when placed still bind its spread.

    The proposal of priority 22 sets A, so {A, D} is placed after it, with the bounds
    of priority 25 for {A, B, D} too.  With B at -8 W, which the bounds of {B, C} and
    of C leave it, they put {A, D} at 48 W.  B then goes to 0 W, out of its exclusion
    bounds, and the limits are moved: the bounds of priority 25 still hold, so
    {A, D} takes 40 W.  Only the bounds of priority 48 for C stay broken, as C takes
    the -25 W of {B, C}, which is warned about again at DEBUG level.
    """
    tester = _moved_limit_harness(_ids(A, B, D))
    tester.propose(_ids(A, D), priority=30, power=0.0)
    tester.propose(_ids(A, B, D), priority=25, power=None, bounds=(40.0, 40.0))
    tester.propose(_ids(A), priority=22, power=30.0)
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger=OverlappingMatryoshka.__module__):
        tester.propose(_ids(B), priority=20, power=-50.0)
    assert tester.target(A) == pytest.approx(30.0)
    assert tester.target(B) == pytest.approx(0.0)
    assert tester.target(D) == pytest.approx(10.0)
    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (logging.DEBUG, _broken_bounds_warning(48, C))
    ]


async def test_new_placement_warning_of_a_warned_proposal_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A new placement warning for a proposal that was warned about is logged.

    The proposal of priority 13 for {B, C} is spread first: B takes -80 W and C
    10 W, the top of its exclusion bounds.  A + B can then only take -40 W at least,
    as the proposal of priority 23 allows, if all four buckets take more than the
    -40 W at most that the proposal of priority 39 allows, so the bounds of priority
    23 are broken.  With the proposal of priority 14 for {C, D} too, D can't make up
    for C in the total of 0 W set for {C, D}, so no powers are left for A at all.
    That is logged at WARNING level, while the broken bounds are logged at DEBUG
    level as long as they last.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 200.0), B: (-100.0, -10.0), C: (-50.0, 50.0), D: (-8.0, -5.0)},
        [_ids(A, B), _ids(B, C), _ids(C, D), _ids(A, B, C, D)],
    )
    for cid, low, high, exclusion in (
        (B, -100.0, -10.0, (-15.0, 5.0)),
        (C, -50.0, 50.0, (-10.0, 10.0)),
        (D, -8.0, -5.0, (-20.0, 0.0)),
    ):
        tester.algorithm.update_bounds(_ids(cid), _system_bounds(low, high, exclusion))
    tester.propose(_ids(A, B, C, D), priority=39, power=500.0, bounds=(None, -40.0))
    tester.propose(_ids(A, B), priority=23, power=-50.0, bounds=(-40.0, None))
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger=OverlappingMatryoshka.__module__):
        tester.propose(_ids(B, C), priority=13, power=-70.0, bounds=(35.0, None))
        tester.propose(_ids(C, D), priority=14, power=190.0, bounds=(-180.0, 85.0))
        tester.propose(_ids(C, D), priority=14, power=None)
    broken = _broken_bounds_warning(23, A, B)
    not_spread = _not_spread_warning(23, [A, B], [[A]])
    assert [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if "actor-23" in record.getMessage()
    ] == [
        (logging.WARNING, broken),
        (logging.WARNING, not_spread),
        (logging.DEBUG, broken),
        (logging.DEBUG, broken),
    ]


async def test_placement_warning_for_other_buckets_is_logged_again(
    caplog: pytest.LogCaptureFixture, mocker: MockerFixture
) -> None:
    """A placement warning about other buckets of the same proposal is logged again.

    No spread succeeds, so the proposal for {A, B} warns about the buckets it owns:
    both, then only A, once a lower proposal sets B.
    """
    mocker.patch.object(Constraints, "spread", return_value=None)
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [_ids(A, B), _ids(B)],
    )
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger=OverlappingMatryoshka.__module__):
        tester.propose(_ids(A, B), priority=10, power=50.0)
        tester.propose(_ids(B), priority=5, power=10.0)
    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (logging.WARNING, _not_spread_warning(10, [A, B], [[A], [B]])),
        (logging.WARNING, _not_spread_warning(10, [A, B], [[A]])),
    ]


async def test_bounds_broken_after_all_their_buckets_have_powers_are_warned_about(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bounds broken after all of their buckets have powers are warned about.

    A + B can stay at 9500 W, as near the bounds of priority 10 as the power of
    priority 12 allows, until B, the last of their buckets, is set: B's 2000 W is
    inside its exclusion bounds, so B goes to 0 W, and A + B is 8500 W.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (8000.0, 9000.0), B: (0.0, 22_000.0), C: (0.0, 1000.0)},
        [_ids(A, B, C), _ids(A, B), _ids(A), _ids(B)],
        exclusion=(0.0, 4140.0),
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(A, B, C), priority=12, power=9500.0)
        tester.propose(_ids(A, B), priority=10, power=None, bounds=(10_000.0, 11_000.0))
        tester.propose(_ids(A), priority=5, power=8500.0)
        tester.propose(_ids(B), priority=3, power=2000.0)
    assert tester.target(A) + tester.target(B) == pytest.approx(8500.0)
    assert caplog.messages == [_broken_bounds_warning(10, A, B)]


async def test_moved_total_of_a_spread_is_not_warned_about(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A spread that can't keep its own total, but keeps all bounds, warns nothing.

    No bounds bind the proposal of priority 2: those of priority 38 can't be reached,
    and its own don't limit it.  The spreads above it move E out of its exclusion
    bounds and C to its lowest power, so {A, B} takes 27.6 W instead of 22.6 W.
    """
    e = ComponentId(5)
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MAX),
        {
            A: (-100.0, 0.0),
            B: (0.0, 50.0),
            C: (-8.0, -5.0),
            D: (0.0, 100.0),
            e: (-100.0, -10.0),
        },
        [_ids(A, B), _ids(B, C), _ids(C, D), _ids(D, e), _ids(A, B, C, D, e)],
    )
    for cid, low, high, exclusion in (
        (C, -8.0, -5.0, (-20.0, 0.0)),
        (D, 0.0, 100.0, (0.0, 20.0)),
        (e, -100.0, -10.0, (-15.0, 5.0)),
    ):
        tester.algorithm.update_bounds(_ids(cid), _system_bounds(low, high, exclusion))
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(A, B, C, D, e), priority=39, power=354.1)
        tester.propose(_ids(D, e), priority=38, power=202.2, bounds=(208.3, None))
        tester.propose(_ids(A, B), priority=2, power=22.6, bounds=(None, -84.3))
    assert tester.target(A) + tester.target(B) == pytest.approx(27.6)
    assert not caplog.messages


async def test_moved_total_within_its_bounds_is_not_warned_about(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A total whose spread moves it, but keeps it within its bounds, warns nothing.

    The bounds of priority 35 bind C's proposal, while the total of {A, B} is 20 W.
    The spread moves A out of its exclusion bounds, to 15 W, and B can't go below
    10 W, so the total is 25 W: not the 20 W it had, but within the bounds.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (10.0, 100.0), B: (10.0, 100.0), C: (0.0, 200.0)},
        [_ids(A, B), _ids(A), _ids(C)],
    )
    tester.algorithm.update_bounds(_ids(A), _system_bounds(10.0, 100.0, (-5.0, 15.0)))
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(A, B), priority=35, power=0.0, bounds=(None, 31.0))
        tester.propose(_ids(C), priority=9, power=50.0)
    assert tester.target(A) + tester.target(B) == pytest.approx(25.0)
    assert not caplog.messages


async def test_bounds_below_a_higher_priority_power_are_not_warned_about(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bounds that a higher priority's power breaks are not warned about.

    As for a single pool, the bounds of priority 10 limit only the lower priorities.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0)},
        [_ids(A)],
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(_ids(A), priority=20, power=100.0)
        tester.propose(_ids(A), priority=10, power=None, bounds=(0.0, 50.0))
    assert tester.target(A) == pytest.approx(100.0)
    assert not caplog.messages


async def test_lower_priority_bounds_that_hold_are_not_warned_about(
    misplaced: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    """Bounds that hold are not warned about when the bounds above them are broken.

    The walk narrows the bounds of priority 9 to those of priority 10, but A + B at
    9000 W is within their own bounds.
    """
    misplaced.propose(_ids(A, B), priority=9, power=None, bounds=(0.0, 20_000.0))
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        misplaced.propose(_ids(A), priority=5, power=8500.0)
    assert misplaced.target(A) + misplaced.target(B) == pytest.approx(9000.0)
    assert caplog.messages == [_broken_bounds_warning(10, A, B)]


@pytest.mark.parametrize("other", [False, True], ids=["alone", "with-other-bounds"])
async def test_bounds_broken_by_higher_powers_and_broken_limits_are_not_warned_about(
    caplog: pytest.LogCaptureFixture, other: bool
) -> None:
    """Bounds broken by higher powers and by broken bounds above are not warned about.

    B goes to 0 W, as -8 W is inside its exclusion bounds.  That breaks the bounds of
    priority 48 for C, as warned about before.  The bounds of {B, C} then hold C at
    -25 W, and A takes 100 W for priority 35, so {A, C} can't come nearer to -50 W
    than 75 W.
    Bounds of priority 32 for another bucket, E, which start to bind together with
    those of {A, C}, don't change that.
    """
    tester = _moved_limit_harness(_ids(A, C))
    e = ComponentId(5)
    if other:
        tester.algorithm.add_pool(_ids(e))
        tester.algorithm.update_bounds(
            _ids(e), _system_bounds(-100.0, 100.0, (-10.0, 10.0))
        )
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger=OverlappingMatryoshka.__module__):
        tester.propose(_ids(B), priority=40, power=100.0)
        tester.propose(_ids(A), priority=35, power=100.0)
        if other:
            tester.propose(_ids(e), priority=32, power=None, bounds=(-50.0, 50.0))
        tester.propose(_ids(A, C), priority=30, power=None, bounds=(-50.0, -50.0))
    assert tester.target(A) == pytest.approx(100.0)
    assert tester.target(B) == pytest.approx(0.0)
    assert tester.target(C) == pytest.approx(-25.0)
    assert {record.getMessage() for record in caplog.records} == {
        _broken_bounds_warning(48, C)
    }


@pytest.mark.parametrize(
    "pool, targets, messages",
    [
        (_ids(A), (10.0, 8.0), []),
        (_ids(A, C), (0.0, 10.0), [_broken_bounds_warning(10, A, B)]),
    ],
    ids=["moved-before-binding", "moved-after-binding"],
)
async def test_higher_priority_exclusion_move_warns_only_if_made_after_the_bounds_bind(
    caplog: pytest.LogCaptureFixture,
    pool: frozenset[ComponentId],
    targets: tuple[float, float],
    messages: list[str],
) -> None:
    """Bounds are warned about only if broken by a move placed after they bind.

    The proposal of priority 20 puts 5 W into A, inside its exclusion bounds.  For A
    alone, A goes to 10 W when it is placed, before the bounds of {A, B} bind, and B
    takes its lowest 8 W: the total of 18 W is the nearest to 15 W that A's power
    allows.  For {A, C}, with C at 0 W, the total of 5 W is spread only after B is
    placed with it, at 10 W, and A then goes to 0 W: B could have kept the bounds
    with that, so they are warned about.
    """
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (8.0, 100.0), C: (0.0, 0.0)},
        [pool, _ids(B), _ids(A, B)],
    )
    tester.algorithm.update_bounds(
        _ids(A), _system_bounds(-100.0, 100.0, (-10.0, 10.0))
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        tester.propose(pool, priority=20, power=5.0)
        tester.propose(_ids(A, B), priority=10, power=None, bounds=(15.0, 15.0))
        tester.propose(_ids(B), priority=5, power=50.0)
    assert (tester.target(A), tester.target(B)) == pytest.approx(targets)
    assert caplog.messages == messages


async def test_report_logs_no_warning(
    caplog: pytest.LogCaptureFixture, mocker: MockerFixture
) -> None:
    """A report places proposals without warning, even before any calculation.

    No placement leaves powers, so the calculation warns about the proposal for
    {A, B}, which its report for {C} places too.
    """
    mocker.patch.object(_Placement, "space", return_value=(None, None))
    algorithm = OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO)
    Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [_ids(A, B), _ids(A), _ids(C)],
    )
    algorithm.update_proposal(
        Proposal(
            component_ids=_ids(A, B),
            source_id="actor-10",
            preferred_power=Power.from_watts(50.0),
            bounds=timeseries.Bounds(None, None),
            priority=10,
            creation_time=asyncio.get_event_loop().time(),
        )
    )
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        algorithm.get_status(_ids(C), 1)
    assert not caplog.messages
    with caplog.at_level(logging.WARNING):
        algorithm.calculate_targets()
    assert caplog.messages == [
        "OverlappingMatryoshka: The bounds that the proposal of actor-10 for "
        f"component IDs {[A, B]} is placed with leave no powers for its buckets "
        f"{[[A], [B]]}, which get the default power."
    ]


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


@given(_shifting_cases())
@settings(max_examples=500, deadline=None)
def test_matryoshka_properties(  # pylint: disable=too-many-locals
    case: tuple[
        dict[ComponentId, float],
        list[
            tuple[int, frozenset[ComponentId], float | None, tuple[float, float] | None]
        ],
    ],
) -> None:
    """Check the results of the matryoshka algorithm that hold in all cases."""
    capacity, proposals = case
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {component: (-cap, cap) for component, cap in capacity.items()},
        [pool for _, pool, _, _ in proposals],
    )
    for priority, pool, power, bounds in proposals:
        tester.propose(pool, priority, power, bounds or (None, None), creation_time=0.0)
    algorithm = tester.algorithm

    # No bucket goes past its bounds.
    for bucket in algorithm.buckets:
        if bucket in tester.targets:
            limit = sum(capacity[component] for component in bucket)
            assert -limit - 1e-6 <= tester.target(*bucket) <= limit + 1e-6

    # The highest priority's bounds hold for its pool, once a proposal sets a power
    # in all of its buckets.  Bounds of lower priorities that don't overlap them
    # would leave the proposals below them out.
    priority, pool, _, bounds = proposals[0]
    buckets = algorithm.buckets_of(pool)
    if bounds is not None and all(other is None for _, _, _, other in proposals[1:]):
        covered = {
            bucket
            for _, other, power, _ in proposals
            if power is not None
            for bucket in algorithm.buckets_of(other)
        }
        if set(buckets) <= covered:
            total = sum(tester.target(*bucket) for bucket in buckets)
            assert bounds[0] - 1e-6 <= total <= bounds[1] + 1e-6

    # The lowest priority gets the power closest to its proposal within the bounds it
    # is told, when it sets every bucket of its pool.
    priority, pool, power, _ = proposals[-1]
    report = algorithm.get_status(pool, priority)
    if power is not None and report.bounds is not None:
        lower = report.bounds.lower.as_watts()
        upper = report.bounds.upper.as_watts()
        if lower <= upper and report.allocated_power is not None:
            assert report.allocated_power.as_watts() == pytest.approx(
                min(max(power, lower), upper), abs=1e-6
            )


@pytest.mark.parametrize("lowest", [True, False])
async def test_matryoshka_bounds_over_crossing_pools(lowest: bool) -> None:
    """Bounds over a pool that crosses others hold with nested bounds below."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN),
        {A: (-1000.0, 0.0), B: (-200.0, 0.0), C: (-200.0, 0.0)},
        [_ids(B, C), _ids(A, B, C), _ids(C), _ids(A)],
    )
    tester.propose(_ids(B, C), priority=16, power=None, bounds=(-100.0, -80.0))
    tester.propose(_ids(A, B, C), priority=10, power=None, bounds=(None, -400.0))
    tester.propose(_ids(B, C), priority=4, power=-90.0)
    if lowest:
        # A is curtailed to 0 W, but B and C keep the -90 W of priority 4, which is
        # above A, so A gets what the bounds of {A, B, C} need: -400 W - -90 W.
        tester.propose(_ids(A), priority=2, power=0.0)
        expected = (-310.0, -45.0, -45.0)
    else:
        # A gets its default power, and B and C share the proposed -90 W by room.
        expected = (-1000.0, -45.0, -45.0)
    assert (tester.target(A), tester.target(B), tester.target(C)) == pytest.approx(
        expected
    )
    report = tester.algorithm.get_status(_ids(A), 2)
    assert report.bounds is not None
    assert report.bounds.lower.as_watts() == pytest.approx(-1000.0)
    assert report.bounds.upper.as_watts() == pytest.approx(-310.0)


@pytest.mark.parametrize(
    "default_power, expected",
    [
        # The default power of A makes up the rest of the bounds of {A, B, C}.
        (DefaultPower.MIN, (-500.0, -500.0, -500.0)),
        # A stays at 0 W, and C keeps the power of priority 14, so B, below it,
        # takes what the bounds of {A, B, C} need.
        (DefaultPower.ZERO, (0.0, -700.0, -500.0)),
    ],
)
async def test_matryoshka_nested_bounds_with_default(
    default_power: DefaultPower, expected: tuple[float, float, float]
) -> None:
    """Bounds of nested pools hold together with the default power."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), default_power),
        {A: (-1000.0, 0.0), B: (-1000.0, 0.0), C: (-1000.0, 0.0)},
        [_ids(A, B, C), _ids(A, C), _ids(C), _ids(B)],
    )
    tester.propose(_ids(A, B, C), priority=19, power=None, bounds=(-1500.0, -1200.0))
    tester.propose(_ids(A, C), priority=18, power=None, bounds=(-2000.0, 0.0))
    tester.propose(_ids(C), priority=14, power=-500.0)
    tester.propose(_ids(B), priority=7, power=-500.0)
    assert (tester.target(A), tester.target(B), tester.target(C)) == pytest.approx(
        expected
    )
    total = tester.target(A) + tester.target(B) + tester.target(C)
    assert -1500.0 - 1e-6 <= total <= -1200.0 + 1e-6
    # {A, C} is told the range its pool can reach within the bounds above it.  The
    # powers of C and B, below it, don't limit it.
    report = tester.algorithm.get_status(_ids(A, C), 18)
    assert report.bounds is not None
    assert report.bounds.lower.as_watts() == pytest.approx(-1500.0)
    assert report.bounds.upper.as_watts() == pytest.approx(-200.0)


@pytest.mark.parametrize(
    "default_power, expected",
    [
        # B's default power would have to be between 1000 W and 3000 W to keep the
        # bounds of {A, B}, which is inside its exclusion bounds.  That can't be kept,
        # so B gets the side of its exclusion bounds closest to 0 W, and the bounds
        # of {A, B} are broken.
        (DefaultPower.MAX, (9000.0, 0.0)),
        # B stays at 0 W, so A takes what the bounds of {A, B} need.
        (DefaultPower.ZERO, (10_000.0, 0.0)),
    ],
)
async def test_matryoshka_exclusion_is_best_effort(
    default_power: DefaultPower, expected: tuple[float, float]
) -> None:
    """Bounds that only powers inside exclusion bounds can keep are not kept."""
    tester = Harness(
        OverlappingMatryoshka(timedelta(seconds=60.0), default_power),
        {A: (0.0, 22_000.0), B: (0.0, 22_000.0)},
        [_ids(A, B), _ids(A)],
        exclusion=(0.0, 4140.0),
    )
    tester.propose(_ids(A, B), priority=10, power=None, bounds=(10_000.0, 12_000.0))
    tester.propose(_ids(A), priority=5, power=9000.0)
    assert (tester.target(A), tester.target(B)) == pytest.approx(expected)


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
