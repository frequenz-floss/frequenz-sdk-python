# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for the shifting matryoshka algorithm, for pools that share components."""

import asyncio
import logging
import math
from datetime import timedelta
from unittest import mock

import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from frequenz.sdk import timeseries
from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower
from frequenz.sdk.microgrid._power_managing._overlapping._program import SolverError
from frequenz.sdk.microgrid._power_managing._overlapping._shifting_matryoshka import (
    OverlappingShiftingMatryoshka,
)

from ....utils.power_managing import no_system_bounds, system_bounds
from .harness import A, B, C, D, Harness, ids


@pytest.fixture
def batteries() -> Harness:
    """Three batteries of 100 W, with pools {A, B} and {B, C}."""
    return Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [ids(A, B), ids(B, C)],
    )


async def test_shifting_single_pool_splits_evenly(batteries: Harness) -> None:
    """A proposal is split so that its buckets use equal shares of their range."""
    sent = batteries.propose(ids(A, B), priority=5, power=50.0)
    # Buckets that never had a proposal are not commanded.
    assert set(sent) == {ids(A), ids(B)}
    assert batteries.target(A) == pytest.approx(25.0)
    assert batteries.target(B) == pytest.approx(25.0)


async def test_shifting_many_linked_pools(caplog: pytest.LogCaptureFixture) -> None:
    """The solver has an answer for this input, for which it had none with presolve."""
    pools: list[tuple[set[int], float, tuple[float | None, float | None]]] = [
        ({1, 2, 3, 4, 7, 8, 9, 10, 11, 12}, -70.0, (-583.0, 463.0)),
        ({1, 5, 7, 9, 10}, -10.0, (None, None)),
        ({7, 12}, 150.0, (None, None)),
        ({10}, 290.0, (None, None)),
        ({2, 3, 11}, -660.0, (None, None)),
        ({2, 8, 9}, 500.0, (None, None)),
    ]
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {ComponentId(number): (-100.0, 100.0) for number in {*range(1, 13)} - {6}},
        [frozenset(map(ComponentId, pool)) for pool, _, _ in pools],
    )
    for priority, (pool, power, bounds) in zip(range(6, 0, -1), pools):
        tester.propose(frozenset(map(ComponentId, pool)), priority, power, bounds)
    assert not caplog.records
    assert set().union(*tester.targets) == set().union(
        *(map(ComponentId, pool) for pool, _, _ in pools)
    )


async def test_shifting_single_pool_uses_the_room_of_the_first_power() -> None:
    """Exclusion bounds can't move the target past the bounds of the first power.

    That is the first proposal with a power other than 0 W, even when its bounds leave
    it at 0 W.  The other tests of single pools run against both power managers.
    """
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0)},
        [ids(A)],
        exclusion=(-12.0, 12.0),
    )
    tester.propose(ids(A), priority=10, power=50.0, bounds=(-20.0, 0.0))
    tester.propose(ids(A), priority=5, power=-10.0, bounds=(-11.0, None))
    assert tester.target(A) == -12.0

    # A power of 0 W doesn't count, so the bounds of priority 5 leave only 12 W.
    tester.propose(ids(A), priority=10, power=0.0)
    assert tester.target(A) == 12.0


async def test_shifting_spreads_evenly_after_full_buckets() -> None:
    """Buckets that are full don't stop the others from being spread evenly."""
    pool = ids(A, B, C, D)
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100, 100), B: (-100, 100), C: (-200, 200), D: (-100, 100)},
        [ids(A, B), ids(B, C), ids(C, D), pool],
    )
    tester.propose(ids(A, B), priority=19, power=-212.0, bounds=(None, 158.4))
    tester.propose(pool, priority=16, power=34.7, bounds=(-515.2, None))
    tester.propose(ids(C, D), priority=13, power=351.0)
    tester.propose(ids(B, C), priority=12, power=4.6, bounds=(None, 242.9))
    tester.propose(ids(C, D), priority=5, power=-10.7, bounds=(35.7, 80.6))
    targets = [tester.target(component) for component in (A, B, C, D)]
    assert targets == pytest.approx([-80.35, -80.35, 200.0, 100.0], abs=1e-3)


async def test_shifting_lower_priority_shares_the_rest(batteries: Harness) -> None:
    """A lower-priority pool's share lands in the room left by higher priorities."""
    batteries.propose(ids(B, C), priority=1, power=20.0)
    batteries.propose(ids(A, B), priority=5, power=50.0)
    # The 70 W are split as evenly as possible.  C can only get the 20 W of the lower
    # priority, so A and B share the rest.
    assert batteries.target(A) == pytest.approx(25.0)
    assert batteries.target(B) == pytest.approx(25.0)
    assert batteries.target(C) == pytest.approx(20.0)

    report = batteries.algorithm.get_status(ids(A, B), 5)
    assert report.target_power is not None
    assert report.target_power.as_watts() == pytest.approx(
        batteries.target(A) + batteries.target(B)
    )
    assert report.allocated_power == Power.from_watts(50.0)

    assert batteries.allocated(ids(B, C), 1) == pytest.approx(20.0)


async def test_shifting_routes_around_lower_priority(batteries: Harness) -> None:
    """A higher-priority proposal moves out of room a lower one needs."""
    batteries.propose(ids(B, C), priority=1, power=190.0)
    batteries.propose(ids(A, B), priority=5, power=50.0)
    # The lower priority needs 190 W of the 200 W of B and C.  A, which it can't use,
    # takes as much of the higher one's power as evenness allows: all of it.
    assert batteries.target(A) == pytest.approx(50.0)
    assert batteries.target(B) + batteries.target(C) == pytest.approx(190.0)
    assert batteries.target(B) <= 100.0 + 1e-6
    assert batteries.target(C) <= 100.0 + 1e-6

    assert batteries.allocated(ids(B, C), 1) == pytest.approx(190.0)


async def test_shifting_gives_up_lowest_priority_room_first() -> None:
    """When a higher priority needs more room, the lowest priority loses first."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [ids(A, B), ids(A), ids(B)],
    )
    tester.propose(ids(A), priority=1, power=100.0)
    tester.propose(ids(B), priority=2, power=100.0)
    tester.propose(ids(A, B), priority=3, power=100.0)
    # The pool {A, B} takes the room of the pool {A}, which has the lowest priority.
    assert tester.target(A) == pytest.approx(100.0)
    assert tester.target(B) == pytest.approx(100.0)
    assert tester.allocated(ids(B), 2) == pytest.approx(100.0)
    assert tester.allocated(ids(A), 1) == pytest.approx(0.0)


async def test_shifting_makes_room_in_the_other_direction() -> None:
    """Power goes first where it makes room for lower priorities going the other way."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [ids(A, B), ids(A)],
    )
    tester.propose(ids(A), priority=1, power=-200.0)
    tester.propose(ids(A, B), priority=3, power=100.0)
    # Charging all of A lets the pool {A} discharge A by 200 W in its shifted bounds.
    assert tester.target(A) == pytest.approx(-100.0)
    assert tester.target(B) == pytest.approx(0.0)
    assert tester.allocated(ids(A), 1) == pytest.approx(-200.0)
    assert tester.allocated(ids(A, B), 3) == pytest.approx(100.0)


async def test_shifting_higher_priority_wins(batteries: Harness) -> None:
    """When there isn't room for both, the higher priority gets its power."""
    batteries.propose(ids(B, C), priority=1, power=200.0)
    batteries.propose(ids(A, B), priority=5, power=150.0)
    assert batteries.target(A) == pytest.approx(100.0)
    assert batteries.target(B) == pytest.approx(100.0)
    assert batteries.target(C) == pytest.approx(100.0)

    assert batteries.allocated(ids(B, C), 1) == pytest.approx(150.0)
    # B is full with 50 W of the higher priority, so only C's room is left.
    assert batteries.bounds(ids(B, C), 1)[1] == pytest.approx(150.0)


async def test_shifting_bounds_span_buckets() -> None:
    """Bounds of a pool limit the total of all its buckets for the pools below."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [ids(A, B, C), ids(A, B), ids(B, C)],
    )
    tester.propose(ids(A, B, C), priority=10, power=None, bounds=(-120.0, 120.0))
    tester.propose(ids(A, B), priority=5, power=50.0)
    tester.propose(ids(B, C), priority=1, power=190.0)
    total = tester.target(A) + tester.target(B) + tester.target(C)
    assert total == pytest.approx(120.0)
    assert tester.allocated(ids(A, B), 5) == pytest.approx(50.0)
    assert tester.allocated(ids(B, C), 1) == pytest.approx(70.0)
    assert tester.bounds(ids(B, C), 1)[1] == pytest.approx(70.0)


async def test_shifting_bucket_gets_default_when_proposal_goes(
    batteries: Harness,
) -> None:
    """A bucket gets the default power once, when its last proposal is withdrawn."""
    batteries.propose(ids(A, B), priority=5, power=50.0)
    batteries.propose(ids(B, C), priority=1, power=20.0)

    sent = batteries.propose(ids(A, B), priority=5, power=None)
    # A lost its only proposal and gets 0 W; B and C keep the other one's power.
    assert sent[ids(A)] == Power.zero()
    assert batteries.target(B) + batteries.target(C) == pytest.approx(20.0)

    sent = batteries.calculate()
    assert ids(A) not in sent


async def test_shifting_bucket_keeps_power_when_proposal_expires(
    batteries: Harness,
) -> None:
    """As with the default power manager, nothing is sent when a proposal expires."""
    now = asyncio.get_event_loop().time()
    batteries.propose(ids(A, B), priority=5, power=50.0, creation_time=now - 70.0)
    batteries.propose(ids(B, C), priority=1, power=20.0)

    batteries.algorithm.drop_old_proposals(now)
    # A lost its target power with its last proposal, as with the default power
    # manager, and B keeps the target of the last calculation.
    report = batteries.algorithm.get_status(ids(A, B), 5)
    assert report.allocated_power is None
    assert report.target_power == batteries.targets[ids(B)]
    sent = batteries.calculate()
    assert ids(A) not in sent
    assert batteries.target(B) + batteries.target(C) == pytest.approx(20.0)
    assert ids(A) not in batteries.calculate()


async def test_shifting_bound_inside_pool() -> None:
    """Bounds on some of a pool's buckets limit the power that the pool has in them."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-10.0, 10.0), B: (-10.0, 10.0)},
        [ids(A), ids(B), ids(A, B)],
    )
    tester.propose(ids(A), priority=10, power=None, bounds=(5.0, 10.0))
    tester.propose(ids(A, B), priority=5, power=-5.0)
    assert tester.target(A) == pytest.approx(5.0)
    assert tester.target(B) == pytest.approx(-10.0)
    assert tester.allocated(ids(A, B), 5) == -5.0
    assert tester.bounds(ids(A, B), 5)[0] == pytest.approx(-5.0)


async def test_shifting_lower_priority_keeps_its_power() -> None:
    """Discharge in one bucket leaves room for more charge in another."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-10.0, 10.0), B: (-10.0, 10.0)},
        [ids(A), ids(B), ids(A, B)],
    )
    tester.propose(ids(A, B), priority=10, power=1.0, bounds=(None, 3.0))
    tester.propose(ids(B), priority=5, power=-5.0)
    tester.propose(ids(A), priority=1, power=6.0)
    assert tester.target(A) + tester.target(B) == pytest.approx(1.0 - 5.0 + 6.0)
    assert tester.allocated(ids(A), 1) == 6.0


async def test_shifting_places_failed_linked_pools_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The next calculation places failed linked pools again, but reports don't."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [ids(A, B), ids(B)],
    )
    place = mock.Mock(side_effect=SolverError("no answer"))
    with monkeypatch.context() as patch:
        patch.setattr(tester.algorithm, "_place_proposals", place)
        tester.propose(ids(A, B), priority=5, power=40.0)
        for _ in range(3):
            with pytest.raises(SolverError, match="no answer"):
                tester.algorithm.get_status(ids(A, B), 1)
        place.assert_called_once()
    tester.propose(ids(A, B), priority=5, power=40.0)
    assert tester.allocated(ids(A, B), 5) == 40.0


async def test_shifting_single_power_left_keeps_lower_proposal() -> None:
    """A proposal is used when the bounds above it leave exactly one power for it."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (0.0, 50.0), B: (10.0, 100.0)},
        [ids(A, B), ids(A)],
    )
    tester.propose(ids(A, B), priority=10, power=0.0, bounds=(13.0, None))
    tester.propose(ids(A, B), priority=5, power=None, bounds=(None, -1.0))
    tester.propose(ids(A), priority=1, power=0.0)
    assert tester.allocated(ids(A), 1) == pytest.approx(0.0, abs=1e-9)
    lower, upper = tester.bounds(ids(A), 1)
    assert lower <= upper


@pytest.mark.parametrize("pools", [[ids(A, B)], [ids(A, B), ids(B)]], ids=len)
async def test_shifting_ignores_a_proposal_with_inverted_bounds(
    pools: list[frozenset[ComponentId]], caplog: pytest.LogCaptureFixture
) -> None:
    """A proposal whose lower bound is above its upper bound is not used."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        pools,
    )
    tester.propose(pools[0], priority=5, power=50.0, bounds=(40.0, 10.0))
    tester.propose(pools[-1], priority=3, power=30.0)
    assert tester.algorithm.get_status(pools[0], 5).allocated_power is None
    assert tester.allocated(pools[-1], 3) == pytest.approx(30.0)
    assert [record.getMessage() for record in caplog.records] == [
        "OverlappingPowerManagingActor: The proposal of actor-5 for component IDs "
        "[ComponentId(1), ComponentId(2)] is not used, because its lower bound is above "
        "its upper bound."
    ]


@pytest.mark.parametrize("sign", [1.0, -1.0])
@pytest.mark.parametrize("pools", [[ids(A, B)], [ids(A, B), ids(B)]], ids=len)
async def test_shifting_infinite_bounds_limit_lower_priorities(
    pools: list[frozenset[ComponentId]], sign: float
) -> None:
    """A bound that is infinite on the wrong side moves to the edge of the range."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        pools,
    )
    bounds = (math.inf, None) if sign > 0 else (None, -math.inf)
    tester.propose(pools[0], priority=5, power=None, bounds=bounds)
    tester.propose(pools[0], priority=3, power=-30.0 * sign)
    total = sum(power.as_watts() for power in tester.targets.values())
    assert total == pytest.approx(200.0 * sign)


async def test_bucket_with_unavailable_first_bounds_takes_no_power() -> None:
    """A bucket gets 0 W if the first system bounds it receives are unavailable.

    They have no inclusion bounds.
    """
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    tester = Harness(algorithm, {A: (-100.0, 100.0)}, [ids(A)])
    algorithm.add_pool(ids(A, B))
    algorithm.update_bounds(
        ids(B),
        no_system_bounds(),
    )
    tester.propose(ids(A, B), priority=1, power=150.0)
    assert tester.target(A) == pytest.approx(100.0)
    assert tester.target(B) == pytest.approx(0.0)
    assert tester.allocated(ids(A, B), 1) == 100.0


@pytest.mark.parametrize("sign", [1.0, -1.0], ids=["charge", "discharge"])
async def test_shifting_keeps_power_in_place(sign: float) -> None:
    """An even split doesn't make one bucket charge from another."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [ids(A, B), ids(B)],
    )
    tester.propose(ids(A, B), priority=10, power=sign * 100.0)
    tester.propose(ids(B), priority=5, power=-sign * 100.0)
    # The higher proposal goes to B, where it cancels the lower one.  Putting
    # some of it in A as well would move power between A and B.
    assert tester.target(A) == pytest.approx(0.0)
    assert tester.target(B) == pytest.approx(0.0)


async def test_shifting_logs_allocations_of_changed_linked_pools(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The allocations are logged for the pools whose target power changed."""
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    tester = Harness(
        algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [ids(A), ids(B)]
    )
    with caplog.at_level(logging.INFO, logger=OverlappingShiftingMatryoshka.__module__):
        tester.propose(ids(A), priority=1, power=10.0)
        tester.propose(ids(B), priority=1, power=20.0)
        # New bounds recalculate the targets, but these don't change.
        assert algorithm.update_bounds(ids(A), system_bounds(-100.0, 90.0))
        tester.calculate()
    assert [record.getMessage() for record in caplog.records] == [
        "PowerManager allocations: {'actor-1' for [ComponentId(1)]: 10 W}, "
        "target powers: {[ComponentId(1)]: 10 W}",
        "PowerManager allocations: {'actor-1' for [ComponentId(2)]: 20 W}, "
        "target powers: {[ComponentId(2)]: 20 W}",
    ]


async def test_shifting_logs_linked_pools_together(
    batteries: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    """Pools that share components have one line, with the total power of each actor."""
    batteries.propose(ids(A, B), priority=2, power=60.0)
    batteries.propose(ids(B, C), priority=1, power=None, bounds=(-50.0, None))
    with caplog.at_level(logging.INFO, logger=OverlappingShiftingMatryoshka.__module__):
        batteries.propose(ids(B, C), priority=1, power=-30.0)
        # Nothing changes.
        batteries.propose(ids(B, C), priority=1, power=-30.0, bounds=(-60.0, None))
    assert caplog.messages == [
        "PowerManager allocations: {'actor-2' for [ComponentId(1), ComponentId(2)]: "
        "60 W, 'actor-1' for [ComponentId(2), ComponentId(3)]: -30 W}, target powers: "
        "{[ComponentId(1)]: 15 W, [ComponentId(2)]: 15 W, [ComponentId(3)]: 0 W}"
    ]


async def test_shifting_warns_about_unused_proposals(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A proposal that the bounds above it leave no power for is warned about once."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
        [ids(A, B), ids(A), ids(B)],
    )
    tester.propose(ids(A, B), priority=5, power=None, bounds=(None, 20.0))
    tester.propose(ids(A), priority=4, power=None, bounds=(15.0, None))
    tester.propose(ids(B), priority=3, power=None, bounds=(15.0, None))
    tester.propose(ids(A, B), priority=2, power=18.0)
    tester.propose(ids(A, B), priority=2, power=19.0)
    assert tester.algorithm.get_status(ids(A, B), 2).allocated_power is None
    assert caplog.messages == [
        "OverlappingPowerManagingActor: The proposal of actor-2 for component IDs "
        "[ComponentId(1), ComponentId(2)] is not used, because the bounds of the "
        "proposals above it leave no power for it."
    ]


async def test_shifting_bounds_force_power_against_a_direction() -> None:
    """A proposal gets power against its direction only as far as bounds need it."""
    tester = Harness(
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.ZERO),
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0), D: (-40.0, 100.0)},
        [ids(A, B), ids(A, B, C, D), ids(C), ids(D), ids(A)],
    )
    tester.propose(ids(A, B), priority=10, power=None, bounds=(40.0, None))
    tester.propose(ids(A, B, C, D), priority=8, power=10.0)
    tester.propose(ids(C), priority=5, power=50.0)
    tester.propose(ids(D), priority=3, power=-50.0)
    # {A, B} needs at least 40 W, so the pool of all four moves down by 30 W from
    # there, first in C, which a lower priority wants to move up.
    assert [tester.target(cid) for cid in (A, B, C, D)] == pytest.approx(
        [20.0, 20.0, 20.0, -40.0]
    )
    allocated = {
        priority: tester.allocated(pool, priority)
        for pool, priority in ((ids(A, B, C, D), 8), (ids(C), 5), (ids(D), 3))
    }
    assert allocated == {8: 10.0, 5: 50.0, 3: -40.0}


async def test_shifting_report_without_usable_components() -> None:
    """Without usable components the bounds are 0 W, as with `ShiftingMatryoshka`."""
    algorithm = OverlappingShiftingMatryoshka(
        timedelta(seconds=60.0), DefaultPower.ZERO
    )
    algorithm.add_pool(ids(A))
    algorithm.update_bounds(ids(A), no_system_bounds())
    assert algorithm.get_status(ids(A), 1).bounds == timeseries.Bounds(
        Power.zero(), Power.zero()
    )


def test_shifting_refuses_other_default_powers() -> None:
    """The algorithm works only with a default power of 0 W."""
    with pytest.raises(AssertionError):
        OverlappingShiftingMatryoshka(timedelta(seconds=60.0), DefaultPower.MIN)
