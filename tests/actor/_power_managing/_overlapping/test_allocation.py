# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for splitting pools into buckets and placing power in them."""

# pylint: disable=too-many-lines

import math

import pytest
from frequenz.client.common.microgrid.components import ComponentId
from pytest_mock import MockerFixture

from frequenz.sdk.microgrid._power_managing._overlapping import _allocation
from frequenz.sdk.microgrid._power_managing._overlapping._allocation import (
    _MAX_SNAP_TRIES,
    Bucket,
    Budget,
    Constraints,
    fill,
    partition,
)

A: Bucket = frozenset({ComponentId(1)})
B: Bucket = frozenset({ComponentId(2)})
C: Bucket = frozenset({ComponentId(3)})
D: Bucket = frozenset({ComponentId(4)})
E: Bucket = frozenset({ComponentId(5)})
F: Bucket = frozenset({ComponentId(6)})


def test_partition() -> None:
    """Components with the same pools share a bucket."""
    pool_1 = frozenset({ComponentId(1), ComponentId(2), ComponentId(3)})
    pool_2 = frozenset({ComponentId(2), ComponentId(3), ComponentId(4)})
    middle = frozenset({ComponentId(2), ComponentId(3)})
    assert partition([pool_1, pool_2]) == {
        pool_1: (A, middle),
        pool_2: (middle, frozenset({ComponentId(4)})),
    }
    assert partition([pool_1]) == {pool_1: (pool_1,)}
    assert partition([pool_1, pool_1]) == {pool_1: (pool_1,)}


def test_fill_by_room() -> None:
    """A total is spread by room, and what a full bucket can't take moves on."""
    assert fill(90.0, {A: 100.0, B: 200.0}) == {
        A: pytest.approx(30.0),
        B: pytest.approx(60.0),
    }
    # More than all the room allows.
    assert fill(300.0, {A: 100.0, B: 50.0}) == {
        A: pytest.approx(100.0),
        B: pytest.approx(50.0),
    }


def test_fill_group_caps() -> None:
    """Buckets of a group stop together at the group's cap."""
    shares = fill(
        150.0,
        {A: 100.0, B: 100.0, C: 100.0},
        [({A, B}, 60.0)],
    )
    assert shares == {
        A: pytest.approx(30.0),
        B: pytest.approx(30.0),
        C: pytest.approx(90.0),
    }


def _budget(buckets: set[Bucket], lower: float, upper: float) -> Budget:
    """Return a budget for the total power of some buckets."""
    return Budget(frozenset(buckets), lower, upper)


def _buckets(count: int) -> list[Bucket]:
    return [frozenset({ComponentId(i)}) for i in range(1, count + 1)]


def test_range_without_links() -> None:
    """Budgets of one free bucket narrow its range, fixed buckets add their power."""
    space = Constraints(
        {A: (-100.0, 100.0), B: (-50.0, 50.0)},
        [_budget({A}, -20.0, 30.0), _budget({A, C}, -200.0, 15.0)],
        fixed={C: 5.0},
    )
    assert not space.linked([A, B])
    assert space.box(A) == (-20.0, 10.0)
    assert space.range([A, B]) == (-70.0, 60.0)
    assert space.range([A, C]) == (-15.0, 15.0)


def test_range_with_links() -> None:
    """Coupled budgets give the exact range of a total."""
    # A + B <= 100 and B + C >= 80.
    space = Constraints(
        {A: (0.0, 100.0), B: (0.0, 100.0), C: (0.0, 50.0)},
        [_budget({A, B}, -1000.0, 100.0), _budget({B, C}, 80.0, 1000.0)],
    )
    assert space.linked([A])
    assert space.range([A]) == pytest.approx((0.0, 70.0))
    assert space.range([A, C]) == pytest.approx((0.0, 120.0))
    assert space.range([A, B, C]) == pytest.approx((80.0, 150.0))


def test_range_infeasible() -> None:
    """Budgets that can't be kept together give no range."""
    space = Constraints(
        {A: (0.0, 100.0), B: (0.0, 100.0)},
        [_budget({A, B}, 150.0, 1000.0), _budget({A}, 0.0, 10.0)],
    )
    assert space.range([A, B]) is None
    assert space.nearest({A: 0.0, B: 0.0}) is None


def test_range_collapses_rounding() -> None:
    """A range that rounding leaves the wrong way round is a single total.

    Two budgets for the same power, that rounding has left a few femtowatts apart,
    narrow A's range the wrong way round.  The range is then a single total, and
    spreading it reaches it.
    """
    noise = -2.220446049250313e-16
    space = Constraints(
        {A: (-1.0, 50.0)}, [_budget({A, B}, 0.0, 10.0), _budget({A, B}, noise, noise)]
    )
    assert space.range([A]) == (noise, noise)
    assert space.spread(noise, [A]) == {A: noise}
    assert space.nearest({A: noise}) == {A: noise}


def test_range_collapses_rounding_of_linked_buckets() -> None:
    """A range the wrong way round within `EPSILON` is a single power, also when linked.

    Budgets with C and D at 0 W narrow A to 3.0000005 W to 3 W.  A budget links A to
    B, so the solver answers, and it gets A at 3 W alone, as without the link.
    """
    inverted = 3.0 + 5e-7
    space = Constraints(
        {A: (0.0, 5.0), B: (0.0, 5.0)},
        [
            _budget({A, C}, inverted, 4.0),
            _budget({A, D}, 0.0, 3.0),
            _budget({A, B}, -10.0, 10.0),
        ],
        fixed={C: 0.0, D: 0.0},
    )
    assert space.box(A) == (inverted, 3.0)
    assert space.range([A]) == pytest.approx((3.0, 3.0))
    assert space.range([A, B]) == pytest.approx((3.0, 8.0))
    assert space.nearest({B: 1.0}) == pytest.approx({B: 1.0})


def test_range_ends_can_be_spread() -> None:
    """Both ends of the range of linked buckets can be spread over them."""
    space = Constraints(
        {
            A: (-7.635289448564139, -6.756538612620451),
            B: (-7.854073211965465, -5.949242984393269),
            C: (-3.6515558934092187, 9.888934312775177),
        },
        [
            _budget({B, C, D}, 2.742461338618565, 19.846711698855092),
            _budget({A, C, D}, 2.0183242084412996, 5.624957102209457),
        ],
        fixed={D: 3.7655046416808204},
    )
    found = space.range([A, B, C])
    assert found is not None
    for total in found:
        powers = space.spread(total, [A, B, C])
        assert powers is not None, total
        assert math.fsum(powers.values()) == pytest.approx(total, abs=1e-6)


def test_nearest_keeps_hint() -> None:
    """A hint that keeps all bounds is returned as it is, clamped to the ranges."""
    space = Constraints(
        {A: (0.0, 100.0), B: (0.0, 100.0)}, [_budget({A, B}, 0.0, 170.0)]
    )
    assert space.nearest({A: 70.0, B: 200.0}) == {A: 70.0, B: 100.0}


def test_nearest_repairs_evenly() -> None:
    """A hint that breaks a budget moves to the nearest powers, by room."""
    space = Constraints(
        {A: (-100.0, 0.0), B: (-100.0, 0.0), C: (-300.0, 0.0)},
        [_budget({A, B, C}, -1000.0, -400.0)],
    )
    found = space.nearest({A: 0.0, B: 0.0, C: 0.0})
    assert found is not None
    assert found == {
        A: pytest.approx(-80.0),
        B: pytest.approx(-80.0),
        C: pytest.approx(-240.0),
    }


def test_nearest_leaves_room_for_later() -> None:
    """Buckets left out of the hint can still be completed."""
    # C gets its power later, and can't go below 50 W, so A + B <= 50.
    space = Constraints(
        {A: (0.0, 100.0), B: (0.0, 100.0), C: (50.0, 100.0)},
        [_budget({A, B, C}, 0.0, 100.0)],
    )
    found = space.nearest({A: 100.0, B: 0.0})
    assert found is not None
    assert found[A] + found[B] == pytest.approx(50.0)
    assert found[B] == pytest.approx(0.0)


def test_nearest_totals() -> None:
    """A total can be required, while all budgets hold."""
    space = Constraints({A: (0.0, 100.0), B: (0.0, 100.0)}, [_budget({B}, 0.0, 30.0)])
    found = space.nearest({A: 10.0, B: 10.0}, [([A, B], 90.0)])
    # The 70 W move is spread by room: 90 W for A and 20 W for B.
    assert found is not None
    assert found == {
        A: pytest.approx(10.0 + 70.0 * 90.0 / 110.0),
        B: pytest.approx(10.0 + 70.0 * 20.0 / 110.0),
    }


def test_spread_single_bucket() -> None:
    """A single bucket takes the total, clamped to its range."""
    space = Constraints({A: (-10.0, 10.0)})
    assert space.spread(25.0, [A]) == {A: 10.0}
    assert space.spread(-3.0, [A]) == {A: -3.0}


def test_spread_by_room() -> None:
    """A total is spread from the powers closest to 0 W, by room."""
    space = Constraints({A: (-100.0, 100.0), B: (10.0, 300.0)})
    # From A at 0 W and B at 10 W, 100 W more is spread by 100 W and 290 W of room.
    found = space.spread(110.0, [A, B])
    assert found is not None
    assert found == {
        A: pytest.approx(100.0 * 100.0 / 390.0),
        B: pytest.approx(10.0 + 100.0 * 290.0 / 390.0),
    }


def test_spread_single_power_bucket_counts_as_fixed() -> None:
    """A free bucket whose range is a single power spreads as if it were fixed."""
    budgets = [_budget({B, C}, -1000.0, 50.0)]
    fixed = Constraints({A: (0.0, 100.0), B: (0.0, 100.0)}, budgets, fixed={C: 0.0})
    free = Constraints({A: (0.0, 100.0), B: (0.0, 100.0), C: (0.0, 0.0)}, budgets)
    for space in (fixed, free):
        found = space.spread(90.0, [A, B])
        assert found is not None
        assert found == {A: pytest.approx(60.0), B: pytest.approx(30.0)}
        found = space.nearest({A: 100.0, B: 100.0}, [([A, B], 120.0)])
        assert found is not None
        assert found == {A: pytest.approx(80.0), B: pytest.approx(40.0)}


def test_single_power_bucket_limits_the_others() -> None:
    """A free bucket whose range is a single power still limits its budgets' others."""
    # With B at 0 W, A would need 51 W, more than it can take.
    space = Constraints(
        {A: (10.0, 50.0), B: (0.0, 0.0), C: (-50.0, 50.0)},
        [_budget({A, B}, 51.0, 51.0)],
    )
    assert space.range([B]) is None
    assert space.nearest({B: 0.0, C: 0.0}) is None


def test_spread_tiers() -> None:
    """Tiers are filled in order, in the direction of the move."""
    space = Constraints({A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)})
    found = space.spread(150.0, [A, B, C], up=[{B}, {C}], down=[{A}])
    assert found is not None
    assert found == {
        A: pytest.approx(0.0),
        B: pytest.approx(100.0),
        C: pytest.approx(50.0),
    }
    found = space.spread(-150.0, [A, B, C], up=[{B}, {C}], down=[{A}])
    assert found is not None
    assert found == {
        A: pytest.approx(-100.0),
        B: pytest.approx(-25.0),
        C: pytest.approx(-25.0),
    }


def test_spread_tier_direction_from_base() -> None:
    """The direction is that of the move from the powers closest to 0 W."""
    # D can't go below 60 W, so a total of 50 W moves down from 60 W, and fills B
    # first, as a move down does, not A, as a move up from 0 W would.
    space = Constraints({A: (-100.0, 100.0), B: (-100.0, 100.0), D: (60.0, 100.0)})
    found = space.spread(50.0, [A, B, D], up=[{A}], down=[{B}])
    assert found is not None
    assert found == {
        A: pytest.approx(0.0),
        B: pytest.approx(-10.0),
        D: pytest.approx(60.0),
    }


def test_spread_keeps_budgets() -> None:
    """A spread keeps the budgets of several buckets."""
    space = Constraints(
        {A: (0.0, 100.0), B: (0.0, 100.0), C: (0.0, 100.0)},
        [_budget({A, B}, 0.0, 60.0)],
    )
    found = space.spread(150.0, [A, B, C])
    assert found is not None
    assert found[A] + found[B] == pytest.approx(60.0)
    assert found[C] == pytest.approx(90.0)


def test_snap_alone() -> None:
    """A bucket without budgets takes its preferred power."""
    space = Constraints({A: (-100.0, 100.0)})
    assert space.snap({A: 4.0}, {A: 10.0}, {A: (-10.0, 10.0)}) == {A: 10.0}


def test_snap_keeps_budgets(mocker: MockerFixture) -> None:
    """Rounding out of exclusion bounds is made up by other buckets."""
    nearest = mocker.spy(Constraints, "nearest")
    space = Constraints(
        {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [_budget({A, B}, -12.0, 12.0)]
    )
    found = space.snap({A: 6.0, B: 6.0}, {A: 10.0}, {A: (-10.0, 10.0)}, totals=[[A, B]])
    assert found is not None
    assert found == {A: pytest.approx(10.0), B: pytest.approx(2.0)}
    # The preferred sides keep everything, so they are tried once, with the totals.
    assert nearest.call_count == 1


def test_snap_drops_lowest_priority_budget() -> None:
    """When no sides keep all budgets, they are dropped one at a time.

    The budget with the lowest priority is dropped first.
    """
    # A at 10 W keeps A + C = 10 W with C at 0 W, but then A + B can't be 6 W, so
    # that budget is dropped.  With A on the side below its exclusion bounds, C
    # can't make up for it.
    space = Constraints(
        {A: (-20.0, 20.0), B: (0.0, 1.0), C: (0.0, 5.0)},
        [_budget({A, C}, 10.0, 10.0), _budget({A, B}, 6.0, 6.0)],
    )
    found = space.snap({A: 5.0, B: 1.0, C: 5.0}, {A: 10.0}, {A: (-10.0, 10.0)})
    assert found == {
        A: pytest.approx(10.0),
        B: pytest.approx(1.0),
        C: pytest.approx(0.0),
    }


def test_snap_crosses_several_exclusion_bounds() -> None:
    """Budgets that need several buckets off their preferred sides are kept.

    With A + C at 1 W and C not below 0 W, A must go below its exclusion bounds, and
    then B above its own, to keep A + B at 0.5 W.  Neither move alone keeps both.
    """
    space = Constraints(
        {A: (-50.0, 50.0), B: (-50.0, 50.0), C: (0.0, 50.0)},
        [_budget({A, C}, 1.0, 1.0), _budget({A, B}, 0.5, 0.5)],
    )
    found = space.snap(
        {A: 0.5, B: 0.0, C: 0.5},
        {A: 5.0},
        {A: (-5.0, 5.0), B: (-5.0, 5.0)},
        totals=[[A, C]],
    )
    assert found == {
        A: pytest.approx(-5.0),
        B: pytest.approx(5.5),
        C: pytest.approx(6.0),
    }


def test_snap_other_side() -> None:
    """When the preferred side breaks a budget, another side is used."""
    space = Constraints(
        {A: (-100.0, 100.0), B: (5.0, 5.0)}, [_budget({A, B}, -100.0, 12.0)]
    )
    found = space.snap({A: 7.0, B: 5.0}, {A: 10.0}, {A: (-10.0, 10.0)})
    assert found is not None
    assert found == {A: pytest.approx(0.0), B: pytest.approx(5.0)}


def test_snap_drops_lowest_priority_budget_with_many_buckets() -> None:
    """Leaving out the lowest priority budget is tried before the tries run out.

    Eight buckets at 10 W go to 100 W, above their exclusion bounds.  No sides keep
    the total within 75 W to 85 W, so that budget is left out; the one of at least
    80 W holds with every bucket at 100 W.  Trying every combination of sides for
    both budgets would use up all tries before the lower priority budget is left out.
    """
    buckets = _buckets(8)
    space = Constraints(
        {bucket: (-110.0, 110.0) for bucket in buckets},
        [_budget(set(buckets), 80.0, 10_000.0), _budget(set(buckets), 75.0, 85.0)],
    )
    found = space.snap(
        {bucket: 10.0 for bucket in buckets},
        {bucket: 100.0 for bucket in buckets},
        {bucket: (-100.0, 100.0) for bucket in buckets},
    )
    assert found == {bucket: pytest.approx(100.0) for bucket in buckets}


def test_snap_caps_the_tries(mocker: MockerFixture) -> None:
    """A snap that can't keep its budgets stops after the capped number of tries.

    Twelve buckets at 10 W go to 100 W, above their exclusion bounds.  With powers of
    0 W or 100 W to 101 W on either side, no sides keep any of the budgets around
    their total of 120 W.  There are far more combinations of sides than the cap, and
    even the tries of one bucket off its side, for each number of budgets, are more.
    """
    nearest = mocker.spy(Constraints, "nearest")
    buckets = _buckets(12)
    space = Constraints(
        {bucket: (-101.0, 101.0) for bucket in buckets},
        [_budget(set(buckets), 120.0 - room, 120.0 + room) for room in range(8, 0, -1)],
    )
    found = space.snap(
        {bucket: 10.0 for bucket in buckets},
        {bucket: 100.0 for bucket in buckets},
        {bucket: (-100.0, 100.0) for bucket in buckets},
    )
    assert 0 < nearest.call_count <= _MAX_SNAP_TRIES
    # Nothing keeps the budget, so each power goes to the side closest to 0 W.
    assert found == {bucket: pytest.approx(0.0) for bucket in buckets}


def _keeps(found: dict[Bucket, float], budget: Budget) -> bool:
    total = math.fsum(found[bucket] for bucket in budget.buckets)
    return budget.lower - 1e-3 <= total <= budget.upper + 1e-3


def test_snap_keeps_totals_found_late_with_all_budgets(mocker: MockerFixture) -> None:
    """Sides found late in the combinations for all budgets still keep the totals.

    The sides that keep every budget and both totals are about a hundred tries in,
    among the combinations of several buckets off their preferred sides.  Holding
    back tries for the first sides of the ten lower numbers of budgets must not stop
    the search once the preferred sides keep the budgets alone.
    """
    nearest = mocker.spy(Constraints, "nearest")
    b = [frozenset(), *_buckets(9)]
    budgets = [
        Budget(frozenset({b[8], b[2], b[1], b[3], b[6], b[9]}), -2000.0, 5000.0),
        Budget(frozenset({b[4], b[7], b[5], b[3], b[8]}), -11000.0, -11000.0),
        Budget(frozenset(b[1:]), -8000.0, 8000.0),
        Budget(frozenset({b[2], b[9], b[5], b[3], b[8]}), 0.0, 1000.0),
        # Budgets that every power keeps, so that the tries held back for the lower
        # numbers of budgets would end the search before the sides are found.
        *(Budget(frozenset(b[1:]), -1e6, 1e6) for _ in range(7)),
    ]
    space = Constraints(
        {
            b[1]: (0.0, 5000.0),
            b[2]: (-2000.0, 4000.0),
            b[3]: (-8000.0, 7000.0),
            b[4]: (-4000.0, 7000.0),
            b[5]: (-10000.0, 1000.0),
            b[6]: (-6000.0, 8000.0),
            b[7]: (-4000.0, 3000.0),
            b[8]: (0.0, 2000.0),
            b[9]: (-6000.0, 9000.0),
        },
        budgets,
    )
    powers = {
        b[1]: 1717.8900332487228,
        b[2]: 1858.1541478951488,
        b[3]: -3308.337657294137,
        b[4]: -4000.0,
        b[5]: -2586.4577928382323,
        b[6]: 695.6521739130427,
        b[7]: -1105.2045498676307,
        b[8]: 0.0,
        b[9]: 4036.641302237221,
    }
    totals = [b[1:], [b[1], b[2]]]
    found = space.snap(
        powers,
        {b[2]: -2000.0, b[3]: -3000.0, b[6]: 3000.0, b[7]: -4000.0, b[8]: 1000.0},
        {
            b[1]: (-3000.0, 1000.0),
            b[2]: (-2000.0, 5000.0),
            b[3]: (-6000.0, -3000.0),
            b[5]: (-1000.0, 2000.0),
            b[6]: (-6000.0, 3000.0),
            b[7]: (-4000.0, 5000.0),
            b[8]: (-6000.0, 1000.0),
            b[9]: (7000.0, 11000.0),
        },
        totals,
    )
    assert nearest.call_count <= _MAX_SNAP_TRIES
    assert all(_keeps(found, budget) for budget in budgets)
    for total in totals:
        assert math.isclose(
            math.fsum(found[x] for x in total),
            math.fsum(powers[x] for x in total),
            abs_tol=1e-3,
        )


def test_snap_keeps_all_budgets_found_late_without_totals(
    mocker: MockerFixture,
) -> None:
    """Sides found late that keep all budgets but not the totals beat fewer budgets.

    No sides keep the totals, and only a combination of several buckets off their
    preferred sides keeps every budget.  The search for it must not stop at the
    first sides, or the first budget is broken by moving each power towards 0 W.
    """
    nearest = mocker.spy(Constraints, "nearest")
    b = [frozenset(), *_buckets(7)]
    every = frozenset(b[1:])
    budgets = [
        Budget(frozenset({b[7], b[2], b[6]}), 3.0, 3.0),
        Budget(every, -15.0, -10.0),
        Budget(every, -17.0, -7.0),
    ]
    space = Constraints(
        {
            b[1]: (0.0, 7.0),
            b[2]: (-4.0, 7.0),
            b[3]: (-5.0, 0.0),
            b[4]: (-8.0, 2.0),
            b[5]: (-7.0, 0.0),
            b[6]: (-1.0, 9.0),
            b[7]: (-5.0, 1.0),
        },
        budgets,
    )
    found = space.snap(
        {
            b[1]: 0.0,
            b[2]: 3.0,
            b[3]: -4.0,
            b[4]: -6.5,
            b[5]: -5.75,
            b[6]: 0.0,
            b[7]: 0.0,
        },
        {b[2]: 6.0, b[5]: -7.0, b[6]: -1.0, b[7]: 1.0},
        {
            b[1]: (3.0, 5.0),
            b[2]: (-2.0, 6.0),
            b[3]: (-6.0, 6.0),
            b[4]: (-2.0, 0.0),
            b[5]: (-7.0, 4.0),
            b[6]: (-1.0, 4.0),
            b[7]: (-4.0, 1.0),
        },
        [b[1:], [b[1], b[2]]],
    )
    assert nearest.call_count <= _MAX_SNAP_TRIES
    assert all(_keeps(found, budget) for budget in budgets)


def test_snap_tries_all_budgets_when_holding_back_exceeds_the_cap() -> None:
    """All budgets are kept when tries for leaving some out exceed the cap.

    The first sides are the choices of sides that `snap()` tries with every number of
    budgets.  Twelve buckets at 85 W go to 100 W, above their exclusion bounds, which
    breaks every budget.  Two of them at 0 W and the others at 100.5 W keep all of
    them, which is one of the first sides.  The tries held back for the first sides
    with each of the seven lower numbers of budgets would be more than the
    `_MAX_SNAP_TRIES` tries.  Without the last budget, the others would stay at 100 W
    and break it.
    """
    buckets = _buckets(12)
    every = frozenset(buckets)
    budgets = [
        Budget(every, 1000.0, 1100.0),
        *(Budget(every, 1000.0, 1050.0 - k) for k in range(6)),
        Budget(every, 1005.0, 1044.0),
    ]
    space = Constraints({bucket: (-101.0, 101.0) for bucket in buckets}, budgets)
    found = space.snap(
        {bucket: 85.0 for bucket in buckets},
        {bucket: 100.0 for bucket in buckets},
        {bucket: (-100.0, 100.0) for bucket in buckets},
    )
    assert all(_keeps(found, budget) for budget in budgets)


def test_snap_tries_all_budgets_with_totals_when_holding_back_exceeds_the_cap() -> None:
    """With totals, all budgets are kept when tries for leaving some out exceed the cap.

    The first sides are the choices of sides that `snap()` tries with every number of
    budgets.  Twelve buckets at 85 W go to 100 W, above their exclusion bounds.  No
    sides keep their total of 1020 W, so the preferred sides take two tries, with the
    total and without it, and the first sides with each number of budgets take one
    try more than there are first sides.  The last bucket alone below its exclusion
    bounds keeps every budget, the last of the first sides.  The tries held back for
    the first sides with each of the ten lower numbers of budgets would be more than
    the `_MAX_SNAP_TRIES` tries.  Without the last budget, the bucket before it would
    go below its exclusion bounds instead, and break it.
    """
    buckets = _buckets(12)
    budgets = [
        Budget(frozenset(buckets), 999.0, 1020.0),
        Budget(frozenset(buckets[:2]), 100.0, 202.0),
        *(Budget(frozenset({bucket}), 0.0, 101.0) for bucket in buckets[2:11]),
    ]
    space = Constraints({bucket: (-101.0, 101.0) for bucket in buckets}, budgets)
    found = space.snap(
        {bucket: 85.0 for bucket in buckets},
        {bucket: 100.0 for bucket in buckets},
        {bucket: (-100.0, 100.0) for bucket in buckets},
        [buckets],
    )
    assert all(_keeps(found, budget) for budget in budgets)
    assert found == {
        **{bucket: pytest.approx(100.0) for bucket in buckets[:11]},
        buckets[11]: pytest.approx(-100.0),
    }


def test_snap_keeps_budgets_on_the_preferred_sides_when_no_sides_keep_totals() -> None:
    """The preferred sides that keep the budgets alone beat later sides that do too.

    A goes from 6 W to 10 W, and B can't make up for it in A + B, as its range is
    6 W alone.  No sides keep that total, and every one keeps the budget, so A stays
    on its preferred side rather than at 0 W, the next side tried.
    """
    space = Constraints(
        {A: (-100.0, 100.0), B: (6.0, 6.0)}, [_budget({A, B}, -1000.0, 1000.0)]
    )
    found = space.snap({A: 6.0, B: 6.0}, {A: 10.0}, {A: (-10.0, 10.0)}, [[A, B]])
    assert found == {A: pytest.approx(10.0), B: pytest.approx(6.0)}


def test_snap_keeps_totals_without_moved_buckets_after_the_last_try(
    mocker: MockerFixture,
) -> None:
    """Keeping a total without a moved bucket is not one of the capped tries.

    With a cap of one try, the preferred sides keep A + B with that try, and B + C
    is still kept after it.
    """
    mocker.patch.object(_allocation, "_MAX_SNAP_TRIES", 1)
    nearest = mocker.spy(Constraints, "nearest")
    space = Constraints({A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)})
    found = space.snap(
        {A: 6.0, B: 6.0, C: 6.0}, {A: 10.0}, {A: (-10.0, 10.0)}, [[A, B], [B, C]]
    )
    assert found == {
        A: pytest.approx(10.0),
        B: pytest.approx(2.0),
        C: pytest.approx(10.0),
    }
    assert nearest.call_count == 2


def test_snap_keeps_totals_without_moved_buckets() -> None:
    """A total without a moved bucket is kept too, when the others allow it.

    A goes from 6 W to 10 W, and B makes up for it in A + B.  Then C makes up for B
    in B + C, which A's move doesn't touch.
    """
    space = Constraints({A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)})
    found = space.snap(
        {A: 6.0, B: 6.0, C: 6.0}, {A: 10.0}, {A: (-10.0, 10.0)}, [[A, B], [B, C]]
    )
    assert found == {
        A: pytest.approx(10.0),
        B: pytest.approx(2.0),
        C: pytest.approx(10.0),
    }


@pytest.mark.parametrize(
    "totals, b_power, d_power",
    [([[A, C], [A, B]], 0.0, 40.0), ([[A, B], [A, C], [A, D]], -31.0, 9.0)],
    ids=["ab-after-ac", "ab-before-ac"],
)
def test_snap_keeps_a_total_by_circulating_power_only_before_a_moved_one(
    totals: list[list[Bucket]], b_power: float, d_power: float
) -> None:
    """Only a total before a total with a moved bucket is kept by circulating power.

    C goes from 31 W to 0 W, below its exclusion bounds, and A makes up for it in
    A + C.  Keeping the 31 W of A + B would take B to -31 W, discharging into A.  When
    A + B comes after A + C, B stays at 0 W, and D, in no total, stays at 40 W.  When
    A + B comes first, the move kept in A + C, which is less important, broke its
    total, so B goes to -31 W to keep it.  Then A + D, after A + C, takes D to 9 W,
    which makes no more power flow than that.
    """
    space = Constraints(
        {A: (0.0, 100.0), B: (-100.0, 50.0), C: (0.0, 100.0), D: (0.0, 100.0)}
    )
    found = space.snap(
        {A: 31.0, B: 0.0, C: 31.0, D: 40.0},
        {C: 0.0},
        {A: (0.0, 29.0), C: (0.0, 54.0)},
        totals,
    )
    assert found == {
        A: pytest.approx(62.0),
        B: pytest.approx(b_power),
        C: pytest.approx(0.0),
        D: pytest.approx(d_power),
    }


def test_snap_keeps_no_total_by_circulating_power_without_moved_totals() -> None:
    """Without a total with a moved bucket, no total is kept by circulating power.

    C goes from 31 W to 0 W, below its exclusion bounds, and A makes up for it in the
    budget of A + C.  Keeping the 31 W of A + B would take B to -31 W, discharging
    into A, and then D to 31 W to keep B + D, so A + B is not kept, and B and D stay
    at 0 W.
    """
    space = Constraints(
        {A: (0.0, 100.0), B: (-100.0, 50.0), C: (0.0, 100.0), D: (-100.0, 100.0)},
        [_budget({A, C}, 62.0, 62.0)],
    )
    found = space.snap(
        {A: 31.0, B: 0.0, C: 31.0, D: 0.0},
        {C: 0.0},
        {C: (0.0, 54.0)},
        [[A, B], [B, D]],
    )
    assert found == {
        A: pytest.approx(62.0),
        B: pytest.approx(0.0),
        C: pytest.approx(0.0),
        D: pytest.approx(0.0),
    }


def test_snap_stops_at_the_first_total_that_cant_be_kept() -> None:
    """Once a total can't be kept, the ones after it are not kept either.

    D goes from 5 W to 10 W, and A, B and C make up for it in A + B + C + D.  A can
    give 1 W only, so B + C, which comes first, can't be kept.  Keeping A + B would
    move all 5 W to C, and break B + C further than spreading the move does.  A + C
    comes last, so that A + B is not the last total tried.
    """
    space = Constraints(
        {A: (0.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0), D: (-100.0, 100.0)}
    )
    found = space.snap(
        {A: 1.0, B: 0.0, C: 0.0, D: 5.0},
        {D: 10.0},
        {D: (-10.0, 10.0)},
        [[B, C], [A, B], [A, B, C, D], [A, C]],
    )
    assert found[D] == pytest.approx(10.0)
    assert found[A] + found[B] + found[C] + found[D] == pytest.approx(6.0)
    assert found[B] + found[C] > -5.0 + 1e-3


def test_snap_does_not_circulate_power_to_keep_a_less_important_total() -> None:
    """A less important total may not make power flow that the others don't need.

    A goes from 4 W to 10 W, and B, D and E make up for it in A + B + D + E.
    Keeping B + C + D alone makes 11 W flow, but keeping B + E too brings it down
    to 0 W: C goes to 1 W instead.  Keeping B + D, which comes after the total with
    A, would take B to 26 W and E to -6 W, so that 11 W flow again, for B + D alone.
    """
    space = Constraints(
        {
            A: (-100.0, 100.0),
            B: (-100.0, 100.0),
            C: (-10.0, 10.0),
            D: (0.0, 100.0),
            E: (-100.0, 0.0),
        }
    )
    found = space.snap(
        {A: 4.0, B: 20.0, C: -5.0, D: 10.0, E: 0.0},
        {A: 10.0},
        {A: (-10.0, 10.0)},
        [[B, C, D], [B, E], [A, B, D, E], [B, D]],
    )
    assert found == {
        A: pytest.approx(10.0),
        B: pytest.approx(20.0),
        C: pytest.approx(1.0),
        D: pytest.approx(4.0),
        E: pytest.approx(0.0),
    }


@pytest.mark.parametrize(
    "ranges, powers, totals, expected",
    [
        # Keeping B + D would make 6 W flow, less than the 10.7 W of the powers
        # that keep A + B + C + D alone, but more than the 5 W of the powers that
        # keep C + D too.
        (
            {A: (-100.0, 100.0), B: (-100.0, 0.0), C: (0.0, 100.0), D: (-100.0, 100.0)},
            {A: -4.0, B: -10.0, C: 0.0, D: 5.0},
            [[C, D], [A, B, C, D], [B, D]],
            {A: -10.0, B: -4.0, C: 0.0, D: 5.0},
        ),
        # B + C would make 5 W flow, more than the 4 W with B + D, though less
        # than the 10 W with A + D alone.
        (
            {
                A: (-100.0, 100.0),
                B: (-10.0, 10.0),
                C: (-10.0, 10.0),
                D: (-100.0, 100.0),
            },
            {A: -4.0, B: 10.0, C: -5.0, D: -20.0},
            [[B, D], [A, D], [B, C], [B, C, D]],
            {A: -10.0, B: 4.0, C: -5.0, D: -14.0},
        ),
    ],
    ids=["one-total-after", "two-totals-after"],
)
def test_snap_caps_the_flow_at_what_the_more_important_totals_leave(
    ranges: dict[Bucket, tuple[float, float]],
    powers: dict[Bucket, float],
    totals: list[list[Bucket]],
    expected: dict[Bucket, float],
) -> None:
    """A less important total can't raise the power flow that a more important one cut.

    A goes from -4 W to -10 W.  Keeping the total before the one with A brings the
    power that flows down; the total after it would raise it again.
    """
    found = Constraints(ranges).snap(powers, {A: -10.0}, {A: (-10.0, 10.0)}, totals)
    assert found == {bucket: pytest.approx(power) for bucket, power in expected.items()}


@pytest.mark.parametrize(
    "ranges, powers, later, expected",
    [
        (
            {B: (-100.0, 50.0), D: (0.0, 100.0), E: (0.0, 100.0)},
            {B: 0.0, D: 40.0, E: 40.0},
            [[A, D], [A, B], [A, E], [D, E]],
            {B: 0.0, D: 9.0, E: 40.0},
        ),
        (
            {B: (5.0, 5.0), D: (0.0, 100.0), E: (0.0, 100.0), F: (-300.0, 0.0)},
            {B: 5.0, D: 40.0, E: 40.0, F: -200.0},
            [[A, D], [D, E], [E, B]],
            {B: 5.0, D: 9.0, E: 40.0, F: -200.0},
        ),
        (
            {B: (0.0, 1000.0), D: (-100.0, 0.0), E: (-100.0, 0.0), F: (5.0, 5.0)},
            {B: 500.0, D: -20.0, E: -40.0, F: 5.0},
            [[A, D], [D, E]],
            {B: 500.0, D: -20.0, E: -40.0, F: 5.0},
        ),
        (
            {B: (0.0, 1000.0), D: (-100.0, 0.0), E: (-100.0, 0.0), F: (5.0, 5.0)},
            {B: 500.0, D: -20.0, E: -40.0, F: 5.0},
            [[A, D], [D, E], [E, F]],
            {B: 500.0, D: -20.0, E: -40.0, F: 5.0},
        ),
    ],
    ids=[
        "b-would-discharge-into-a",
        "flow-would-return-to-before-the-last-kept",
        "less-flow-only-with-the-next-total",
        "less-flow-only-with-the-next-total-and-a-conflicting-last",
    ],
)
def test_snap_keeps_less_important_totals_until_one_makes_more_power_flow(
    ranges: dict[Bucket, tuple[float, float]],
    powers: dict[Bucket, float],
    later: list[list[Bucket]],
    expected: dict[Bucket, float],
) -> None:
    """Less important totals are kept one at a time until one makes more power flow.

    C goes from 31 W to 0 W, below its exclusion bounds, and A makes up for it in
    A + C.  The totals after A + C are kept one at a time, and the first one that
    would make more power flow than the last one kept is not kept, and neither are
    the ones after it:

    - b-would-discharge-into-a: not all totals can be kept: A + D and A + E leave
      D and E 9 W each, but D + E needs 80 W.  A + D takes D to 9 W.  A + B would
      take B to -31 W, discharging into A, so it is not kept.
    - flow-would-return-to-before-the-last-kept: A + C makes 147 W flow into F.
      Keeping A + D takes D to 9 W, and 116 W flow.  Keeping D + E then would take
      E to 71 W, and 147 W flow again, as much as before A + D, so D + E is not
      kept.
    - less-flow-only-with-the-next-total: A + C makes 60 W flow from B into D and
      E.  Keeping A + D would take D to -51 W, and 91 W flow, so it is not kept,
      though keeping D + E too would take E to -9 W, and 60 W flow again: whether a
      total is kept doesn't depend on the less important ones.
    - less-flow-only-with-the-next-total-and-a-conflicting-last: the same, with
      E + F last, which can't be kept with the others.  A less important last total
      that can't be kept doesn't change which totals before it are kept.
    """
    space = Constraints({A: (0.0, 100.0), C: (0.0, 100.0), **ranges})
    found = space.snap(
        {A: 31.0, C: 31.0, **powers},
        {C: 0.0},
        {A: (0.0, 29.0), C: (0.0, 54.0)},
        [[A, C], *later],
    )
    assert found == {
        A: pytest.approx(62.0),
        C: pytest.approx(0.0),
        **{bucket: pytest.approx(power) for bucket, power in expected.items()},
    }


@pytest.mark.parametrize(
    "d_range, expected",
    [
        # The powers that keep B + C and C + D take one call, and D + E one more.
        ((-100.0, 100.0), {B: 2.0, C: 10.0, D: 2.0, E: 10.0}),
        # C + D can't be kept with B + C, so B + C is kept alone, without trying
        # C + D again.
        ((5.0, 100.0), {B: 2.0, C: 10.0, D: 6.0, E: 6.0}),
    ],
    ids=["all-kept", "second-not-kept"],
)
def test_snap_tries_the_totals_before_a_moved_one_together_first(
    mocker: MockerFixture,
    d_range: tuple[float, float],
    expected: dict[Bucket, float],
) -> None:
    """The totals before a moved one are tried together first, then one at a time.

    The totals before the last one with a moved bucket take one call if they can all
    be kept, and otherwise one call each, without trying the last again.

    A goes from 6 W to 10 W, and B makes up for it in A + B, with the preferred
    sides, in one call.  Then C and D keep B + C and C + D, which come before A + B,
    and E keeps D + E after it.
    """
    nearest = mocker.spy(Constraints, "nearest")
    space = Constraints(
        {
            A: (-100.0, 100.0),
            B: (-100.0, 100.0),
            C: (-100.0, 100.0),
            D: d_range,
            E: (-100.0, 100.0),
        }
    )
    found = space.snap(
        {A: 6.0, B: 6.0, C: 6.0, D: 6.0, E: 6.0},
        {A: 10.0},
        {A: (-10.0, 10.0)},
        [[B, C], [C, D], [A, B], [D, E]],
    )
    assert found == {
        A: pytest.approx(10.0),
        **{bucket: pytest.approx(power) for bucket, power in expected.items()},
    }
    assert nearest.call_count == 3


def test_snap_keeps_moved_totals_when_others_conflict() -> None:
    """A total the moved buckets don't touch doesn't stop the others being kept.

    With C fixed, B + C can only keep its total if B stays, and then A + B can't.
    A + B is kept, as without B + C.
    """
    space = Constraints({A: (-100.0, 100.0), B: (-100.0, 100.0), C: (5.0, 5.0)})
    found = space.snap(
        {A: 6.0, B: 6.0, C: 5.0}, {A: 10.0}, {A: (-10.0, 10.0)}, [[A, B], [B, C]]
    )
    assert found == {
        A: pytest.approx(10.0),
        B: pytest.approx(2.0),
        C: pytest.approx(5.0),
    }


def test_snap_keeps_left_out_budgets_for_other_totals() -> None:
    """Keeping a total without a moved bucket doesn't break a budget kept anyway.

    No sides keep A within 5 W to 6 W, so that budget is left out, and the one after
    it too.  A goes to 10 W, and B makes up for it in A + B.  C could make up for B
    in B + C only by going above 6 W, the last budget, which the powers found keep.
    """
    space = Constraints(
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [
            _budget({A, B}, -12.0, 12.0),
            _budget({A}, 5.0, 6.0),
            _budget({C}, -100.0, 6.0),
        ],
    )
    found = space.snap(
        {A: 6.0, B: 6.0, C: 6.0}, {A: 10.0}, {A: (-10.0, 10.0)}, [[A, B], [B, C]]
    )
    assert found == {
        A: pytest.approx(10.0),
        B: pytest.approx(2.0),
        C: pytest.approx(6.0),
    }


@pytest.mark.parametrize(
    "budgets, tries",
    [([(19.0, 21.0)], 9), ([(19.0, 21.0), (-1000.0, 1000.0)], 17)],
)
def test_snap_tries_each_choice_of_sides_once(
    mocker: MockerFixture, budgets: list[tuple[float, float]], tries: int
) -> None:
    """Choices of sides that several orders of tries reach are tried once.

    Both buckets at 10 W go to 100 W, above their exclusion bounds, and no sides keep
    the first budget.  Each bucket has three sides, above or below its exclusion
    bounds or at 0 W, so there are nine choices, and each is tried once.  With a
    second budget, that one is left out after them, and the first budget alone is
    tried with the eight choices tried for every number of budgets: both buckets
    below their exclusion bounds is tried only with all budgets.
    """
    nearest = mocker.spy(Constraints, "nearest")
    space = Constraints(
        {A: (-101.0, 101.0), B: (-101.0, 101.0)},
        [_budget({A, B}, lower, upper) for lower, upper in budgets],
    )
    found = space.snap(
        {A: 10.0, B: 10.0},
        {A: 100.0, B: 100.0},
        {A: (-100.0, 100.0), B: (-100.0, 100.0)},
    )
    assert nearest.call_count == tries
    assert found == {A: pytest.approx(0.0), B: pytest.approx(0.0)}
