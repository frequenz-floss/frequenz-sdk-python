# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for finding powers that keep a set of limits."""

import itertools
import math
from unittest import mock

import highspy
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from frequenz.sdk.microgrid._power_managing._overlapping import (
    _program as program_module,
)
from frequenz.sdk.microgrid._power_managing._overlapping._program import (
    Goal,
    Program,
    Rank,
    SolverError,
    Variable,
    allowed_ranges,
)


def _program(*ranges: tuple[float, float]) -> tuple[Program, list[Variable]]:
    """Return a program with a power for each range."""
    program = Program()
    return program, [program.add_power(*bounds) for bounds in ranges]


def _values(found: dict[Variable, float], powers: list[Variable]) -> list[float]:
    """Return the values found for some powers."""
    return [found[power] for power in powers]


def test_range() -> None:
    """The range of a sum follows from the ranges of the powers and the limits."""
    program, (a, b) = _program((-100.0, 50.0), (10.0, 20.0))
    assert program.range([a, b]) == pytest.approx((-90.0, 70.0))
    program.limit([a, b], -math.inf, 0.0)
    assert program.range([a, b]) == pytest.approx((-90.0, 0.0))
    assert program.range([a]) == pytest.approx((-100.0, -10.0))
    program.limit([a], 0.0, 0.0, minus=[b])
    assert program.range([a]) is None


def test_range_is_never_inverted(monkeypatch: pytest.MonkeyPatch) -> None:
    """A range that comes out the wrong way round because of rounding is turned."""
    program, powers = _program((0.0, 100.0))
    costs = iter([2e-8, -1e-8])
    monkeypatch.setattr(program, "_minimize", lambda _: next(costs))
    found = program.range(powers)
    assert found is not None
    assert found[0] < found[1]


@pytest.mark.parametrize("scale", [1.0, 1e3, 1e6])
def test_spread_evenly(scale: float) -> None:
    """Powers use equal shares of their ranges, as far as the limits allow."""
    program, powers = _program((0.0, 100.0 * scale), (0.0, 300.0 * scale))
    program.limit(powers, 200.0 * scale, 200.0 * scale)
    assert _values(program.spread_evenly(powers), powers) == pytest.approx(
        [50.0 * scale, 150.0 * scale]
    )
    # The limits found for evenness are not kept.
    assert program.range(powers[:1]) == pytest.approx((0.0, 100.0 * scale))
    program.limit(powers[:1], 80.0 * scale, math.inf)
    assert _values(program.spread_evenly(powers), powers) == pytest.approx(
        [80.0 * scale, 120.0 * scale]
    )


def test_spread_evenly_after_the_largest_share() -> None:
    """Powers that don't have the largest share are made even too."""
    program, powers = _program(*[(-100.0, 100.0)] * 3)
    program.limit(powers[:1], 90.0, 90.0)
    program.limit(powers[1:], -40.0, -40.0)
    assert _values(program.spread_evenly(powers), powers) == pytest.approx(
        [90.0, -20.0, -20.0]
    )


def test_spread_evenly_misses_goals_that_rule_each_other_out() -> None:
    """If no powers keep all goals, the ones added first are kept."""
    program, powers = _program((0.0, 100.0))
    program.limit(powers, 30.0, math.inf, goal=Goal("first"))
    program.limit(powers, -math.inf, 20.0, goal=Goal("second"))
    assert _values(program.spread_evenly(powers), powers) == pytest.approx(
        [30.0], abs=1e-4
    )


def test_direction() -> None:
    """The power in one direction can be limited, whatever the sum."""
    program, powers = _program(*[(-100.0, 100.0)] * 2)
    program.limit(powers, 50.0, 50.0)
    program.limit(powers[1:], -30.0, -30.0)
    assert program.least_in_direction(powers, False) == pytest.approx(30.0)
    assert program.least_in_direction(powers, True) == pytest.approx(80.0)
    program.limit_in_direction(powers, False, 10.0)
    assert program.range(powers) is None


def test_move_out_of_exclusion_bounds_to_the_nearest_side() -> None:
    """Powers go to the side of their exclusion bounds that moves them the least.

    The power against the direction of the total doesn't grow, so -7 W goes to 0 W.
    """
    program, powers = _program(*[(-100.0, 100.0)] * 3)
    current = dict(zip(powers, (8.0, 2.0, -7.0)))
    exclusions = dict.fromkeys(powers, (-10.0, 10.0))
    assert not program.move_out_of_exclusion_bounds(current, exclusions)
    assert program.range(powers[:1]) == pytest.approx((10.0, 100.0))
    assert program.range(powers[1:2]) == pytest.approx((0.0, 0.0))
    assert program.range(powers[2:]) == pytest.approx((0.0, 0.0))


def test_move_out_of_exclusion_bounds_misses_later_goals() -> None:
    """The goals added first are kept, and later ones missed as little as possible."""
    program, powers = _program(*[(-100.0, 100.0)] * 2)
    program.limit(powers, 25.0, 25.0, goal=Goal("first"))
    program.limit(powers[1:], 17.0, 17.0, goal=Goal("second"))
    program.limit(powers[:1], 8.0, 8.0, goal=Goal())
    missed = program.move_out_of_exclusion_bounds(
        dict(zip(powers, (8.0, 17.0))), {powers[0]: (-10.0, 10.0)}
    )
    assert missed == ["second"]
    assert _values(program.spread_evenly(powers), powers) == pytest.approx(
        [10.0, 15.0], abs=1e-4
    )


@pytest.mark.parametrize(
    "rank, expected",
    [(Rank.NORMAL, [0.0, 0.0]), (Rank.MOST_IMPORTANT, [14.0, -10.0])],
)
def test_only_most_important_goals_let_powers_feed_each_other(
    rank: Rank, expected: list[float]
) -> None:
    """Only a most important goal can need power in the other direction."""
    program, powers = _program(*[(-100.0, 100.0)] * 2)
    program.limit(powers, 4.0, 4.0, goal=Goal("goal", rank))
    missed = program.move_out_of_exclusion_bounds(
        dict.fromkeys(powers, 2.0), dict.fromkeys(powers, (-10.0, 10.0))
    )
    assert missed == ([] if rank is Rank.MOST_IMPORTANT else ["goal"])
    values = _values(program.spread_evenly(powers), powers)
    assert sorted(values, reverse=True) == pytest.approx(expected, abs=1e-3)


def test_move_out_of_exclusion_bounds_without_another_power() -> None:
    """A power whose whole range is inside its exclusion bounds stays there."""
    program, powers = _program((5.0, 8.0))
    exclusions = {powers[0]: (-10.0, 10.0)}
    assert not program.move_out_of_exclusion_bounds({powers[0]: 6.0}, exclusions)
    assert program.range(powers) == pytest.approx((5.0, 8.0))


@pytest.mark.parametrize(
    "bounds, exclusion, expected",
    [
        ((-100.0, 100.0), None, [(-100.0, 100.0)]),
        (
            (-100.0, 100.0),
            (-10.0, 10.0),
            [(0.0, 0.0), (-100.0, -10.0), (10.0, 100.0)],
        ),
        ((-10.0, 10.0), (-10.0, 10.0), [(0.0, 0.0), (-10.0, -10.0), (10.0, 10.0)]),
        ((30.0, 110.0), (-20.0, 20.0), [(30.0, 110.0)]),
        ((-110.0, -30.0), (-20.0, 20.0), [(-110.0, -30.0)]),
        ((5.0, 8.0), (-10.0, 10.0), []),
    ],
)
def test_allowed_ranges(
    bounds: tuple[float, float],
    exclusion: tuple[float, float] | None,
    expected: list[tuple[float, float]],
) -> None:
    """The ranges are within the bounds and outside the exclusion bounds."""
    assert allowed_ranges(bounds, exclusion) == expected


def test_too_many_sides_are_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """If the tries end before any powers are found, there is no answer."""
    monkeypatch.setattr(program_module, "_MAX_TRIES", 2)
    program, powers = _program(*[(5.0, 100.0)] * 4)
    with pytest.raises(SolverError, match="Too many powers"):
        program.move_out_of_exclusion_bounds(
            dict.fromkeys(powers, 6.0), dict.fromkeys(powers, (-10.0, 10.0))
        )


def test_move_out_of_exclusion_bounds_stops_after_enough_tries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With too many sides to try, the best ones found so far are used."""
    monkeypatch.setattr(program_module, "_MAX_TRIES", 12)
    program, powers = _program(*[(-100.0, 100.0)] * 10)
    program.limit(powers, 45.0, 45.0, goal=Goal("total"))
    solve = mock.Mock(wraps=program._solve)  # pylint: disable=protected-access
    monkeypatch.setattr(program, "_solve", solve)
    exclusions = dict.fromkeys(powers, (-10.0, 10.0))
    assert not program.move_out_of_exclusion_bounds(
        dict.fromkeys(powers, 4.5), exclusions
    )
    assert solve.call_count == 1 + 12
    monkeypatch.undo()
    values = _values(program.spread_evenly(powers), powers)
    assert sum(values) == pytest.approx(45.0)
    assert all(value == 0.0 or value >= 10.0 - 1e-6 for value in values)


def test_few_tries_keep_the_most_important_goals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Few tries keep the most important goals, as each search has its own tries."""
    monkeypatch.setattr(program_module, "_MAX_TRIES", 6)
    program, powers = _program(*[(-100.0, 100.0)] * 3)
    program.limit(powers[2:], -5.0, -5.0, goal=Goal("first"))
    program.limit(powers[:2], -22.0, -22.0, goal=Goal("second"))
    program.limit(powers, -7.0, -7.0, goal=Goal("third"))
    missed = program.move_out_of_exclusion_bounds(
        dict(zip(powers, (-9.0, 27.0, -18.0))), dict.fromkeys(powers, (-10.0, 10.0))
    )
    assert missed == ["first", "third"]
    values = _values(program.spread_evenly(powers), powers)
    assert values == pytest.approx([-22.0, 0.0, 0.0], abs=1e-3)


def test_relax_goals_that_rule_each_other_out() -> None:
    """Goals that can't be kept together are loosened, from the last one added."""
    program, powers = _program((0.0, 100.0))
    program.limit(powers, 30.0, math.inf, goal=Goal("first"))
    program.limit(powers, -math.inf, 20.0, goal=Goal("second"))
    assert program.range(powers) is None
    assert program.relax_goals() == ["second"]
    assert program.range(powers) == pytest.approx((30.0, 30.0), abs=1e-4)


@given(
    st.lists(
        st.tuples(st.integers(-100, 100), st.integers(0, 80)), min_size=1, max_size=4
    ).flatmap(
        lambda components: st.tuples(
            st.just(components),
            st.integers(-100 * len(components), 100 * len(components)),
        )
    )
)
@example(([(0, 0), (54, 0), (-55, 0)], -28))
@settings(max_examples=200, deadline=None)
def test_move_out_of_exclusion_bounds_is_the_least_move(  # pylint: disable=too-many-locals
    case: tuple[list[tuple[int, int]], int],
) -> None:
    """The sides chosen keep the total and the direction, and move powers the least.

    All choices of sides are tried as a reference.
    """
    components, total = case
    program, powers = _program(*[(-100.0, 100.0)] * len(components))
    program.limit(powers, total, total, goal=Goal("total", Rank.MOST_IMPORTANT))
    start = program.spread_evenly(powers)
    current = {
        power: min(max(start[power] + offset / 4, -100.0), 100.0)
        for power, (offset, _) in zip(powers, components)
    }
    gaps = [float(gap) for _, gap in components]

    # The direction with less power may not get more.
    most = [
        sum(max(sign * value, 0.0) for value in current.values()) for sign in (-1, 1)
    ]
    limits = [
        limit if limit <= other else math.inf for limit, other in zip(most, most[::-1])
    ]
    best = math.inf
    possible = False
    for sides in itertools.product((-1, 0, 1), repeat=len(powers)):
        # Each power moves to its side first.  Then the powers in each direction move
        # until they add up to the total.
        cost = 0.0
        moved, lows, highs = [0.0, 0.0], [0.0, 0.0], [0.0, 0.0]
        for power, side, gap in zip(powers, sides, gaps):
            low, high = sorted((side * gap, side * 100.0))
            value = min(max(current[power], low), high)
            cost += abs(value - current[power])
            for sums, own in ((moved, value), (lows, low), (highs, high)):
                sums[side > 0] += own
        possible = possible or sum(lows) <= total <= sum(highs)
        lows[0], highs[1] = max(lows[0], -limits[0]), min(highs[1], limits[1])
        for negative in (moved[0], total - moved[1], lows[0], highs[0]):
            for down in (negative, total - lows[1], total - highs[1]):
                within = min(
                    down - lows[0],
                    highs[0] - down,
                    total - down - lows[1],
                    highs[1] - (total - down),
                )
                if within >= -1e-6:
                    moves = abs(down - moved[0]) + abs(total - down - moved[1])
                    best = min(best, cost + moves)

    missed = program.move_out_of_exclusion_bounds(
        current, {power: (-gap, gap) for power, gap in zip(powers, gaps)}
    )
    if math.isinf(best):
        assert missed == ([] if possible else ["total"])
        return
    assert not missed
    distances = [program.add_power() for _ in powers]
    for move, power in zip(distances, powers):
        program.limit([power], current[power], current[power], minus=[move])
    # pylint: disable-next=protected-access
    least = program._minimize({c: 1.0 for move in distances for c in move})
    assert least is not None
    assert least * 1024.0 == pytest.approx(best, abs=1e-2)


def test_solver_tries_another_method_without_an_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A solve without an answer is repeated once in another way, then it's an error."""
    status = highspy.HighsModelStatus
    program, powers = _program((0.0, 100.0))
    highs = program._highs  # pylint: disable=protected-access
    answers = [status.kUnknown]

    def model_status() -> highspy.HighsModelStatus:
        return answers.pop() if answers else original()

    original = highs.getModelStatus
    monkeypatch.setattr(highs, "getModelStatus", model_status)
    clear = mock.Mock(wraps=highs.clearSolver)
    monkeypatch.setattr(highs, "clearSolver", clear)
    options = mock.Mock(wraps=highs.setOptionValue)
    monkeypatch.setattr(highs, "setOptionValue", options)
    monkeypatch.setattr(highs, "getRunTime", mock.Mock(side_effect=itertools.count()))
    assert program.range(powers) == pytest.approx((0.0, 100.0))
    clear.assert_called_once()
    # The second try has its own time, and the solves after it use the first method.
    assert options.mock_calls == [
        mock.call("time_limit", 1.0),
        mock.call("simplex_strategy", 4),
        mock.call("time_limit", 2.0),
        mock.call("simplex_strategy", 1),
        mock.call("time_limit", 3.0),
    ]

    answers = [status.kTimeLimit] * 2
    with pytest.raises(SolverError, match="without an answer: kTimeLimit"):
        program.range(powers)


def test_time_limit_is_for_each_solve(monkeypatch: pytest.MonkeyPatch) -> None:
    """The time of the solves before doesn't count towards the limit."""
    program, powers = _program((0.0, 100.0))
    highs = program._highs  # pylint: disable=protected-access
    monkeypatch.setattr(highs, "getRunTime", lambda: 50.0)
    assert program.range(powers) == pytest.approx((0.0, 100.0))
    assert highs.getOptionValue("time_limit")[1] == 51.0


def test_spread_evenly_without_an_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    """If rounding leaves no powers, the last ones found are used."""
    program, powers = _program((0.0, 100.0), (0.0, 100.0))
    program.limit(powers, 60.0, 60.0)
    found = program.spread_evenly(powers)
    monkeypatch.setattr(program, "_solve", lambda: None)
    assert program.spread_evenly(powers) == found
