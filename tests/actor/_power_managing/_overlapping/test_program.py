# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for finding powers that keep a set of limits."""

import itertools
import math
from unittest import mock

import highspy
import pytest

from frequenz.sdk.microgrid._power_managing._overlapping._program import (
    Goal,
    Program,
    SolverError,
    Variable,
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


def test_relax_goals_that_rule_each_other_out() -> None:
    """Goals that can't be kept together are loosened, from the last one added."""
    program, powers = _program((0.0, 100.0))
    program.limit(powers, 30.0, math.inf, goal=Goal("first"))
    program.limit(powers, -math.inf, 20.0, goal=Goal("second"))
    assert program.range(powers) is None
    assert program.relax_goals() == ["second"]
    assert program.range(powers) == pytest.approx((30.0, 30.0), abs=1e-4)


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
