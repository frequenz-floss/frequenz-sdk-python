# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Finding powers that keep a set of limits, with the HiGHS solver."""

from __future__ import annotations

import dataclasses
import enum
import math
import typing
from collections import abc

import highspy
import numpy as np

EPSILON = 1e-6
"""Powers closer than this, in watts, are treated as equal."""

_WATTS_PER_UNIT = 1024.0
"""Programs are solved in this unit, 2^10 W, which converts without rounding errors."""

_SHARE_TOLERANCE = 1e-9
"""Shares of a range closer than this are treated as equal."""

_TIME_LIMIT = 1.0
"""How long HiGHS can take to solve a program once, in seconds."""

_DUAL_SIMPLEX = 1
"""HiGHS's `simplex_strategy` for the dual simplex, which is its default."""

_PRIMAL_SIMPLEX = 4
"""HiGHS's `simplex_strategy` for the primal simplex, used for the second try."""


class Variable(typing.NamedTuple):
    """An unknown power in a program: the difference of two columns."""

    positive: int
    """The column that holds the power above 0 W."""

    negative: int
    """The column that holds the power below 0 W, without its sign."""

    def column(self, positive: bool) -> int:
        """Return the column for one direction."""
        return self.positive if positive else self.negative

    def value(self, column_values: abc.Sequence[float]) -> float:
        """Return this power in watts, given the values of all columns."""
        difference = column_values[self.positive] - column_values[self.negative]
        return difference * _WATTS_PER_UNIT


_Range = tuple[float, float]
"""The lowest and the highest power, in watts."""


class Rank(enum.IntEnum):
    """How important a goal is.  The goals with the first rank are kept first."""

    NORMAL = 1
    """The rank of most goals."""

    LEAST_IMPORTANT = 2
    """Less important than all others, like the limits on one direction."""


@dataclasses.dataclass(frozen=True)
class Goal:
    """Marks a limit that can be missed when not all limits can be kept."""

    name: str | None = None
    """What to call the limit when it is missed, or `None` to not report it."""

    rank: Rank = Rank.NORMAL
    """How important the limit is."""


def _sum_weights(
    powers: abc.Iterable[Variable], factor: float = 1.0
) -> dict[int, float]:
    """Return the weights of the columns that add up to the sum of some powers.

    Args:
        powers: The powers.
        factor: What to multiply the sum with.

    Returns:
        The weight of each column.
    """
    return {
        column: weight
        for power in powers
        for column, weight in ((power.positive, factor), (power.negative, -factor))
    }


class SolverError(Exception):
    """The solver gave no answer."""


class Program:
    """Unknown powers, and limits on sums of them, as a linear program.

    A limit with a goal can be missed when not all limits can be kept.  The goals are
    kept in the order of their ranks, and with the same rank, those added first.

    Each power is the difference of two columns that are never negative, one for each
    direction, so that a direction can have its own limits and costs.
    """

    def __init__(self) -> None:
        """Create a program without any powers."""
        self._highs = highspy.Highs()  # type: ignore[no-untyped-call]
        self._highs.setOptionValue("output_flag", False)
        # HiGHS sometimes ends with powers that break the limits, and gives no answer.
        # With presolve, this happens much more often.
        self._highs.setOptionValue("presolve", "off")
        self._highs.setOptionValue(
            "primal_feasibility_tolerance", EPSILON / _WATTS_PER_UNIT
        )
        self._ranges: dict[Variable, _Range] = {}
        self._values: list[float] = []
        """The last value found for each column."""
        self._goals: list[tuple[int, Goal]] = []
        """The goals, with the row of the program that holds the limit of each."""

    def add_power(self, lower: float = -math.inf, upper: float = math.inf) -> Variable:
        """Add an unknown power within a range."""
        power = Variable(
            self._add_column(max(0.0, upper) / _WATTS_PER_UNIT),
            self._add_column(max(0.0, -lower) / _WATTS_PER_UNIT),
        )
        self._ranges[power] = (lower, upper)
        if lower > 0.0 or upper < 0.0:
            self.limit([power], lower, upper)
        return power

    def limit(
        self,
        powers: abc.Iterable[Variable],
        lower: float,
        upper: float,
        *,
        minus: abc.Iterable[Variable] = (),
        goal: Goal | None = None,
    ) -> None:
        """Limit the sum of the given powers.

        Args:
            powers: The powers.
            lower: The lowest sum.
            upper: The highest sum.
            minus: Powers to subtract from the sum.
            goal: The name and rank of the limit if it can be missed.
        """
        terms = {**_sum_weights(powers), **_sum_weights(minus, -1.0)}
        row = self._add_row(terms, lower / _WATTS_PER_UNIT, upper / _WATTS_PER_UNIT)
        if goal is not None:
            self._goals.append((row, goal))

    def limit_in_direction(
        self,
        powers: abc.Iterable[Variable],
        positive: bool,
        upper: float,
    ) -> None:
        """Limit how much power goes in one direction, without its sign.

        These limits are goals too, so they can be missed.
        """
        terms = {power.column(positive): 1.0 for power in powers}
        row = self._add_row(terms, 0.0, upper / _WATTS_PER_UNIT)
        self._goals.append((row, Goal(rank=Rank.LEAST_IMPORTANT)))

    def range(self, powers: abc.Collection[Variable]) -> _Range | None:
        """Return the lowest and highest sum of the given powers.

        It is `None` if the limits can't all be kept.
        """
        found: list[float] = []
        for sign in (1.0, -1.0):
            if (cost := self._minimize(_sum_weights(powers, sign))) is None:
                return None
            found.append(sign * cost * _WATTS_PER_UNIT)
        low, high = (round(value, 6) + 0.0 for value in found)
        return min(low, high), max(low, high)

    def least_in_direction(
        self, powers: abc.Iterable[Variable], positive: bool
    ) -> float | None:
        """Return how much power must go in one direction at least, without its sign.

        It is `None` if the limits can't all be kept.
        """
        cost = self._minimize({p.column(positive): 1.0 for p in powers})
        return None if cost is None else max(0.0, cost * _WATTS_PER_UNIT)

    def spread_evenly(self, powers: abc.Collection[Variable]) -> dict[Variable, float]:
        """Give powers shares of their ranges that are as equal as the limits allow.

        The largest share is as small as it can be, then the next largest, and so on, so
        there is only one answer for these powers.

        Args:
            powers: The powers to make even.

        Returns:
            The value of each of these powers.
        """
        share = self._add_column()
        # The row that keeps the share of each power at the largest share or below.
        rows: dict[Variable, int] = {}
        for power in powers:
            lower, upper = self._ranges[power]
            terms = {
                column: _WATTS_PER_UNIT / limit
                for column, limit in zip(power, (upper, -lower))
                if limit > EPSILON
            }
            if terms:
                rows[power] = self._add_row({**terms, share: -1.0}, -math.inf, 0.0)
        # The shares of the powers that can't be evened out further, by their rows.
        used: dict[int, float] = {}
        largest = self._minimize({share: 1.0})
        if largest is None:
            # Limits that leave only one power can contradict each other by a rounding
            # error.
            self.relax_goals()
            largest = self._minimize({share: 1.0})
        while rows and largest is not None and largest > _SHARE_TOLERANCE:
            # A power whose row has a price is what keeps the largest share up, so it
            # has this share in every answer.
            prices = self._highs.getSolution().row_dual
            highest = max(abs(prices[row]) for row in rows.values())
            if highest < 1e-9:
                break
            for power, row in list(rows.items()):
                if abs(prices[row]) >= max(highest * 1e-6, 1e-9):
                    self._highs.changeCoeff(row, share, 0.0)
                    used[row] = largest
                    del rows[power]
            # The margin is close to the solver's own tolerance, so rounding can leave
            # no powers.  Then wider ones are tried.  If none helps, the last powers are
            # used.
            for margin in (_SHARE_TOLERANCE, 1e-8, 1e-7, 1e-6):
                for row, most in used.items():
                    self._highs.changeRowBounds(row, -math.inf, most + margin)
                if (largest := self._minimize({share: 1.0})) is not None:
                    break
        for row in (*used, *rows.values()):
            self._highs.changeRowBounds(row, -math.inf, math.inf)
        return {power: round(power.value(self._values), 6) + 0.0 for power in powers}

    def relax_goals(self) -> list[str]:
        """Loosen the goals that can't all be kept.

        Each goal is missed by as little as possible, the most important one first.

        Returns:
            The names of the missed goals that have one.

        Raises:  # noqa: DOC502
            SolverError: If the solver has no answer.
        """
        goals = sorted(self._goals, key=lambda item: item[1].rank)
        slacks: list[tuple[int, int]] = []
        for row, _ in goals:
            columns = self._add_column(), self._add_column()
            for column, value in zip(columns, (1.0, -1.0)):
                self._highs.changeCoeff(row, column, value)
            slacks.append(columns)
        missed: list[str] = []
        solved = False
        for (_, goal), columns in zip(goals, slacks):
            least: float | None = 0.0
            if not solved or any(self._values[column] > 0.0 for column in columns):
                least = self._minimize(dict.fromkeys(columns, 1.0))
            assert least is not None, "Without goals, there are always powers."
            solved = True
            if goal.name and least * _WATTS_PER_UNIT > 1e3 * EPSILON:
                missed.append(goal.name)
            # A little more than the least, so that rounding doesn't rule it out.
            self._add_row(
                dict.fromkeys(columns, 1.0),
                0.0,
                max(0.0, least) * (1.0 + 1e-6) + EPSILON / _WATTS_PER_UNIT,
            )
        return list(dict.fromkeys(missed))

    def _add_column(self, upper: float = math.inf) -> int:
        """Add a column that is at least 0, in the unit of the program."""
        self._highs.addVar(0.0, upper)
        self._values.append(0.0)
        return len(self._values) - 1

    def _add_row(
        self, terms: abc.Mapping[int, float], lower: float, upper: float
    ) -> int:
        """Limit a weighted sum of columns, in the unit of the program."""
        self._highs.addRow(
            lower,
            upper,
            len(terms),
            np.array(list(terms), dtype=np.int32),
            np.array(list(terms.values())),
        )
        return int(self._highs.getNumRow()) - 1

    def _minimize(self, costs: abc.Mapping[int, float]) -> float | None:
        """Return the lowest cost, or `None` if no powers keep the limits."""
        size = len(self._values)
        dense = np.zeros(size)
        for column, cost in costs.items():
            dense[column] = cost
        self._highs.changeColsCost(size, np.arange(size, dtype=np.int32), dense)
        best = self._solve()
        if best is None:
            return None
        cost, self._values = best
        return cost

    def _solve(self) -> tuple[float, list[float]] | None:
        """Find the lowest cost.

        Returns:
            The cost and the values, or `None` if no powers keep the limits.

        Raises:
            SolverError: If HiGHS can't tell.
        """
        status = highspy.HighsModelStatus
        found = self._run()
        if found not in (status.kOptimal, status.kInfeasible):
            # The same method would mostly fail in the same way, so another one is tried
            # once, from the start.
            self._highs.clearSolver()
            self._highs.setOptionValue("simplex_strategy", _PRIMAL_SIMPLEX)
            found = self._run()
            self._highs.setOptionValue("simplex_strategy", _DUAL_SIMPLEX)
        if found == status.kInfeasible:
            return None
        if found != status.kOptimal:
            raise SolverError(f"HiGHS stopped without an answer: {found.name}")
        return (
            float(self._highs.getObjectiveValue()),
            list(self._highs.getSolution().col_value),
        )

    def _run(self) -> highspy.HighsModelStatus:
        """Let HiGHS solve the program once, and return how it ended."""
        # HiGHS adds up the time of all solves, and compares the limit with that.
        limit = self._highs.getRunTime() + _TIME_LIMIT
        self._highs.setOptionValue("time_limit", limit)
        self._highs.run()
        return self._highs.getModelStatus()
