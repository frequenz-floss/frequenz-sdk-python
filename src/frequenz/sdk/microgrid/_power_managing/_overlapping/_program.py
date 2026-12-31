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

_MAX_TRIES = 300
"""How many sides of exclusion bounds one search tries at most.

After that, the best powers found so far are used.  If there are none, there is no
answer.
"""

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

    MOST_IMPORTANT = 0
    """More important than all others.

    Only such goals can make one component feed another to get out of exclusion bounds.
    """

    NORMAL = 1
    """The rank of most goals."""

    LEAST_IMPORTANT = 2
    """Less important than all others, like most limits on one direction."""


@dataclasses.dataclass(frozen=True)
class Goal:
    """Marks a limit that can be missed when not all limits can be kept."""

    name: str | None = None
    """What to call the limit when it is missed, or `None` to not report it."""

    rank: Rank = Rank.NORMAL
    """How important the limit is."""


@dataclasses.dataclass(frozen=True)
class _Sides:
    """The ranges that a power with exclusion bounds can take."""

    row: int
    """The row of the program that limits the power to one of the ranges."""

    ranges: list[_Range]
    """The ranges: 0 W, and what the bounds allow on each side."""

    def by_distance(self, value: float) -> list[tuple[float, _Range]]:
        """Return the ranges with their distance from a value, the nearest first."""
        return sorted(
            (max(low - value, value - high, 0.0), (low, high))
            for low, high in self.ranges
        )


def allowed_ranges(bounds: _Range, exclusion: _Range | None) -> list[_Range]:
    """Return the ranges of the powers within bounds and outside exclusion bounds.

    0 W counts as outside the exclusion bounds.
    """
    if exclusion is None:
        return [bounds]
    lower, upper = bounds
    ranges = [(0.0, 0.0)] if lower <= 0.0 <= upper else []
    if lower <= exclusion[0]:
        ranges.append((lower, min(upper, exclusion[0])))
    if exclusion[1] <= upper:
        ranges.append((max(lower, exclusion[1]), upper))
    return ranges


def nearest_in_ranges(power: float, ranges: abc.Iterable[_Range]) -> float:
    """Return the closest power in some ranges, or 0 W if there are no ranges."""
    return min(
        (min(max(power, low), high) for low, high in ranges),
        key=lambda found: abs(found - power),
        default=0.0,
    )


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
    """The solver gave no answer, or the search ended before it found any powers."""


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
        self._sides: dict[Variable, _Sides] = {}
        self._tries = 0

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

    def limit(  # pylint: disable=too-many-arguments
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
        rank: Rank = Rank.LEAST_IMPORTANT,
    ) -> None:
        """Limit how much power goes in one direction, without its sign.

        These limits are goals too, so they can be missed.
        """
        terms = {power.column(positive): 1.0 for power in powers}
        row = self._add_row(terms, 0.0, upper / _WATTS_PER_UNIT)
        self._goals.append((row, Goal(rank=rank)))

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

    def total_with_least_power(self, powers: abc.Collection[Variable]) -> float | None:
        """Return the total of some powers when they are as small as the limits allow.

        Small means that the sum of the powers without their signs is small.  It is
        `None` if the limits can't all be kept.
        """
        cost = self._minimize({column: 1.0 for power in powers for column in power})
        if cost is None:
            return None
        return round(math.fsum(p.value(self._values) for p in powers), 6) + 0.0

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

    def move_out_of_exclusion_bounds(
        self,
        current: abc.Mapping[Variable, float],
        exclusions: abc.Mapping[Variable, _Range],
    ) -> list[str]:
        """Limit powers to 0 W or to one side of their exclusion bounds.

        The sides are those that move the powers the least in total, among those tried.
        If no sides keep all goals, each goal is missed by as little as possible, from
        the first one.

        So that no component feeds another because of exclusion bounds, the powers in
        the direction opposite to the total may not grow.  Only the most important goals
        and the ranges of the powers rank above this.

        Args:
            current: The powers to stay close to.
            exclusions: The exclusion bounds of the powers that have them.

        Returns:
            The names of the missed goals.
        """
        moves = [self.add_power() for _ in current]
        for move, (power, value) in zip(moves, current.items()):
            self.limit([power], value, value, minus=[move])
        for power, exclusion in exclusions.items():
            self._add_sides(power, exclusion)
        self._limit_smaller_direction(current)
        costs = {column: 1.0 for move in moves for column in move}
        missed: list[str] = []
        if self._minimize(costs) is None:
            missed = self.relax_goals()
            self._minimize(costs, start_from_last=True)
        for power, sides in self._sides.items():
            _, (lower, upper) = sides.by_distance(power.value(self._values))[0]
            self._limit_row(sides.row, lower, upper)
        self._sides = {}
        return missed

    def _limit_smaller_direction(self, current: abc.Mapping[Variable, float]) -> None:
        """Don't let the direction with less power get more than it has now.

        The goal for this comes right after the most important ones.
        """
        up = math.fsum(value for value in current.values() if value > 0.0)
        down = -math.fsum(value for value in current.values() if value < 0.0)
        for positive, most in ((True, up), (False, down)):
            if most <= min(up, down):
                self.limit_in_direction(
                    current, positive, most + 10 * EPSILON, Rank.MOST_IMPORTANT
                )

    def relax_goals(self) -> list[str]:
        """Loosen the goals that can't all be kept.

        Each goal is missed by as little as possible, the most important one first.

        Returns:
            The names of the missed goals that have one.

        Raises:
            SolverError: If the solver has no answer, or no powers were found.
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
                least = self._minimize(
                    dict.fromkeys(columns, 1.0), start_from_last=solved
                )
            if least is None:
                # Without goals there are always powers, but the search for them can end
                # before it has tried enough sides.
                raise SolverError("Too many powers with exclusion bounds")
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

    def _add_sides(self, power: Variable, exclusion: _Range) -> None:
        """Keep a power out of its exclusion bounds, if its range allows that."""
        if ranges := allowed_ranges(self._ranges[power], exclusion):
            row = self._add_row(_sum_weights([power]), -math.inf, math.inf)
            self._sides[power] = _Sides(row, ranges)

    def _limit_row(self, row: int, lower: float, upper: float) -> None:
        """Change the limits of a row, in watts."""
        self._highs.changeRowBounds(
            row, lower / _WATTS_PER_UNIT, upper / _WATTS_PER_UNIT
        )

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

    def _minimize(
        self, costs: abc.Mapping[int, float], *, start_from_last: bool = False
    ) -> float | None:
        """Find and store the powers with the lowest cost, and return that cost.

        Args:
            costs: The cost of each column.
            start_from_last: Whether to look only for better powers than the last ones,
                which must keep the limits.

        Returns:
            The lowest cost found, or `None` if no powers that keep the limits were
                found.
        """
        size = len(self._values)
        dense = np.zeros(size)
        for column, cost in costs.items():
            dense[column] = cost
        self._highs.changeColsCost(size, np.arange(size, dtype=np.int32), dense)
        self._tries = 0
        last = float(dense @ self._values), self._values
        best = self._search(self._sides, last if start_from_last else None)
        if best is None:
            return None
        cost, self._values = best
        return cost

    def _search(
        self,
        sides: abc.Mapping[Variable, _Sides],
        best: tuple[float, list[float]] | None,
    ) -> tuple[float, list[float]] | None:
        """Find the lowest cost with every power on some side of its exclusion bounds.

        The powers are left free first.  If one is inside its exclusion bounds then, its
        sides are tried one after the other, the nearest first.

        Args:
            sides: The sides of the powers that are still free.
            best: The lowest cost found so far, and its columns.

        Returns:
            The lowest cost and its columns, or `best` if it isn't any lower.
        """
        found = self._solve()
        if found is None or (best is not None and found[0] >= best[0] - 1e-9):
            return best
        _, values = found
        nearest = {
            power: own.by_distance(power.value(values)) for power, own in sides.items()
        }
        worst = max(nearest, key=lambda power: nearest[power][0][0], default=None)
        if worst is None or nearest[worst][0][0] <= EPSILON:
            return found
        rest = {power: own for power, own in sides.items() if power != worst}
        for _, (lower, upper) in nearest[worst]:
            if self._tries >= _MAX_TRIES:
                break
            self._tries += 1
            self._limit_row(sides[worst].row, lower, upper)
            best = self._search(rest, best)
        self._limit_row(sides[worst].row, -math.inf, math.inf)
        return best

    def _solve(self) -> tuple[float, list[float]] | None:
        """Find the lowest cost, without checking exclusion bounds.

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
