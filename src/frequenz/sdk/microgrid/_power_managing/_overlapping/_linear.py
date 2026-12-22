# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""A small solver for linear programs.

It finds the values of some variables that minimise a linear cost, where each variable
has its own lower and upper bound, and each row bounds a linear sum of the variables.
Bounds can be infinite.  It is made for the tiny problems of the power manager, with
tens of variables and rows at most: it keeps a dense tableau, and picks its steps by
Bland's rule, so that it can't cycle.
"""

from __future__ import annotations

import copy
import logging
import math
from collections import abc

_logger = logging.getLogger(__name__)

_RELATIVE_TOLERANCE = 1e-9
"""The tolerance for values, relative to the largest finite bound."""

_PIVOT_TOLERANCE = 1e-9
"""Coefficients closer to 0 than this are not used as pivots."""

_COST_TOLERANCE = 1e-9
"""Reduced costs closer to 0 than this, relative to the largest cost, count as 0."""


def minimize(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    cost: abc.Sequence[float],
    rows: abc.Sequence[abc.Sequence[float]],
    row_lower: abc.Sequence[float],
    row_upper: abc.Sequence[float],
    lower: abc.Sequence[float],
    upper: abc.Sequence[float],
) -> list[float] | None:
    """Find the values that minimise a linear cost within bounds.

    Minimise `sum(cost[j] * x[j])` such that `lower[j] <= x[j] <= upper[j]` for each
    variable `j`, and `row_lower[i] <= sum(rows[i][j] * x[j]) <= row_upper[i]` for each
    row `i`.  A row with equal bounds is an equality.

    Bounds are kept to within a billionth of the largest finite bound, when the
    coefficients of the rows are 1, -1 or 0, as in the budget and total rows of the
    power manager.  Other coefficients scale the error of the rows they are in.

    Args:
        cost: The cost of each variable.
        rows: The coefficients of the variables in each row.
        row_lower: The lowest sum of each row, or `-math.inf`.
        row_upper: The highest sum of each row, or `math.inf`.
        lower: The lowest value of each variable, or `-math.inf`.
        upper: The highest value of each variable, or `math.inf`.

    Returns:
        The values of the variables, or `None` if no values keep all bounds.

    Raises:  # noqa: DOC502
        ValueError: If the inputs don't have matching lengths, or the cost has no
            lowest value within the bounds.
    """
    found = minimize_each([cost], rows, row_lower, row_upper, lower, upper)
    return None if found is None else found[0]


def minimize_each(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    costs: abc.Sequence[abc.Sequence[float]],
    rows: abc.Sequence[abc.Sequence[float]],
    row_lower: abc.Sequence[float],
    row_upper: abc.Sequence[float],
    lower: abc.Sequence[float],
    upper: abc.Sequence[float],
) -> list[list[float]] | None:
    """Find the values that minimise each of several linear costs within bounds.

    The same as calling `minimize()` for each cost, with the same results, but the
    values that keep the bounds are found only once.

    Args:
        costs: The cost of each variable, for each cost to minimise.
        rows: The coefficients of the variables in each row.
        row_lower: The lowest sum of each row, or `-math.inf`.
        row_upper: The highest sum of each row, or `math.inf`.
        lower: The lowest value of each variable, or `-math.inf`.
        upper: The highest value of each variable, or `math.inf`.

    Returns:
        The values of the variables for each cost, or `None` if no values keep all
            bounds.

    Raises:
        ValueError: If the inputs don't have matching lengths, or a cost has no
            lowest value within the bounds.
    """
    count = len(lower)
    if len(upper) != count or any(len(cost) != count for cost in costs):
        raise ValueError("Each variable needs a cost, a lower and an upper bound.")
    if len(row_lower) != len(rows) or len(row_upper) != len(rows):
        raise ValueError("Each row needs a lower and an upper bound.")
    if any(len(row) != count for row in rows):
        raise ValueError("Each row needs a coefficient for each variable.")
    bounds = list(zip(lower, upper)) + list(zip(row_lower, row_upper))
    largest = max(
        (abs(value) for bound in bounds for value in bound if math.isfinite(value)),
        default=0.0,
    )
    tolerance = _RELATIVE_TOLERANCE * max(1.0, largest)
    if any(low > high + tolerance for low, high in bounds):
        return None

    start = _Tableau(rows, bounds, tolerance)
    if start.run(start.phase_one_cost()) > tolerance:
        return None
    start.fix_artificials()
    found: list[list[float]] = []
    for index, cost in enumerate(costs):
        # Each cost starts from the values that phase one found.
        tableau = start if index == len(costs) - 1 else start.copy()
        tableau.run([*cost, *([0.0] * (tableau.columns - count))])
        found.append(
            [
                min(max(value, low), high)
                for value, (low, high) in zip(tableau.values, bounds[:count])
            ]
        )
    return found


class _Tableau:
    """The state of the simplex method.

    Each row of the tableau is an equation `sum(line[j] * x[j]) = 0` over all columns,
    with a 1 in the column of the row's basic variable and 0 in the columns of the
    other basic variables.  The columns are the variables, then one column for the
    sum of each row, then one artificial column for each row whose sum starts outside
    its bounds.  Columns that are not basic are at one of their bounds, or at 0 if
    they have none.
    """

    def __init__(  # pylint: disable=too-many-locals
        self,
        rows: abc.Sequence[abc.Sequence[float]],
        bounds: list[tuple[float, float]],
        tolerance: float,
    ) -> None:
        """Set up the tableau, with an artificial column for each row out of bounds.

        Args:
            rows: The coefficients of the variables in each row.
            bounds: The bounds of the variables, then of the row sums.
            tolerance: The tolerance for values.
        """
        count = len(bounds) - len(rows)
        self.lower = [low for low, _ in bounds]
        self.upper = [high for _, high in bounds]
        self.values = [_initial_value(low, high) for low, high in bounds[:count]]
        self.basic: list[int] = []
        self.table: list[list[float]] = []
        # The rows out of bounds, with how far out they are.
        outside: list[tuple[int, float]] = []
        for index, row in enumerate(rows):
            column = count + index
            low, high = bounds[column]
            total = math.fsum(a * x for a, x in zip(row, self.values))
            # `x[column] = sum(row * x)`, with `x[column]` basic.
            line = [-a for a in row] + [0.0] * len(rows)
            line[column] = 1.0
            self.table.append(line)
            self.basic.append(column)
            self.values.append(total)
            if total < low - tolerance or total > high + tolerance:
                bound = low if total < low else high
                self.values[column] = bound
                outside.append((index, total - bound))

        # `x[artificial] = sum(row * x) - x[column]`, with `x[artificial]` basic and
        # `x[column]` at its bound.
        for line in self.table:
            line.extend([0.0] * len(outside))
        self.signs: list[float] = []
        for position, (index, distance) in enumerate(outside):
            column = len(bounds) + position
            self.table[index][column] = 1.0
            self.basic[index] = column
            self.values.append(distance)
            sign = 1.0 if distance > 0 else -1.0
            self.signs.append(sign)
            self.lower.append(0.0 if sign > 0 else -math.inf)
            self.upper.append(math.inf if sign > 0 else 0.0)
        self.columns = len(self.values)
        self.first_artificial = len(bounds)

    def copy(self) -> _Tableau:
        """Return a copy of the tableau, that changes to it don't affect.

        Returns:
            The copy.
        """
        duplicate = copy.copy(self)
        duplicate.lower = list(self.lower)
        duplicate.upper = list(self.upper)
        duplicate.values = list(self.values)
        duplicate.basic = list(self.basic)
        duplicate.table = [list(line) for line in self.table]
        duplicate.signs = list(self.signs)
        return duplicate

    def phase_one_cost(self) -> list[float]:
        """Return the cost that measures how far the rows are outside their bounds.

        Returns:
            The cost of each column: 1 or -1 for the artificial columns, so that their
                cost is never negative, and 0 for the others.
        """
        return [0.0] * self.first_artificial + self.signs

    def fix_artificials(self) -> None:
        """Fix the artificial columns at 0, so that they are no longer used."""
        basic = set(self.basic)
        for column in range(self.first_artificial, self.columns):
            self.lower[column] = 0.0
            self.upper[column] = 0.0
            if column not in basic:
                self.values[column] = 0.0

    def run(self, cost: list[float]) -> float:
        """Minimise a cost from the current basis.

        After a large number of steps, which Bland's rule should never need, it logs a
        warning and stops with the values it has, which keep the bounds as far as they
        did before.

        Args:
            cost: The cost of each column.

        Returns:
            The lowest cost found.

        Raises:
            ValueError: If the cost has no lowest value.
        """
        tolerance = _COST_TOLERANCE * max(1.0, *(abs(value) for value in cost))
        limit = 1000 + 50 * self.columns
        for _ in range(limit):
            entering = self._entering(cost, tolerance)
            if entering is None:
                break
            column, direction = entering
            if not self._step(column, direction):
                raise ValueError("The cost has no lowest value within the bounds.")
        else:
            _logger.warning(
                "Linear program solver: stopped after %d steps with %d columns and "
                "%d rows, without finding the lowest cost.",
                limit,
                self.columns,
                len(self.table),
            )
        return math.fsum(c * x for c, x in zip(cost, self.values))

    def _entering(
        self, cost: list[float], tolerance: float
    ) -> tuple[int, float] | None:
        """Return the first column that lowers the cost when moved (Bland's rule).

        Args:
            cost: The cost of each column.
            tolerance: Reduced costs closer to 0 than this count as 0.

        Returns:
            The column and the direction to move it in, or `None` if no column lowers
                the cost.
        """
        basic_costs = [
            (line, cost[column])
            for line, column in zip(self.table, self.basic)
            if cost[column] != 0.0
        ]
        basic = set(self.basic)
        for column in range(self.columns):
            if column in basic or self.lower[column] == self.upper[column]:
                continue
            reduced = cost[column] - math.fsum(
                line[column] * value for line, value in basic_costs
            )
            if reduced < -tolerance and self.values[column] < self.upper[column]:
                return column, 1.0
            if reduced > tolerance and self.values[column] > self.lower[column]:
                return column, -1.0
        return None

    def _step(self, column: int, direction: float) -> bool:
        """Move a column in a direction as far as the bounds allow.

        Args:
            column: The column to move.
            direction: 1 to increase it, -1 to decrease it.

        Returns:
            Whether the move is limited by a bound.
        """
        if direction > 0:
            best = self.upper[column] - self.values[column]
        else:
            best = self.values[column] - self.lower[column]
        leaving: int | None = None
        leaving_basic = len(self.values)
        for index, line in enumerate(self.table):
            if abs(line[column]) <= _PIVOT_TOLERANCE:
                continue
            change = -line[column] * direction
            basic = self.basic[index]
            bound = self.upper[basic] if change > 0 else self.lower[basic]
            if math.isinf(bound):
                continue
            ratio = max(0.0, (bound - self.values[basic]) / change)
            # Bland's rule: of the rows that stop the move first, the one whose basic
            # column comes first leaves.  A column that reaches its own bound first
            # stays non-basic.
            if ratio < best or (
                ratio == best and leaving is not None and basic < leaving_basic
            ):
                best, leaving, leaving_basic = ratio, index, basic
        if math.isinf(best):
            return False
        self._move(column, direction * best)
        if leaving is not None:
            basic = self.basic[leaving]
            change = -self.table[leaving][column] * direction
            self.values[basic] = self.upper[basic] if change > 0 else self.lower[basic]
            self._pivot(leaving, column)
        return True

    def _move(self, column: int, amount: float) -> None:
        """Change a non-basic column, and the basic columns with it.

        Args:
            column: The column.
            amount: How much to change it by.
        """
        if amount == 0.0:
            return
        self.values[column] += amount
        for line, basic in zip(self.table, self.basic):
            if line[column] != 0.0:
                self.values[basic] -= line[column] * amount

    def _pivot(self, index: int, column: int) -> None:
        """Make a column basic in a row.

        Args:
            index: The row.
            column: The column.
        """
        pivot = self.table[index][column]
        line = [value / pivot for value in self.table[index]]
        line[column] = 1.0
        self.table[index] = line
        for other, row in enumerate(self.table):
            factor = row[column]
            if other == index or factor == 0.0:
                continue
            updated = [a - factor * b for a, b in zip(row, line)]
            updated[column] = 0.0
            self.table[other] = updated
        self.basic[index] = column


def _initial_value(lower: float, upper: float) -> float:
    """Return the starting value of a variable.

    Args:
        lower: The lowest value.
        upper: The highest value.

    Returns:
        The lower bound if it is finite, else the upper bound if that is, else 0.
    """
    if math.isfinite(lower):
        return lower
    if math.isfinite(upper):
        return upper
    return 0.0
