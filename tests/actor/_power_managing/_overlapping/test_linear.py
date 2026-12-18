# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for the linear program solver."""

import itertools
import math
import random

import numpy as np
import pytest

from frequenz.sdk.microgrid._power_managing._overlapping._linear import (
    _Tableau,
    minimize,
    minimize_each,
)

INF = math.inf


def test_known_program() -> None:
    """A textbook program has its known optimum."""
    # Maximise 3x + 5y with x <= 4, 2y <= 12, 3x + 2y <= 18: x = 2, y = 6.
    values = minimize(
        [-3.0, -5.0],
        [[1.0, 0.0], [0.0, 2.0], [3.0, 2.0]],
        [-INF, -INF, -INF],
        [4.0, 12.0, 18.0],
        [0.0, 0.0],
        [INF, INF],
    )
    assert values == pytest.approx([2.0, 6.0])


def test_bounds_only() -> None:
    """Without rows, each variable goes to the bound its cost prefers."""
    values = minimize([1.0, -1.0, 0.0], [], [], [], [-5.0, -5.0, 2.0], [5.0, 7.0, 3.0])
    assert values is not None
    assert values[:2] == pytest.approx([-5.0, 7.0])
    assert 2.0 <= values[2] <= 3.0


def test_infeasible() -> None:
    """Rows that can't hold together give no values."""
    assert (
        minimize(
            [0.0, 0.0],
            [[1.0, 1.0], [1.0, -1.0]],
            [10.0, -INF],
            [INF, -30.0],
            [0.0, 0.0],
            [10.0, 10.0],
        )
        is None
    )
    # Variable bounds that are crossed.
    assert minimize([0.0], [], [], [], [1.0], [0.0]) is None


def test_equality() -> None:
    """Rows with equal bounds are kept exactly."""
    values = minimize(
        [1.0, 2.0, 3.0],
        [[1.0, 1.0, 1.0], [1.0, -1.0, 0.0]],
        [6.0, 1.0],
        [6.0, 1.0],
        [0.0, 0.0, 0.0],
        [INF, INF, INF],
    )
    assert values == pytest.approx([3.5, 2.5, 0.0])


def test_degenerate() -> None:
    """A degenerate program, which cycles without an anti-cycling rule, is solved."""
    # Beale's example of cycling.
    values = minimize(
        [-0.75, 150.0, -0.02, 6.0],
        [
            [0.25, -60.0, -0.04, 9.0],
            [0.5, -90.0, -0.02, 3.0],
            [0.0, 0.0, 1.0, 0.0],
        ],
        [-INF, -INF, -INF],
        [0.0, 0.0, 1.0],
        [0.0, 0.0, 0.0, 0.0],
        [INF, INF, INF, INF],
    )
    assert values is not None
    assert -0.75 * values[0] + 150.0 * values[1] - 0.02 * values[2] + (
        6.0 * values[3]
    ) == pytest.approx(-0.05)


def test_free_variables() -> None:
    """Variables without bounds are found from the rows."""
    values = minimize(
        [1.0, 1.0],
        [[1.0, -1.0], [1.0, 1.0]],
        [3.0, -10.0],
        [3.0, INF],
        [-INF, -INF],
        [INF, INF],
    )
    assert values is not None
    assert values[0] - values[1] == pytest.approx(3.0)
    assert values[0] + values[1] == pytest.approx(-10.0)


def test_unbounded() -> None:
    """A cost without a lowest value is an error."""
    with pytest.raises(ValueError):
        minimize([-1.0], [], [], [], [0.0], [INF])


@pytest.mark.parametrize(
    "args",
    [
        # A variable without an upper bound.
        ([0.0, 0.0], [], [], [], [0.0, 0.0], [1.0]),
        # A variable without a cost.
        ([0.0], [], [], [], [0.0, 0.0], [1.0, 1.0]),
        # A row without an upper bound.
        ([0.0], [[1.0]], [0.0], [], [0.0], [1.0]),
        # A row without a coefficient for each variable.
        ([0.0, 0.0], [[1.0]], [0.0], [1.0], [0.0, 0.0], [1.0, 1.0]),
    ],
)
def test_inputs_checked(
    args: tuple[
        list[float],
        list[list[float]],
        list[float],
        list[float],
        list[float],
        list[float],
    ],
) -> None:
    """Inputs of the wrong lengths are an error."""
    with pytest.raises(ValueError):
        minimize(*args)


def test_tied_rows_leave_by_column() -> None:
    """Of two rows that stop a move at once, the one with the first basic column leaves.

    That is Bland's rule, which keeps the method from cycling, also when the order of
    the rows in the tableau is not that of their basic columns.
    """
    # Both rows stop x0 at 1, and their basic columns are the row sums 2 and 3.
    tableau = _Tableau(
        [[1.0, 0.0], [1.0, 0.0]],
        [(0.0, 10.0), (0.0, 10.0), (-INF, 1.0), (-INF, 1.0)],
        1e-9,
    )
    tableau.table.reverse()
    tableau.basic.reverse()
    assert tableau.basic == [3, 2]
    assert tableau._step(0, 1.0)  # pylint: disable=protected-access
    assert tableau.basic == [3, 0]
    assert tableau.values[0] == pytest.approx(1.0)


def test_large_powers() -> None:
    """Powers of megawatts are kept to within a billionth of their size."""
    values = minimize(
        [1.0, 1.0, 1.0],
        [[1.0, 1.0, 0.0], [0.0, 1.0, 1.0]],
        [12_345_678.9, -INF],
        [INF, -1_234_567.89],
        [-1e7, -1e7, -1e7],
        [1e7, 1e7, 1e7],
    )
    assert values is not None
    assert values[0] + values[1] >= 12_345_678.9 - 1e-2
    assert values[1] + values[2] <= -1_234_567.89 + 1e-2
    assert sum(values) == pytest.approx(12_345_678.9 - 1e7, abs=1e-2)


def _vertex_optimum(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    # pylint: disable=too-many-locals
    cost: list[float],
    rows: list[list[float]],
    row_lower: list[float],
    row_upper: list[float],
    lower: list[float],
    upper: list[float],
) -> float | None:
    """Return the optimum by trying every vertex of a bounded program."""
    count = len(cost)
    planes: list[tuple[list[float], float]] = []
    for index in range(count):
        unit = [1.0 if j == index else 0.0 for j in range(count)]
        planes += [(unit, lower[index]), (unit, upper[index])]
    for row, low, high in zip(rows, row_lower, row_upper):
        planes += [(row, low)] if math.isfinite(low) else []
        planes += [(row, high)] if math.isfinite(high) else []
    best: float | None = None
    for chosen in itertools.combinations(planes, count):
        matrix = np.array([plane for plane, _ in chosen])
        if abs(np.linalg.det(matrix)) < 1e-9:
            continue
        point = np.linalg.solve(matrix, np.array([value for _, value in chosen]))
        tolerance = 1e-7
        if any(
            not low - tolerance <= value <= high + tolerance
            for value, low, high in zip(point, lower, upper)
        ):
            continue
        sums = [float(np.dot(row, point)) for row in rows]
        if any(
            not low - tolerance <= value <= high + tolerance
            for value, low, high in zip(sums, row_lower, row_upper)
        ):
            continue
        value = float(np.dot(cost, point))
        best = value if best is None else min(best, value)
    return best


@pytest.mark.parametrize("seed", range(4))
def test_random_against_vertices(seed: int) -> None:
    """Random small programs have the optimum of the best vertex."""
    rng = random.Random(seed)
    for _ in range(150):
        count = rng.randint(2, 3)
        lower = [float(rng.randint(-10, 0)) for _ in range(count)]
        upper = [low + float(rng.randint(0, 10)) for low in lower]
        rows = [
            [float(rng.choice([-2, -1, 0, 1, 1, 2])) for _ in range(count)]
            for _ in range(rng.randint(0, 3))
        ]
        row_lower: list[float] = []
        row_upper: list[float] = []
        for _ in rows:
            low = rng.choice([-INF, float(rng.randint(-15, 15))])
            high = rng.choice([INF, float(rng.randint(-15, 15))])
            if rng.random() < 0.2 and math.isfinite(low):
                high = low
            row_lower.append(min(low, high))
            row_upper.append(max(low, high))
        cost = [float(rng.choice([-2, -1, 0, 1, 3])) for _ in range(count)]
        expected = _vertex_optimum(cost, rows, row_lower, row_upper, lower, upper)
        values = minimize(cost, rows, row_lower, row_upper, lower, upper)
        if expected is None:
            assert values is None
            continue
        assert values is not None
        for value, low, high in zip(values, lower, upper):
            assert low - 1e-7 <= value <= high + 1e-7
        for row, low, high in zip(rows, row_lower, row_upper):
            assert low - 1e-7 <= float(np.dot(row, values)) <= high + 1e-7
        assert float(np.dot(cost, values)) == pytest.approx(expected, abs=1e-7)


@pytest.mark.parametrize("seed", range(4))
def test_each_cost_as_minimize(seed: int) -> None:
    """Several costs at once give exactly what separate calls give."""
    rng = random.Random(seed)
    infeasible = 0
    for _ in range(150):
        count = rng.randint(2, 5)
        lower = [rng.uniform(-100.0, 0.0) for _ in range(count)]
        upper = [low + rng.uniform(0.0, 200.0) for low in lower]
        rows = [
            [rng.choice([0.0, 1.0, 1.0, -1.0, 0.5]) for _ in range(count)]
            for _ in range(rng.randint(0, 4))
        ]
        row_lower: list[float] = []
        row_upper: list[float] = []
        for _ in rows:
            low = rng.choice([-INF, rng.uniform(-150.0, 150.0)])
            high = rng.choice([INF, rng.uniform(-150.0, 150.0)])
            row_lower.append(min(low, high))
            row_upper.append(max(low, high))
        cost = [rng.choice([0.0, 1.0, -1.0, 0.3]) for _ in range(count)]
        costs = [cost, [-c for c in cost], [rng.uniform(-1.0, 1.0) for _ in cost]]
        found = minimize_each(costs, rows, row_lower, row_upper, lower, upper)
        separate = [
            minimize(each, rows, row_lower, row_upper, lower, upper) for each in costs
        ]
        if found is None:
            infeasible += 1
            assert separate == [None] * len(costs)
        else:
            assert found == separate
    # Both kinds of programs were tried.
    assert 0 < infeasible < 150
