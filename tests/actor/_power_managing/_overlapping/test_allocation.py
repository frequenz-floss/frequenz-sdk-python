# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for splitting pools into buckets and placing power in them."""

import pytest
from frequenz.client.common.microgrid.components import ComponentId

from frequenz.sdk.microgrid._power_managing._overlapping._allocation import (
    Bucket,
    fill,
    partition,
)

A: Bucket = frozenset({ComponentId(1)})
B: Bucket = frozenset({ComponentId(2)})
C: Bucket = frozenset({ComponentId(3)})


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
