# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for splitting pools into buckets."""

from frequenz.client.common.microgrid.components import ComponentId

from frequenz.sdk.microgrid._power_managing._overlapping._buckets import (
    linked_buckets,
    partition,
)


def test_partition() -> None:
    """Components with the same pools share a bucket."""
    a, b, c, d = (ComponentId(number) for number in range(1, 5))
    pool_1, pool_2, middle = (
        frozenset({a, b, c}),
        frozenset({b, c, d}),
        frozenset({b, c}),
    )
    assert partition([pool_1, pool_2]) == {
        pool_1: (frozenset({a}), middle),
        pool_2: (middle, frozenset({d})),
    }
    assert partition([pool_1]) == {pool_1: (pool_1,)}
    assert partition([pool_1, pool_1]) == {pool_1: (pool_1,)}


def test_linked_buckets() -> None:
    """Sets that share buckets link them, also through other sets."""
    one, two, three, four = (frozenset({ComponentId(number)}) for number in range(1, 5))
    links = [{two, three}, {one, two}, {four}]
    assert linked_buckets([one], links) == {one, two, three}
    assert linked_buckets([four], links) == {four}
    assert linked_buckets([], links) == set()
