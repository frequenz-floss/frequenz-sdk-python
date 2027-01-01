# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Splitting pools into buckets.

Pools can share components.  The power manager splits the components of all pools it
knows into buckets: sets of components that belong to exactly the same pools.  Pools
`{1, 2}` and `{2, 3}` give the buckets `{1}`, `{2}` and `{3}`.  Each bucket is
controlled with a single power distribution request, and a proposal for a pool is
split over the pool's buckets.
"""

from __future__ import annotations

from collections import abc

from frequenz.client.common.microgrid.components import ComponentId

Bucket = frozenset[ComponentId]
"""A set of components that belong to exactly the same pools."""


def partition(
    component_sets: abc.Iterable[frozenset[ComponentId]],
) -> dict[frozenset[ComponentId], tuple[Bucket, ...]]:
    """Split the components of the given sets into buckets.

    Args:
        component_sets: The component sets of the pools.

    Returns:
        The buckets of each given set, ordered by their smallest component ID.
    """
    pools = dict.fromkeys(component_sets)
    by_pools: dict[frozenset[frozenset[ComponentId]], set[ComponentId]] = {}
    for component_id in {component_id for pool in pools for component_id in pool}:
        members = frozenset(pool for pool in pools if component_id in pool)
        by_pools.setdefault(members, set()).add(component_id)
    buckets = sorted(map(frozenset, by_pools.values()), key=min)
    return {
        pool: tuple(bucket for bucket in buckets if bucket <= pool) for pool in pools
    }


def linked_buckets(
    buckets: abc.Iterable[Bucket], links: abc.Collection[abc.Set[Bucket]]
) -> frozenset[Bucket]:
    """Return the given buckets and all linked to them, directly or through others.

    Args:
        buckets: The buckets to start from.
        links: Sets of buckets that are linked to each other.

    Returns:
        The given buckets and all that are linked to them.
    """
    found = set(buckets)
    while more := [link for link in links if link & found and link - found]:
        found.update(*more)
    return frozenset(found)
