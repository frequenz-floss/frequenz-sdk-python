# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Splitting pools into buckets, and spreading power over the buckets.

Pools can share components.  The power manager splits the components of all pools it
knows into buckets: sets of components that belong to exactly the same pools.  Pools
`{1, 2}` and `{2, 3}` give the buckets `{1}`, `{2}` and `{3}`.  Each bucket is
controlled with a single power distribution request, and a proposal for a pool is
spread over the pool's buckets.

Powers in this module are floats in watts.
"""

from __future__ import annotations

from collections import abc

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from .._base_classes import Proposal

EPSILON = 1e-6
"""Powers closer than this, in watts, are treated as equal."""

Bucket = frozenset[ComponentId]
"""A set of components that belong to exactly the same pools."""

_Total = tuple[abc.Collection[Bucket], float]
"""Some buckets, and the total power they must have."""


def watts(power: Power | None) -> float | None:
    """Return a power in watts.

    Args:
        power: The power.

    Returns:
        The power in watts, or `None` if there is no power.
    """
    return None if power is None else power.as_watts()


def walk_order(proposals: abc.Iterable[Proposal]) -> list[Proposal]:
    """Return proposals in the order they are walked, from the highest priority down.

    Proposals with the same priority are ordered by their source ID and then by their
    component IDs, both from the highest down, so that the order doesn't depend on
    when they were sent.

    Args:
        proposals: The proposals.

    Returns:
        The proposals in walk order.
    """
    return sorted(
        proposals,
        key=lambda proposal: (
            proposal.priority,
            proposal.source_id,
            sorted(proposal.component_ids),
        ),
        reverse=True,
    )


def partition(
    component_sets: abc.Iterable[frozenset[ComponentId]],
) -> dict[frozenset[ComponentId], tuple[Bucket, ...]]:
    """Split the components of the given sets into buckets.

    Args:
        component_sets: The component sets of the pools.

    Returns:
        The buckets of each given set, ordered by their smallest component ID.
    """
    sets = list(dict.fromkeys(component_sets))
    memberships: dict[ComponentId, list[int]] = {}
    for index, component_ids in enumerate(sets):
        for component_id in component_ids:
            memberships.setdefault(component_id, []).append(index)
    by_membership: dict[tuple[int, ...], set[ComponentId]] = {}
    for component_id, indexes in memberships.items():
        by_membership.setdefault(tuple(indexes), set()).add(component_id)
    buckets = sorted(
        ((frozenset(ids), set(indexes)) for indexes, ids in by_membership.items()),
        key=lambda item: min(item[0]),
    )
    return {
        component_ids: tuple(bucket for bucket, indexes in buckets if index in indexes)
        for index, component_ids in enumerate(sets)
    }


def fill(
    total: float,
    room: abc.Mapping[Bucket, float],
    group_caps: abc.Sequence[tuple[abc.Set[Bucket], float]] = (),
) -> dict[Bucket, float]:
    """Spread a total over buckets in proportion to their room.

    A bucket stops when its room is full, and the buckets of a group together stop at
    the group's cap.  What a stopped bucket can't take goes to the others, still in
    proportion to their room, until the total is placed or all buckets are stopped.

    Args:
        total: The total to spread, not negative.  It may be infinite, to fill all
            buckets as far as the room allows.
        room: The most each bucket can take.
        group_caps: The most each group of buckets can take together.

    Returns:
        The share of each bucket.  They add up to less than the total when the room
            doesn't allow more.
    """
    shares = {bucket: 0.0 for bucket in room}
    groups = [(frozenset(members) & shares.keys(), cap) for members, cap in group_caps]
    active = {bucket for bucket, size in room.items() if size > EPSILON}
    rest = total
    while rest > EPSILON:
        for members, cap in groups:
            if cap - sum(shares[bucket] for bucket in members) <= EPSILON:
                active -= members
        if not active:
            break
        weight = sum(room[bucket] for bucket in active)
        step = rest / weight
        for bucket in active:
            step = min(step, (room[bucket] - shares[bucket]) / room[bucket])
        for members, cap in groups:
            group_weight = sum(room[bucket] for bucket in members & active)
            if group_weight > 0.0:
                used = sum(shares[bucket] for bucket in members)
                step = min(step, (cap - used) / group_weight)
        for bucket in active:
            shares[bucket] += step * room[bucket]
        rest -= step * weight
        active = {
            bucket for bucket in active if room[bucket] - shares[bucket] > EPSILON
        }
    return shares
