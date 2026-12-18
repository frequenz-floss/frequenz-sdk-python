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

# pylint: disable=too-many-lines

from __future__ import annotations

import dataclasses
import itertools
import math
from collections import abc

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power
from more_itertools import unique_everseen

from .._base_classes import Proposal
from ._linear import minimize, minimize_each

EPSILON = 1e-6
"""Powers closer than this, in watts, are treated as equal."""

_MAX_SNAP_TRIES = 256
"""How many tries one `Constraints.snap()` makes at most.

Each try is a `Constraints.nearest()` call for a combination of exclusion bound sides,
counted over all numbers of budgets and both with and without the totals with a moved
bucket.  Keeping the totals without a moved bucket once the sides are found takes at
most one more call per such total, which is not counted, so that the powers don't depend
on whether the sides were found with the last try.  Each call solves at most two linear
programs: the second evens out the moves of the powers found.  With this cap, a
calculation that can't keep its budgets took about 0.03 s with 12 buckets with exclusion
bounds.
"""

_RELATIVE_EPSILON = 1e-9
"""Large powers closer than this fraction of their size are treated as equal."""

Bucket = frozenset[ComponentId]
"""A set of components that belong to exactly the same pools."""

_Total = tuple[abc.Collection[Bucket], float]
"""Some buckets, and the total power they must have."""


def _sides_key(
    sides: abc.Mapping[Bucket, tuple[float, float]],
) -> frozenset[tuple[Bucket, tuple[float, float]]]:
    """Return a key that is the same for the same choice of sides.

    Args:
        sides: The range of each bucket, on the side chosen.

    Returns:
        The buckets and their ranges.
    """
    return frozenset(sides.items())


def watts(power: Power | None) -> float | None:
    """Return a power in watts.

    Args:
        power: The power.

    Returns:
        The power in watts, or `None` if there is no power.
    """
    return None if power is None else power.as_watts()


def same_power(first: float, second: float) -> bool:
    """Return whether two powers are treated as equal.

    Args:
        first: A power.
        second: Another power.

    Returns:
        Whether they are closer than `EPSILON`, or than a billionth of their size.
    """
    return math.isclose(first, second, rel_tol=_RELATIVE_EPSILON, abs_tol=EPSILON)


def nearest_zero(low: float, high: float) -> float:
    """Return the power closest to 0 W within a range.

    Args:
        low: The lowest power.
        high: The highest power.

    Returns:
        0 W if it is in the range, else the end of the range closest to it.
    """
    return min(max(0.0, low), high)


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


@dataclasses.dataclass(frozen=True)
class Budget:
    """Bounds on the total power of several buckets."""

    buckets: frozenset[Bucket]
    """The buckets whose total power the budget limits."""

    lower: float
    """The lowest total power allowed."""

    upper: float
    """The highest total power allowed."""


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


class Constraints:
    """The powers that some buckets can take together.

    Some buckets are free, each within its own range, and the others have a fixed
    power.  Each budget limits the total power of its buckets.  Buckets of a budget
    that are neither free nor fixed count as 0 W, and budgets whose buckets are all
    fixed are left out, because the free buckets can't change them.

    The answers are exact, to within the tolerance of the solver: questions about free
    buckets that a budget links to other free buckets are answered with a linear
    program, and the others directly.
    """

    def __init__(
        self,
        ranges: abc.Mapping[Bucket, tuple[float, float]],
        budgets: abc.Iterable[Budget] = (),
        fixed: abc.Mapping[Bucket, float] | None = None,
    ) -> None:
        """Create the constraints.

        Args:
            ranges: The lowest and highest power of each free bucket.
            budgets: The budgets to keep, from the highest priority down.
            fixed: The power of each fixed bucket.
        """
        self._ranges = dict(ranges)
        self._budgets = tuple(budgets)
        self._fixed = dict(fixed or {})
        self._box = dict(self._ranges)
        self._linked: list[tuple[tuple[Bucket, ...], float, float]] = []
        self._links: dict[Bucket, list[int]] = {}
        # The free buckets that share a budget with a bucket whose range is a single
        # power, so that questions about that bucket also check them.
        self._partners: dict[Bucket, set[Bucket]] = {}
        # A free bucket whose range is a single power counts at that power in the
        # budgets that have other free buckets, as a fixed bucket would, so that the
        # powers found don't depend on which of the two it is.
        single_powers = {
            bucket: low for bucket, (low, high) in self._ranges.items() if low == high
        }
        for budget in self._budgets:
            members = sorted(
                (bucket for bucket in budget.buckets if bucket in self._ranges), key=min
            )
            if not members:
                continue
            if any(bucket not in single_powers for bucket in members):
                for bucket in members:
                    if bucket in single_powers:
                        self._partners.setdefault(bucket, set()).update(
                            other for other in members if other not in single_powers
                        )
                members = [bucket for bucket in members if bucket not in single_powers]
            offset = math.fsum(
                single_powers.get(bucket, 0.0) + self._fixed.get(bucket, 0.0)
                for bucket in budget.buckets
                if bucket not in members
            )
            lower, upper = budget.lower - offset, budget.upper - offset
            if len(members) == 1:
                low, high = self._box[members[0]]
                self._box[members[0]] = (max(low, lower), min(high, upper))
                continue
            for bucket in members:
                self._links.setdefault(bucket, []).append(len(self._linked))
            self._linked.append((tuple(members), lower, upper))

    def box(self, bucket: Bucket) -> tuple[float, float]:
        """Return the range of a free bucket, narrowed by the budgets it alone is in.

        Args:
            bucket: The free bucket.

        Returns:
            Its lowest and highest power.  The lowest is above the highest if the
                budgets leave no power for it.
        """
        return self._box[bucket]

    def linked(self, buckets: abc.Iterable[Bucket]) -> bool:
        """Return whether a budget links any of the given buckets to other free ones.

        Args:
            buckets: The buckets.

        Returns:
            Whether a budget limits the total of one of them and another free bucket.
        """
        return any(bucket in self._links for bucket in buckets)

    def range(self, buckets: abc.Iterable[Bucket]) -> tuple[float, float] | None:
        """Return the range of the total power of some buckets.

        Every total in the range can be reached with powers that keep all bounds.

        Args:
            buckets: The buckets.  Fixed buckets add their power.

        Returns:
            The lowest and highest total, or `None` if no powers keep all bounds.  The
                lowest is never above the highest.
        """
        chosen = set(buckets)
        offset = math.fsum(
            self._fixed.get(bucket, 0.0) for bucket in chosen - self._ranges.keys()
        )
        members, linked = self._linked_free_buckets(chosen)
        if any(self._box_empty(bucket) for bucket in members):
            return None
        if not linked:
            lowest_total = offset + math.fsum(
                self._box[b][0] for b in members if b in chosen
            )
            highest_total = offset + math.fsum(
                self._box[b][1] for b in members if b in chosen
            )
        else:
            cost = [1.0 if bucket in chosen else 0.0 for bucket in members]
            rows, row_lower, row_upper = self._rows(members, linked, {})
            found = minimize_each(
                [cost, [-c for c in cost]],
                rows,
                row_lower,
                row_upper,
                # A range the wrong way round by up to `EPSILON` is its highest power
                # alone, as below, so that the solver doesn't find it infeasible.
                [min(self._box[bucket]) for bucket in members],
                [self._box[bucket][1] for bucket in members],
            )
            if found is None:
                return None
            lowest_total, highest_total = (
                offset + math.fsum(c * x for c, x in zip(cost, values))
                for values in found
            )
        # When the bounds allow only a single total, rounding can leave the lowest a
        # little above the highest: a bucket's range narrowed by budgets can be the
        # wrong way round by up to `EPSILON`, and the solver keeps the bounds only to
        # within its tolerance.  The range is then the highest total alone, which is
        # what clamping a power into a bucket's narrowed range gives, so that `spread`
        # and `nearest` reach it.
        return min(lowest_total, highest_total), highest_total

    def nearest(  # pylint: disable=too-many-locals
        self,
        hint: abc.Mapping[Bucket, float],
        totals: abc.Sequence[tuple[abc.Collection[Bucket], float]] = (),
    ) -> dict[Bucket, float] | None:
        """Return the powers closest to a hint that keep all bounds.

        Closest means with the smallest sum of distances.  The free buckets that the
        hint leaves out get their power later: the powers returned leave them powers
        within their ranges that keep all bounds.

        Args:
            hint: The power wanted for some free buckets.
            totals: The total power that some of the hinted buckets must have.

        Returns:
            The power of each hinted bucket, or `None` if no powers keep all bounds.
        """
        members, linked = self._linked_free_buckets(hint)
        if any(self._box_empty(bucket) for bucket in members):
            return None
        start = {
            bucket: min(max(power, self._box[bucket][0]), self._box[bucket][1])
            for bucket, power in hint.items()
        }
        if all(
            all(bucket in start for bucket in self._linked[index][0])
            and self._keeps_linked_budget(index, start)
            for index in linked
        ) and all(
            same_power(math.fsum(start[bucket] for bucket in buckets), total)
            for buckets, total in totals
        ):
            return start

        # Each hinted bucket moves up or down from its hint, by the values of two
        # columns, and the other buckets take any power in their range.
        columns: dict[Bucket, int] = {}
        cost: list[float] = []
        lower: list[float] = []
        upper: list[float] = []
        for bucket in members:
            low, high = self._box[bucket]
            columns[bucket] = len(cost)
            if bucket in start:
                cost.extend((1.0, 1.0))
                lower.extend((0.0, 0.0))
                upper.extend(
                    (max(0.0, high - start[bucket]), max(0.0, start[bucket] - low))
                )
            else:
                cost.append(0.0)
                # As in `range`, a range the wrong way round by up to `EPSILON` is its
                # highest power alone.
                lower.append(min(low, high))
                upper.append(high)
        rows, row_lower, row_upper = self._rows(members, linked, start, columns)
        for buckets, total in totals:
            row = [0.0] * len(cost)
            for bucket in buckets:
                row[columns[bucket]] = 1.0
                row[columns[bucket] + 1] = -1.0
            rest = total - math.fsum(start[bucket] for bucket in buckets)
            rows.append(row)
            row_lower.append(rest)
            row_upper.append(rest)
        values = minimize(cost, rows, row_lower, row_upper, lower, upper)
        if values is None:
            return None
        moved = math.fsum(c * x for c, x in zip(cost, values))
        if moved > EPSILON:
            values = _even_out_moves(
                values, moved, cost, rows, row_lower, row_upper, lower, upper
            )

        return {
            bucket: power + values[columns[bucket]] - values[columns[bucket] + 1]
            for bucket, power in start.items()
        }

    def spread(  # pylint: disable=too-many-locals
        self,
        total: float,
        buckets: abc.Collection[Bucket],
        up: abc.Sequence[abc.Set[Bucket]] = (),
        down: abc.Sequence[abc.Set[Bucket]] = (),
    ) -> dict[Bucket, float] | None:
        """Spread a total power over free buckets.

        The spread starts from the powers closest to 0 W that keep all bounds, and
        moves from there in the total's direction, over the buckets in proportion to
        their room in that direction, tier by tier.  The result is the nearest powers
        to that spread that keep all bounds and add up to the total.

        A total outside `range(buckets)` is clamped to the range of a single bucket
        that no budget links to other free buckets.  Over several buckets, no powers
        add up to it, so the result is `None`.

        Args:
            total: The total power, normally within `range(buckets)`.
            buckets: The free buckets.
            up: The order to fill the buckets in when the total is above the powers
                closest to 0 W: the buckets of each tier are used up before the next
                tier is used.  Buckets in no tier come last.
            down: The order to fill the buckets in when the total is below them.

        Returns:
            The power of each bucket, or `None` if no powers keep all bounds and add
                up to the total.
        """
        if len(buckets) == 1 and not self.linked(buckets):
            # A single bucket takes the power as it is, so that it is not changed by
            # rounding.
            (bucket,) = buckets
            if self._box_empty(bucket):
                return None
            low, high = self._box[bucket]
            return {bucket: min(max(total, low), high)}
        base = self.nearest(
            {bucket: nearest_zero(*self._box[bucket]) for bucket in buckets}
        )
        if base is None:
            return None
        rest = total - math.fsum(base.values())
        positive = rest > 0
        if positive:
            room = {b: max(0.0, self._box[b][1] - power) for b, power in base.items()}
        else:
            room = {b: max(0.0, power - self._box[b][0]) for b, power in base.items()}
        caps: list[tuple[frozenset[Bucket], float]] = []
        for members, lower, upper in self._linked:
            if all(bucket in base for bucket in members):
                used = math.fsum(base[bucket] for bucket in members)
                caps.append(
                    (
                        frozenset(members),
                        max(0.0, upper - used if positive else used - lower),
                    )
                )
        shares = _fill_tiers(abs(rest), room, caps, up if positive else down)
        sign = 1.0 if positive else -1.0
        hint = {bucket: power + sign * shares[bucket] for bucket, power in base.items()}
        return self.nearest(hint, [(list(hint), total)])

    def snap(  # pylint: disable=too-many-locals,too-many-branches,too-many-statements
        self,
        powers: abc.Mapping[Bucket, float],
        preferred: abc.Mapping[Bucket, float],
        exclusions: abc.Mapping[Bucket, tuple[float, float]],
        totals: abc.Sequence[abc.Collection[Bucket]] = (),
    ) -> dict[Bucket, float]:
        """Move powers out of the buckets' exclusion bounds, keeping the budgets.

        The preferred powers say where the powers inside the exclusion bounds should go,
        bucket by bucket.  Each bucket then stays on its side of its exclusion bounds,
        or at 0 W.  The powers nearest to the preferred ones are found that keep the
        budgets the given powers keep, and the total power of each of the given sets of
        buckets that holds a moved bucket.

        If the preferred sides can't keep them, the moved powers are set to 0 W, where
        that is inside their exclusion bounds, one bucket after the other.  Then the
        other sides of each bucket are tried, one bucket at a time, the moved ones
        first, both with the moved powers at 0 W and on their preferred sides.  These
        first sides are tried with every number of budgets.  With all budgets, the other
        combinations of sides follow, the ones with the fewest buckets off their
        preferred sides first, as far as the cap allows after holding back tries for the
        first sides of each lower number of budgets.

        If no sides tried keep the totals, the first ones that keep the budgets alone
        are used.  If none do, the first sides are tried with fewer budgets, leaving out
        the last ones first, as far as the cap allows.

        Once some sides keep the totals of the sets with a moved bucket, or there are no
        such sets, the totals of the other sets are kept too where those sides allow it
        without breaking a budget that the powers found keep.  They are kept one at a
        time, in the order given, until one can't be.  That takes at most one
        `nearest()` call per set without a moved bucket, which the cap doesn't count.

        A total that comes before a set with a moved bucket may make more power flow
        between the buckets, charging some from others (the smaller of their total
        positive and total negative power), as keeping a less important total broke
        it.  One that comes after all of them may not: it is kept only if the powers
        that keep it make no more power flow than the powers kept before it.  Whether a
        total without a moved bucket is kept never depends on the totals without a
        moved bucket that come after it.

        If not even the first budget can be kept, or the cap of `_MAX_SNAP_TRIES`
        tries is reached before any sides keep the budgets, each moved power goes to the
        side closest to 0 W.

        Args:
            powers: The power of some free buckets.
            preferred: Where each power inside its exclusion bounds goes, if its
                bucket is on its own.
            exclusions: The exclusion bounds of the buckets that have them.
            totals: Sets of the buckets whose total power should not change, from
                the most important down.

        Returns:
            The power of each bucket.
        """
        moved = {
            bucket: power
            for bucket, power in preferred.items()
            if not same_power(power, powers[bucket])
        }
        result = {**powers, **moved}
        if not moved:
            return result
        moved_totals: list[_Total] = []
        # The totals that no moved power is in can still change, when the buckets
        # that make up for the moved powers are in them too.
        other_totals: list[_Total] = []
        # How many of those come before the last total with a moved power.
        others_before_moved = 0
        for group in totals:
            if len(group) <= 1:
                continue
            total = (group, math.fsum(powers[bucket] for bucket in group))
            if moved.keys().isdisjoint(group):
                other_totals.append(total)
            else:
                moved_totals.append(total)
                others_before_moved = len(other_totals)
        if not moved_totals and not any(
            len(budget.buckets) > 1 and not moved.keys().isdisjoint(budget.buckets)
            for budget in self._budgets
        ):
            return result

        budgets = [
            budget for budget in self._budgets if self._may_keep_budget(budget, powers)
        ]
        sides = {
            bucket: self._side(bucket, power, exclusions.get(bucket))
            for bucket, power in result.items()
        }

        others = {
            bucket: self._other_sides(bucket, sides[bucket], exclusion)
            for bucket in [
                *sorted(moved, key=min),
                *sorted(result.keys() - moved.keys(), key=min),
            ]
            if (exclusion := exclusions.get(bucket)) is not None
        }

        def switched_sides(
            switched_counts: abc.Iterable[int],
        ) -> abc.Iterator[dict[Bucket, tuple[float, float]]]:
            """Return the choices of sides with some buckets switched to another side.

            Args:
                switched_counts: The numbers of buckets switched to another side, in
                    the order to try.

            Returns:
                The range of each bucket, for each choice of buckets and their other
                    sides, in the order of `others`.
            """
            return (
                {**sides, **dict(zip(switched, picks))}
                for count in switched_counts
                for switched in itertools.combinations(others, count)
                for picks in itertools.product(*(others[b] for b in switched))
            )

        # pydoclint misses the yields of nested functions without a `return`.
        def first_sides() -> (  # noqa: DOC201,DOC403
            abc.Iterator[dict[Bucket, tuple[float, float]]]
        ):
            """Yield the first choices of sides, tried with every number of budgets.

            The preferred sides come first.  Then the moved buckets go to 0 W, where
            that is inside their exclusion bounds, one more bucket each time.  If any
            did, each bucket then goes to each of its other sides alone, from there.
            Last, each bucket goes to each of its other sides alone, from the
            preferred sides.

            Yields:
                The range of each bucket, on the side to try, in the order to try.
            """
            yield sides
            chosen = dict(sides)
            for bucket in [bucket for bucket in others if bucket in moved]:
                if (0.0, 0.0) in others[bucket]:
                    chosen[bucket] = (0.0, 0.0)
                    yield dict(chosen)
            if chosen != sides:
                for bucket, options in others.items():
                    for side in options:
                        if chosen[bucket] != side:
                            yield {**chosen, bucket: side}
            # Then each bucket on another side alone.
            yield from switched_sides([1])

        # The number of side combinations grows exponentially with the buckets that
        # have exclusion bounds, so at most `_MAX_SNAP_TRIES` tries are made:
        # exclusion bounds are kept on a best effort basis.
        tries = _MAX_SNAP_TRIES

        def keep_other_totals(
            ranges: abc.Mapping[Bucket, tuple[float, float]],
            budget_count: int,
            found: dict[Bucket, float],
        ) -> dict[Bucket, float]:
            """Return powers found that also keep the totals without a moved bucket.

            They are kept as `snap()` describes.

            Args:
                ranges: The range of each free bucket, on the sides found.
                budget_count: How many of the budgets that the given powers keep,
                    from the first, the powers found keep too.  The other budgets are
                    kept only where the powers found keep them anyway.
                found: The powers that the sides found keep the budgets and the totals
                    with a moved bucket with.

            Returns:
                The power of each bucket: the powers nearest to the preferred ones that
                    keep the same budgets and totals as the powers found, and the totals
                    without a moved bucket that can be kept, or the powers found if not
                    even the first one can.
            """
            if not other_totals:
                return found
            kept_budgets = set(budgets[:budget_count])
            # The budgets left out that the powers found keep anyway are kept too.
            space = Constraints(
                ranges,
                [
                    budget
                    for budget in self._budgets
                    if budget in kept_budgets or self._may_keep_budget(budget, found)
                ],
                self._fixed,
            )

            def keeping(count: int) -> dict[Bucket, float] | None:
                """Return powers keeping the moved totals and the first `count` others.

                The moved totals are those with a moved bucket.

                Args:
                    count: How many of the totals without a moved bucket to keep,
                        from the first, in the order given.

                Returns:
                    The powers nearest to the preferred ones, or `None` if no powers
                        that `space` allows keep all of these totals.
                """
                return space.nearest(result, [*moved_totals, *other_totals[:count]])

            # The totals before the last one with a moved bucket are kept first, and
            # may make more power flow.  If they can all be kept, that takes one call,
            # which gives the same powers as keeping them one at a time.
            count = 0
            if (
                others_before_moved
                and (powers := keeping(others_before_moved)) is not None
            ):
                count, found = others_before_moved, powers
            else:
                # They are kept one at a time, but not the last of them, which the
                # call above shows can't be kept.
                while (
                    count < others_before_moved - 1
                    and (powers := keeping(count + 1)) is not None
                ):
                    count, found = count + 1, powers
                if count < others_before_moved:
                    return found
            # The power that flows between the buckets with the totals kept so far.
            flow_cap = circulating_power(found.values())
            # Each of the rest may not make more power flow than the powers kept
            # before it.
            while (
                count < len(other_totals) and (powers := keeping(count + 1)) is not None
            ):
                flowing = circulating_power(powers.values())
                if flowing > flow_cap + EPSILON:
                    break
                count, found, flow_cap = count + 1, powers, flowing
            return found

        def attempt(
            space: Constraints, required: list[_Total]
        ) -> dict[Bucket, float] | None:
            """Spend a try on the powers that keep the budgets of a space and totals.

            Args:
                space: The constraints of the sides tried.
                required: The totals to keep.

            Returns:
                The powers nearest to the preferred ones, or `None` if no powers keep
                    the budgets and the totals, or no tries are left.
            """
            nonlocal tries
            if tries == 0:
                return None
            tries -= 1
            return space.nearest(result, required)

        # Each choice of sides is tried once, even when several orders reach it.
        first = list(unique_everseen(first_sides(), key=_sides_key))
        # With totals, the preferred sides take one try more than the others: with
        # the totals and then without them.
        first_tries = len(first) + (1 if moved_totals else 0)
        for count in range(len(budgets), 0 if budgets else -1, -1):
            choices: abc.Iterable[dict[Bucket, tuple[float, float]]] = first
            if count == len(budgets):
                # Some budgets can only be kept if several buckets cross their
                # exclusion bounds together, so the other combinations follow, from
                # the fewest buckets on another side up.
                choices = unique_everseen(
                    itertools.chain(first, switched_sides(range(2, len(others) + 1))),
                    key=_sides_key,
                )
            # Until some sides keep these budgets, tries are held back for the first
            # sides of each lower number of budgets, as far as the cap allows after
            # the first sides of this one.
            held = min(max(count - 1, 0) * first_tries, max(0, tries - first_tries))
            # The first powers that keep the budgets, without the totals.
            budgets_only: dict[Bucket, float] | None = None
            for choice in choices:
                if tries == 0 or (budgets_only is None and tries <= held):
                    break
                ranges = {**self._ranges, **choice}
                space = Constraints(ranges, budgets[:count], self._fixed)
                # Sides that can't keep the budgets can't keep the totals either, so
                # after the first choice, the budgets alone are tried first, until
                # some sides keep them.
                if moved_totals and budgets_only is None and choice is not sides:
                    if (budgets_only := attempt(space, [])) is None:
                        continue
                if (found := attempt(space, moved_totals)) is not None:
                    # The other totals are kept too where these sides allow it.  They
                    # are tried only once the totals with a moved bucket hold, so that
                    # keeping them never costs one of those, nor a budget.
                    return keep_other_totals(ranges, count, found)
                if moved_totals and choice is sides:
                    budgets_only = attempt(space, [])
            if budgets_only is not None:
                return budgets_only
        # No sides tried keep the budgets, so each moved power goes to the side
        # closest to 0 W.
        for bucket in [bucket for bucket in others if bucket in moved]:
            options = others[bucket]
            result[bucket] = min(
                (nearest_zero(low, high) for low, high in [sides[bucket], *options]),
                key=abs,
            )
        return result

    def _side(
        self, bucket: Bucket, power: float, exclusion: tuple[float, float] | None
    ) -> tuple[float, float]:
        """Return the range on the side of the exclusion bounds that a power is on.

        Args:
            bucket: The bucket.
            power: Its power.
            exclusion: Its exclusion bounds, if it has them.

        Returns:
            The part of the bucket's range on the power's side of the exclusion
                bounds, or only the power itself if it is inside them or the part
                is empty.
        """
        low, high = self._ranges[bucket]
        if exclusion is None:
            side = (low, high)
        elif power >= exclusion[1] - EPSILON:
            side = (max(low, exclusion[1]), high)
        elif power <= exclusion[0] + EPSILON:
            side = (low, min(high, exclusion[0]))
        else:
            side = (power, power)
        if not side[0] - EPSILON <= power <= side[1] + EPSILON:
            side = (power, power)
        return side

    def _other_sides(
        self,
        bucket: Bucket,
        side: tuple[float, float],
        exclusion: tuple[float, float],
    ) -> list[tuple[float, float]]:
        """Return the other places a power inside the exclusion bounds can go.

        Args:
            bucket: The bucket.
            side: The side it is on now.
            exclusion: Its exclusion bounds.

        Returns:
            0 W if that is inside the exclusion bounds, and the parts of the
                bucket's range below and above them, without the given side.
        """
        low, high = self._ranges[bucket]
        options = [(low, min(high, exclusion[0])), (max(low, exclusion[1]), high)]
        if exclusion[0] < 0.0 < exclusion[1] and low <= 0.0 <= high:
            options.insert(0, (0.0, 0.0))
        return [
            option for option in options if option[0] <= option[1] and option != side
        ]

    def _may_keep_budget(
        self, budget: Budget, powers: abc.Mapping[Bucket, float]
    ) -> bool:
        """Return whether some powers keep a budget, or don't rule it out yet.

        Args:
            budget: The budget.
            powers: The power of some free buckets.

        Returns:
            Whether some of the budget's free buckets have no power in `powers`, so
                they get their power later, or else whether the budget's total is
                within its bounds, to within `EPSILON`.
        """
        total = 0.0
        for bucket in budget.buckets:
            if bucket in powers:
                total += powers[bucket]
            elif bucket in self._ranges:
                return True
            else:
                total += self._fixed.get(bucket, 0.0)
        return budget.lower - EPSILON <= total <= budget.upper + EPSILON

    def _box_empty(self, bucket: Bucket) -> bool:
        """Return whether a free bucket's narrowed range is empty.

        Args:
            bucket: The bucket.

        Returns:
            Whether its lowest power is above its highest by more than `EPSILON`.
        """
        low, high = self._box[bucket]
        return low > high + EPSILON

    def _keeps_linked_budget(
        self, index: int, powers: abc.Mapping[Bucket, float]
    ) -> bool:
        """Return whether powers keep a budget that links several free buckets.

        Args:
            index: The index of the budget.
            powers: The power of each of its buckets.

        Returns:
            Whether the total is within the budget's bounds.
        """
        members, lower, upper = self._linked[index]
        total = math.fsum(powers[bucket] for bucket in members)
        return lower - EPSILON <= total <= upper + EPSILON

    def _linked_free_buckets(
        self, buckets: abc.Iterable[Bucket]
    ) -> tuple[list[Bucket], list[int]]:
        """Return the linked free buckets and the indexes of the budgets that link them.

        Args:
            buckets: The buckets.

        Returns:
            The given free buckets and those that budgets link to them, directly or
                through any number of others, ordered by their smallest component ID,
                and the indexes of the budgets that link them.  A bucket whose range is a
                single power links to the other free buckets of its budgets too,
                because its power limits theirs.
        """
        seen = {bucket for bucket in buckets if bucket in self._ranges}
        todo = list(seen)
        linked: set[int] = set()
        while todo:
            bucket = todo.pop()
            others = set(self._partners.get(bucket, ()))
            for index in self._links.get(bucket, ()):
                if index not in linked:
                    linked.add(index)
                    others.update(self._linked[index][0])
            for other in others - seen:
                seen.add(other)
                todo.append(other)
        return sorted(seen, key=min), sorted(linked)

    def _rows(  # pylint: disable=too-many-locals
        self,
        members: list[Bucket],
        linked: list[int],
        start: abc.Mapping[Bucket, float],
        columns: abc.Mapping[Bucket, int] | None = None,
    ) -> tuple[list[list[float]], list[float], list[float]]:
        """Return the rows of a linear program for the linking budgets.

        Args:
            members: The free buckets of the program.
            linked: The indexes of the budgets.
            start: The hint of the buckets that move up or down from it, with two
                columns each.
            columns: The first column of each bucket, if not one column each.

        Returns:
            The coefficients of each row, and its lower and upper bounds.
        """
        if columns is None:
            columns = {bucket: index for index, bucket in enumerate(members)}
        width = len(members) + len(start)
        rows: list[list[float]] = []
        row_lower: list[float] = []
        row_upper: list[float] = []
        for index in linked:
            buckets, lower, upper = self._linked[index]
            row = [0.0] * width
            offset = 0.0
            for bucket in buckets:
                row[columns[bucket]] = 1.0
                if bucket in start:
                    row[columns[bucket] + 1] = -1.0
                    offset += start[bucket]
            rows.append(row)
            row_lower.append(lower - offset)
            row_upper.append(upper - offset)
        return rows, row_lower, row_upper


def circulating_power(powers: abc.Iterable[float]) -> float:
    """Return the power that flows between buckets, charging some from others.

    Args:
        powers: The power of each bucket.

    Returns:
        The smaller of the total positive power and the magnitude of the total
            negative power, never negative.
    """
    powers = list(powers)
    return min(
        math.fsum(power for power in powers if power > 0.0),
        -math.fsum(power for power in powers if power < 0.0),
    )


def _even_out_moves(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    # pylint: disable=too-many-locals
    values: list[float],
    moved: float,
    cost: list[float],
    rows: list[list[float]],
    row_lower: list[float],
    row_upper: list[float],
    lower: list[float],
    upper: list[float],
) -> list[float]:
    """Spread the moves of a nearest point evenly over the buckets.

    Among the points that move the buckets as little in total as the given one, find
    the one whose largest move, as a share of the room in its direction, is the
    smallest.  The buckets then move in proportion to their room, unless a bucket
    can't take its share, because a budget or a total holds it back: then the others
    can move by different shares of their room.

    Args:
        values: The columns of a nearest point: two for each hinted bucket, with the
            move up and down, and one for each other bucket.
        moved: The total move of the point, the sum of its move columns.
        cost: 1 for the move columns, 0 for the others.
        rows: The rows of the program that found the point.
        row_lower: The lower bound of each row.
        row_upper: The upper bound of each row.
        lower: The lower bound of each column.
        upper: The upper bound of each column.

    Returns:
        The columns of the evened point, or the given ones if the program fails.
    """
    width = len(values) + 1
    even_rows = [[*row, 0.0] for row in rows]
    even_lower = list(row_lower)
    even_upper = list(row_upper)
    even_rows.append([*cost, 0.0])
    even_lower.append(-math.inf)
    even_upper.append(moved)
    for column, weight in enumerate(cost):
        if weight == 0.0 or upper[column] <= 0.0:
            continue
        # The move is at most the share `x[-1]` of the room.
        row = [0.0] * width
        row[column] = 1.0
        row[-1] = -upper[column]
        even_rows.append(row)
        even_lower.append(-math.inf)
        even_upper.append(0.0)
    found = minimize(
        [0.0] * len(values) + [1.0],
        even_rows,
        even_lower,
        even_upper,
        [*lower, 0.0],
        [*upper, 1.0],
    )
    return values if found is None else found[:-1]


def _fill_tiers(
    total: float,
    room: abc.Mapping[Bucket, float],
    caps: abc.Sequence[tuple[frozenset[Bucket], float]],
    tiers: abc.Sequence[abc.Set[Bucket]],
) -> dict[Bucket, float]:
    """Spread a total over buckets in proportion to their room, tier by tier.

    Args:
        total: The total to spread, not negative.
        room: The most each bucket can take.
        caps: The most each group of buckets can take together.
        tiers: The order to fill the buckets in.  Buckets in no tier come last.

    Returns:
        How much each bucket takes.
    """
    shares = {bucket: 0.0 for bucket in room}
    tiered = [set(tier) & room.keys() for tier in tiers]
    tiered.append(room.keys() - set().union(*tiered))
    rest = total
    for tier in tiered:
        if rest <= EPSILON:
            break
        left = {
            bucket: room[bucket] - shares[bucket] for bucket in sorted(tier, key=min)
        }
        step = fill(
            rest,
            left,
            [(members, cap - sum(shares[b] for b in members)) for members, cap in caps],
        )
        for bucket, share in step.items():
            shares[bucket] += share
        rest -= sum(step.values())
    return shares
