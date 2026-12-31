# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""The shifting matryoshka algorithm, for pools that share components.

The powers of the proposals add up.  They are placed from the highest priority down, and
each proposal gets the power closest to its own that is possible while the proposals
above it keep theirs.  How a power is split over the buckets of its pool stays open
until all proposals are placed.  So a proposal can move the power of those above it to
other buckets, but not change how much they get.

The proposals down to any priority must keep these limits without counting on the ones
below them:

- The power of each bucket is within the bucket's bounds.  Without bounds, it is the
  power measured on the bucket.
- For a proposal with bounds, its power and those below it add up to a total within
  these bounds, in the buckets of its pool.

A proposal has power against its own direction only as far as the limits need it.  In
the end, the most even split is used, and powers inside exclusion bounds are moved out.
"""

from __future__ import annotations

import dataclasses
import logging
import math
from collections import abc
from datetime import timedelta

from frequenz.quantities import Power
from typing_extensions import override

from ....timeseries._base_types import Bounds
from .._base_classes import DefaultPower, Proposal
from .._shifting_matryoshka import _get_nearest_possible_power
from ._bucket_algorithm import (
    BucketAlgorithm,
    _AllocatedPowers,
    _Allocation,
    _LinkedPools,
    bounds_name,
    bounds_range,
)
from ._buckets import Bucket
from ._program import (
    EPSILON,
    Goal,
    Program,
    Rank,
    SolverError,
    Variable,
    allowed_ranges,
    nearest_in_ranges,
)

_logger = logging.getLogger(__name__)


@dataclasses.dataclass
class _PlacedProposal:
    """A proposal that is used, and the power it gets."""

    buckets: tuple[Bucket, ...]
    """The buckets of its pool."""

    proposal: Proposal
    """The proposal."""

    room: tuple[float, float]
    """The range that the proposals above leave for its power, within its own bounds."""

    limit: tuple[float, float] | None = None
    """The limits on the total of its power and all below it, if it has bounds."""

    power: float | None = None
    """The power it gets, if it has one."""

    opposing: float = 0.0
    """How much of its power has to go in the other direction.

    For a proposal to charge, it is the total of its parts that discharge.
    """


class _Split:
    """The ways to split the powers of some proposals over their buckets."""

    def __init__(  # pylint: disable=too-many-locals
        self,
        ranges: abc.Mapping[Bucket, tuple[float, float]],
        powers_without_proposals: abc.Mapping[Bucket, float],
        placed: list[_PlacedProposal],
        open_buckets: tuple[Bucket, ...] | None = None,
        measured: abc.Mapping[Bucket, float] | None = None,
    ) -> None:
        """Set up the program that splits the powers over the buckets.

        Args:
            ranges: The bounds of each bucket.
            powers_without_proposals: The power that each bucket has if no proposal sets
                one.
            placed: The proposals placed so far, from the highest priority down.
            open_buckets: The buckets of one below them, whose power is still open.
            measured: The power of buckets that can't be controlled.  When given, the
                limits of proposals without a power allow at least the total of these.
        """
        self.program = Program()
        self._parts: dict[int, dict[Bucket, Variable]] = {}
        """The part of each proposal's power in each of its buckets, by the index of the
        proposal."""

        rest = dict(powers_without_proposals)
        pools: list[tuple[int, tuple[Bucket, ...], float | None, float]] = [
            (index, item.buckets, item.power, item.opposing)
            for index, item in enumerate(placed)
            if item.power is not None
        ]
        if open_buckets is not None:
            pools.append((len(placed), open_buckets, None, 0.0))
        for index, buckets, power, opposing in pools:
            self._parts[index] = {b: self.program.add_power() for b in buckets}
            for bucket in buckets:
                rest.pop(bucket, None)
                self.program.limit(self.parts_in([bucket]), *ranges[bucket])
            for above, other in enumerate(placed[: index + 1]):
                if other.limit is None or set(other.buckets).isdisjoint(buckets):
                    continue
                others = math.fsum(rest.get(bucket, 0.0) for bucket in other.buckets)
                lower, upper = other.limit
                if measured and other.power is None:
                    fixed = math.fsum(measured.get(b, 0.0) for b in other.buckets)
                    lower, upper = min(lower, fixed), max(upper, fixed)
                self.program.limit(
                    self.parts_in(other.buckets, above),
                    lower - others,
                    upper - others,
                    goal=Goal(
                        bounds_name(other.proposal),
                        (
                            Rank.MOST_IMPORTANT
                            if other.proposal.priority == placed[0].proposal.priority
                            else Rank.NORMAL
                        ),
                    ),
                )
            if power is not None:
                parts = self._parts[index].values()
                self.program.limit(parts, power, power, goal=Goal())
                for positive in _directions_against(power):
                    self.program.limit_in_direction(parts, positive, opposing)

        self.open_parts = self._parts[len(placed)].values() if open_buckets else ()
        """The parts of the power that is still open."""

    def parts_in(self, buckets: abc.Iterable[Bucket], first: int = 0) -> list[Variable]:
        """Return the parts of the powers in some buckets, from proposal `first` on."""
        return [
            parts[bucket]
            for bucket in buckets
            for index, parts in self._parts.items()
            if index >= first and bucket in parts
        ]


class OverlappingShiftingMatryoshka(BucketAlgorithm):
    """The shifting matryoshka algorithm, for pools that share components.

    When there are multiple actors trying to control the same set of components, this
    algorithm will reconcile the different proposals and calculate the target power.

    Details about the algorithm can be found in the [microgrid module documentation](https://frequenz-floss.github.io/frequenz-sdk-python/v1.0-dev/user-guide/microgrid-concepts/#frequenz.sdk.microgrid--setting-power).
    """  # noqa: E501 (line too long)

    def __init__(
        self, max_proposal_age: timedelta, default_power: DefaultPower
    ) -> None:
        """Create a new instance of the algorithm.

        Args:
            max_proposal_age: How long a proposal is kept without being updated.
            default_power: The default power of the components, which must be 0 W.
        """
        assert default_power is DefaultPower.ZERO, "Other default powers don't work."
        super().__init__(max_proposal_age, default_power)

    @override
    def _allocate_linked_pools(self, linked_pools: _LinkedPools) -> _Allocation:
        """Find the target powers for linked pools, and how much each proposal gets."""
        placed = self._placed_in(linked_pools)
        warnings = [
            f"The proposal of {proposal.source_id} for component IDs "
            f"{sorted(proposal.component_ids)} is not used, because "
            + (
                "its lower bound is above its upper bound."
                if lower > upper
                else "the bounds of the proposals above it leave no power for it."
            )
            for proposal in linked_pools.proposals
            for lower, upper in [bounds_range(proposal)]
            if all(item.proposal is not proposal for item in placed)
        ]
        if len(linked_pools.buckets) == 1:
            (bucket,) = linked_pools.buckets
            targets = {bucket: self._single_target(bucket, placed)}
        else:
            powers, missed = self._split_evenly(
                [*placed, *self._make_up_for_measured(placed)], linked_pools.buckets
            )
            targets = {b: Power.from_watts(power) for b, power in powers.items()}
            warnings += missed
        allocated: _AllocatedPowers = {}
        for item in placed:
            if item.power is not None:
                allocated.setdefault(item.proposal.component_ids, {})[item.proposal] = (
                    Power.from_watts(item.power)
                )
        set_powers = {b: power for b, power in targets.items() if self._is_usable(b)}
        if any(self._target_power.get(b) != power for b, power in set_powers.items()):
            _log_allocations(placed, set_powers, targets)
        return _Allocation(
            targets=targets, allocated_powers=allocated, warnings=warnings
        )

    @override
    def _available_bounds(
        self, buckets: tuple[Bucket, ...], priority: int
    ) -> Bounds[Power] | None:
        """Return the bounds available to an actor for a pool's buckets.

        They reach from the lowest to the highest power that a proposal with this
        priority can get, while the higher priorities keep theirs.
        """
        if not any(map(self._is_usable, buckets)):
            return Bounds(Power.zero(), Power.zero())
        above = [
            item
            for linked_pools in self._linked_pools_of(buckets)
            for item in self._placed_in(linked_pools)
            if item.proposal.priority > priority
        ]
        room, _ = self._room(above, buckets)
        return None if room is None else Bounds(*map(Power.from_watts, room))

    def _placed_in(self, linked_pools: _LinkedPools) -> list[_PlacedProposal]:
        """Return the placed proposals of linked pools, and place them first if needed.

        Args:
            linked_pools: The linked pools.

        Returns:
            The proposals that are used, from the highest priority down.

        Raises:
            SolverError: If there is no answer, or was none since the last calculation.
        """
        if linked_pools.error:
            raise SolverError(linked_pools.error)
        if linked_pools.placed is None:
            try:
                linked_pools.placed = self._place_proposals(linked_pools.proposals)
            except SolverError as error:
                linked_pools.error = str(error)
                raise
        return linked_pools.placed

    def _place_proposals(self, proposals: list[Proposal]) -> list[_PlacedProposal]:
        """Place the powers of some proposals, one after the other."""
        placed: list[_PlacedProposal] = []
        for proposal in proposals:
            buckets = self.buckets_of(proposal.component_ids)
            room, split = self._room(
                placed, buckets, without_power=proposal.preferred_power is None
            )
            lower, upper = bounds_range(proposal)
            # When the limits above leave no powers, there's no room for it.
            if room is None or upper < lower:
                continue
            item = _PlacedProposal(
                buckets,
                proposal,
                (max(room[0], min(room[1], lower)), min(room[1], max(room[0], upper))),
            )
            if lower > -math.inf or upper < math.inf:
                # Bounds that the limits above rule out move to the nearest power.
                item.limit = min(lower, room[1]), max(upper, room[0])
            if proposal.preferred_power is not None:
                _place_power(item, proposal.preferred_power.as_watts(), split)
            placed.append(item)
        return placed

    def _make_up_for_measured(
        self, placed: list[_PlacedProposal]
    ) -> list[_PlacedProposal]:
        """Return the power that keeps limits next to buckets that can't be controlled.

        Buckets whose proposals have no power stay at 0 W.  When components that are not
        usable keep running in the same pool, that can break its limits.  Then the usable
        buckets get as much power as it takes to keep these.

        Args:
            placed: The proposals that are used.

        Returns:
            The power, below all proposals, or an empty list if none is needed.
        """
        measured = self._powers_of_unusable(b for item in placed for b in item.buckets)

        def excess(item: _PlacedProposal, total: float) -> float:
            """Return how far a total is outside the limits of a proposal."""
            lower, upper = item.limit or (total, total)
            return max(lower - total, total - upper, 0.0)

        # The limits that the measured power breaks more than 0 W would.  In the pool of
        # a power above, the measured power is already a part of that power.
        broken: list[_PlacedProposal] = []
        above: set[Bucket] = set()
        for item in placed:
            if item.power is not None:
                above.update(item.buckets)
                continue
            total = math.fsum(measured.get(b, 0.0) for b in {*item.buckets} - above)
            if excess(item, total) > excess(item, 0.0) + EPSILON:
                broken.append(item)
        if not broken:
            return []
        # The powers are found together, because what one pool needs can break the
        # limits of another one.
        buckets = tuple(
            sorted(
                {b for item in placed if item.power is None for b in item.buckets}
                - measured.keys(),
                key=min,
            )
        )
        used = {bucket for item in placed for bucket in item.buckets}
        ranges = {bucket: self._inclusion_range(bucket) for bucket in used}
        split = _Split(ranges, self._powers_without_proposals(ranges), placed, buckets)
        least = split.program.total_with_least_power(split.open_parts)
        if least is None:
            split.program.relax_goals()
            least = split.program.total_with_least_power(split.open_parts)
        if not buckets or least is None:
            return []
        item = _PlacedProposal(buckets, broken[0].proposal, (least, least))
        _place_power(item, least, split)
        return [item] if least or item.opposing > EPSILON else []

    def _powers_of_unusable(self, buckets: abc.Iterable[Bucket]) -> dict[Bucket, float]:
        """Return the measured power of those buckets that can't be controlled."""
        return {
            bucket: self._inclusion_range(bucket)[0]
            for bucket in buckets
            if not self._is_usable(bucket)
        }

    def _room(
        self,
        placed: list[_PlacedProposal],
        buckets: tuple[Bucket, ...],
        *,
        without_power: bool = False,
    ) -> tuple[tuple[float, float] | None, _Split | None]:
        """Return the range that the powers placed so far leave for the next one.

        Args:
            placed: The proposals placed so far.
            buckets: The buckets for the power.
            without_power: Whether the next one has only bounds.  Then other buckets
                can keep the limits above that a measured power breaks.

        Returns:
            The range, or `None` if the limits leave no powers, and the ways to split
                the powers, or `None` if they are all for the same single bucket.
        """
        if len(buckets) == 1 and all(item.buckets == buckets for item in placed):
            if not placed:
                return self._inclusion_range(buckets[0]), None
            lower, upper = placed[-1].room
            power = placed[-1].power or 0.0
            return (lower - power, upper - power), None
        used = {bucket for item in placed for bucket in item.buckets} | set(buckets)
        ranges = {bucket: self._inclusion_range(bucket) for bucket in used}
        rest = self._powers_without_proposals(ranges)
        measured = self._powers_of_unusable(ranges)
        if not any(measured.values()) or not without_power:
            split = _Split(ranges, rest, placed, buckets)
            room = split.program.range(split.open_parts)
            if room is not None or not any(measured.values()):
                return room, split
        # The measured power can break a limit above.  `_make_up_for_measured()` keeps it
        # in the end, also with other buckets.
        split = _Split(ranges, rest, placed, buckets, measured)
        return split.program.range(split.open_parts), split

    def _split_evenly(
        self, placed: list[_PlacedProposal], buckets: abc.Set[Bucket]
    ) -> tuple[dict[Bucket, float], list[str]]:
        """Split the powers of linked pools as evenly as possible.

        Args:
            placed: The proposals, with the powers they get.
            buckets: The buckets of the pools.

        Returns:
            The power of each bucket, and a warning for each of the bounds that
                exclusion bounds break.
        """
        ranges = {b: self._inclusion_range(b) for b in sorted(buckets, key=min)}
        split = _Split(ranges, self._powers_without_proposals(ranges), placed)
        powers = {b: split.program.add_power(*ranges[b]) for b in ranges}
        for bucket, power in powers.items():
            if parts := split.parts_in([bucket]):
                split.program.limit([power], 0.0, 0.0, minus=parts)
        values, missed = self._final_powers(split.program, powers)
        return {bucket: values[power] for bucket, power in powers.items()}, missed

    def _powers_without_proposals(
        self, buckets: abc.Iterable[Bucket]
    ) -> dict[Bucket, float]:
        """Return the power that each bucket has if no proposal sets one."""
        return {
            bucket: nearest_in_ranges(
                0.0,
                allowed_ranges(
                    self._inclusion_range(bucket), self._exclusion_range(bucket)
                ),
            )
            for bucket in buckets
        }

    def _single_target(self, bucket: Bucket, placed: list[_PlacedProposal]) -> Power:
        """Return the target of a bucket that is linked to no others.

        As with the default power manager, the first proposal with a power other than
        0 W limits where the exclusion bounds can move the target power.
        """
        lower, upper = next(
            (
                item.room
                for item in placed
                if item.proposal.preferred_power not in (None, Power.zero())
            ),
            self._inclusion_range(bucket),
        )
        total = 0.0
        for item in placed:
            total += item.power or 0.0
        return _get_nearest_possible_power(
            Power.from_watts(total),
            Power.from_watts(lower),
            Power.from_watts(upper),
            self._bounds[bucket].exclusion_bounds,
        )


def _place_power(item: _PlacedProposal, power: float, split: _Split | None) -> None:
    """Set the power closest to the given one that there is room for.

    Args:
        item: What to set the power of.
        power: The power.
        split: The ways to split it, with the powers above it, if there are several.
    """
    item.power = min(max(power, item.room[0]), item.room[1])
    if split is None or len(item.buckets) == 1:
        return
    split.program.limit(split.open_parts, item.power, item.power)
    item.opposing = max(
        split.program.least_in_direction(split.open_parts, positive) or 0.0
        for positive in _directions_against(item.power)
    )


def _directions_against(power: float) -> list[bool]:
    """Return the directions other than that of a power: `True` stands for positive.

    For 0 W, these are both.
    """
    return [
        positive for positive in (True, False) if not power or positive != (power > 0)
    ]


def _log_allocations(
    placed: list[_PlacedProposal],
    set_powers: dict[Bucket, Power],
    targets: dict[Bucket, Power],
) -> None:
    """Log the power of each proposal for linked pools, and the targets.

    Nothing is logged if no proposal has a power and all buckets are usable.

    Args:
        placed: The proposals that are used.
        set_powers: The target power of each bucket with usable components.
        targets: The same, with the power measured on each of the other buckets.
    """
    measured = {b: power for b, power in targets.items() if b not in set_powers}
    powers = [
        f"{item.proposal.source_id!r} for {sorted(item.proposal.component_ids)}: "
        f"{Power.from_watts(item.power)}"
        for item in placed
        if item.power is not None
    ]
    if powers or measured:
        _logger.info(
            "PowerManager allocations: {%s}, target powers: {%s}%s",
            ", ".join(powers),
            ", ".join(f"{sorted(b)}: {power}" for b, power in set_powers.items()),
            "".join(
                f", {sorted(b)} is not usable and measured at {power}"
                for b, power in measured.items()
            ),
        )
