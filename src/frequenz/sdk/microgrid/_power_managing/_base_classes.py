# License: MIT
# Copyright © 2023 Frequenz Energy-as-a-Service GmbH

"""Base classes for the power manager."""

from __future__ import annotations

import abc
import dataclasses
import enum
import typing

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from ... import timeseries
from . import _bounds

if typing.TYPE_CHECKING:
    from ...timeseries._base_types import SystemBounds


@dataclasses.dataclass(frozen=True, kw_only=True)
class ReportRequest:
    """A request to start a reporting stream."""

    source_id: str
    """The source ID of the actor sending the request."""

    component_ids: frozenset[ComponentId]
    """The component IDs to report on."""

    priority: int
    """The priority of the actor ."""

    def get_channel_name(self) -> str:
        """Get the channel name for the report request.

        Returns:
            The channel name to use to identify the corresponding report channel
                from the channel registry.
        """
        return f"power_manager.report.{self.component_ids=}.{self.priority=}"


@dataclasses.dataclass(frozen=True, kw_only=True)
class _Report:
    """Current PowerManager report for a set of components."""

    target_power: Power | None
    """The currently set power for the components.

    When other pools share some of the components, this includes their power in the
    shared components.
    """

    allocated_power: Power | None = None
    """The total power set for the pool's proposals with the actor's priority.

    It is the part of the target power that the actor's own proposal gets, unless other
    actors propose for the same pool with the same priority: then it is the total for
    all of them.  With `SHIFTING_MATRYOSHKA`, it is the power before the target powers
    are moved out of exclusion bounds.

    It differs from the proposed power when the bounds change it, or when other
    proposals, of its own pool or of pools that share components, set the power of some
    of its components.  With `MATRYOSHKA`, a lower priority actor that proposes a power
    for the same pool overrides it, so it is 0 W.

    It is `None` when none of these proposals has a power, or when none of them is used:
    for example before all its components have bounds, or when the bounds of higher
    priority actors can't be kept together; see the microgrid module documentation.
    While its proposal waits for the bounds of components that a new pool split off, it
    keeps its last value.  It is always `None` with the default power manager, as only
    the power manager for pools that share components sets it.
    """

    _inclusion_bounds: timeseries.Bounds[Power] | None
    """The available inclusion bounds for the components, for the actor's priority.

    These bounds are adjusted to any restrictions placed by actors with higher
    priorities.
    """

    _exclusion_bounds: timeseries.Bounds[Power] | None
    """The exclusion bounds for the components.

    The power manager doesn't manage exclusion bounds, so these are aggregations of
    values reported by the microgrid API.

    These bounds are adjusted to any restrictions placed by actors with higher
    priorities.
    """

    @property
    def bounds(self) -> timeseries.Bounds[Power] | None:
        """The bounds for the components.

        These bounds are adjusted to any restrictions placed by actors with higher
        priorities.

        There might be exclusion zones within these bounds. If necessary, the
        `adjust_to_bounds` method may be used to check if a desired power value fits the
        bounds, or to get the closest possible power values that do fit the bounds.
        """
        return self._inclusion_bounds

    def adjust_to_bounds(self, power: Power) -> tuple[Power | None, Power | None]:
        """Adjust a power value to the bounds.

        This method can be used to adjust a desired power value to the power bounds
        available to the actor.

        If the given power value falls within the usable bounds, it will be returned
        unchanged.

        If it falls outside the usable bounds, the closest possible value on the
        corresponding side will be returned.  For example, if the given power is lower
        than the lowest usable power, only the lowest usable power will be returned, and
        similarly for the highest usable power.

        If the given power falls within an exclusion zone that's contained within the
        usable bounds, the closest possible power values on both sides will be returned.

        !!! note
            It is completely optional to use this method to adjust power values before
            proposing them, because the PowerManager will do this automatically.  This
            method is provided for convenience, and for granular control when there are
            two possible power values, both of which fall within the available bounds.

        Args:
            power: The power value to adjust.

        Returns:
            A tuple of the closest power values to the desired power that fall within
                the available bounds for the actor.
        """
        if self._inclusion_bounds is None:
            return None, None

        return _bounds.clamp_to_bounds(
            power,
            self._inclusion_bounds.lower,
            self._inclusion_bounds.upper,
            self._exclusion_bounds,
        )


@dataclasses.dataclass(frozen=True, kw_only=True)
class Proposal:
    """A proposal for a set of components to be charged or discharged."""

    source_id: str
    """The source ID of the actor sending the request."""

    preferred_power: Power | None
    """The preferred power to be distributed to the components.

    If `None`, the preferred power of higher priority actors will get precedence.
    """

    bounds: timeseries.Bounds[Power | None]
    """The power bounds for the proposal.

    These bounds will apply to actors with a lower priority, and can be overridden by
    bounds from actors with a higher priority.  If None, the power bounds will be set to
    the maximum power of the components in the pool.  This is currently an experimental
    feature.
    """

    component_ids: frozenset[ComponentId]
    """The component IDs to distribute the power to."""

    priority: int
    """The priority of the actor sending the proposal."""

    creation_time: float
    """The loop time when the proposal is created.

    This is used by the power manager to determine the age of the proposal.
    """

    def __lt__(self, other: Proposal) -> bool:
        """Compare two proposals by their priority.

        When they have the same priority, compare them by their source ID.

        Args:
            other: The other proposal to compare to.

        Returns:
            Whether this proposal has a higher priority than the other proposal.
        """
        return (self.priority < other.priority) or (
            self.priority == other.priority and self.source_id < other.source_id
        )

    def __eq__(self, other: object) -> bool:
        """Check if two proposals are equal.

        Equality is determined by the priority and source ID of the proposals, so
        two proposals are equal if they have the same priority and source ID, even
        if they have different power values or creation times.

        This is so that there is only one active proposal for each actor in the bucket,
        and older proposals are replaced by newer ones.

        Args:
            other: The other proposal to compare to.

        Returns:
            Whether the two proposals are equal.
        """
        if not isinstance(other, Proposal):
            return NotImplemented

        return self.priority == other.priority and self.source_id == other.source_id

    def __hash__(self) -> int:
        """Get the hash of the proposal.

        Returns:
            The hash of the proposal.
        """
        return hash((self.priority, self.source_id))


class DefaultPower(enum.Enum):
    """The default power for a component category."""

    ZERO = "zero"
    """The default power is 0 W."""

    MIN = "min"
    """The default power is the minimum power of the component."""

    MAX = "max"
    """The default power is the maximum power of the component."""

    def for_bounds(self, lower: Power, upper: Power) -> Power:
        """Get the default power for the given bounds.

        Args:
            lower: The lower bound.
            upper: The upper bound.

        Returns:
            The lower bound for `MIN` and the upper bound for `MAX`.  For `ZERO`,
                0 W, even when 0 W is outside the bounds, because components always
                accept 0 W.
        """
        match self:
            case DefaultPower.ZERO:
                return Power.zero()
            case DefaultPower.MIN:
                return lower
            case DefaultPower.MAX:
                return upper
            case other:
                typing.assert_never(other)


class PowerManagerAlgorithm(enum.Enum):
    """The available algorithms for the power manager."""

    MATRYOSHKA = "matryoshka"
    SHIFTING_MATRYOSHKA = "shifting_matryoshka"


class BaseAlgorithm(abc.ABC):
    """The base class for algorithms."""

    @abc.abstractmethod
    def calculate_target_power(
        self,
        component_ids: frozenset[ComponentId],
        proposal: Proposal | None,
        system_bounds: SystemBounds,
    ) -> Power | None:
        """Calculate and return the target power for the given components.

        Args:
            component_ids: The component IDs to calculate the target power for.
            proposal: If given, the proposal to added to the bucket, before the target
                power is calculated.
            system_bounds: The system bounds for the components in the proposal.

        Returns:
            The new target power for the components, or `None` if the target power
                couldn't be calculated.
        """

    # The arguments for this method are tightly coupled to the `Matryoshka` algorithm.
    # It can be loosened up when more algorithms are added.
    @abc.abstractmethod
    def get_status(
        self,
        component_ids: frozenset[ComponentId],
        priority: int,
        system_bounds: SystemBounds,
    ) -> _Report:
        """Get the bounds for a set of components, for the given priority.

        Args:
            component_ids: The IDs of the components to get the bounds for.
            priority: The priority of the actor for which the bounds are requested.
            system_bounds: The system bounds for the components.

        Returns:
            The bounds for the components.
        """

    @abc.abstractmethod
    def drop_old_proposals(self, loop_time: float) -> None:
        """Drop old proposals.

        This method is called periodically by the power manager.

        Args:
            loop_time: The current loop time.
        """
