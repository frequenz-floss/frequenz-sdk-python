# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Aggregate the system bounds of a pool of components."""

from collections import abc
from datetime import datetime, timezone
from typing import Protocol

from frequenz.quantities import Power

from .._base_types import Bounds, SystemBounds


class ComponentBoundsData(Protocol):
    """The component data needed to aggregate the system bounds."""

    @property
    def timestamp(self) -> datetime:
        """The timestamp of when the data was measured."""

    @property
    def active_power_inclusion_lower_bound(self) -> float:
        """The active power inclusion lower bound, in Watts."""

    @property
    def active_power_exclusion_lower_bound(self) -> float:
        """The active power exclusion lower bound, in Watts."""

    @property
    def active_power_exclusion_upper_bound(self) -> float:
        """The active power exclusion upper bound, in Watts."""

    @property
    def active_power_inclusion_upper_bound(self) -> float:
        """The active power inclusion upper bound, in Watts."""


def aggregate_system_bounds(
    working_data: abc.Collection[ComponentBoundsData],
    unreachable_power: Power | None,
) -> SystemBounds | None:
    """Sum the working components' bounds; shift inclusion bounds by unreachable power.

    The inclusion bounds are shifted by the power measured on the components that
    aren't working.  They can still produce or consume power, for example at their
    last command, and the power distributor subtracts their measured power from the
    target power, so the bounds must include it.

    Args:
        working_data: The latest data of the working components.
        unreachable_power: The power measured on the components that aren't
            working, or `None` if there is none.

    Returns:
        The system bounds, or `None` if there is no data from a working component.
    """
    if not working_data:
        return None
    shift = unreachable_power if unreachable_power is not None else Power.zero()

    def total(bound: abc.Callable[[ComponentBoundsData], float]) -> Power:
        return Power.from_watts(sum(bound(data) for data in working_data))

    return SystemBounds(
        timestamp=max(data.timestamp for data in working_data),
        inclusion_bounds=Bounds(
            lower=total(lambda data: data.active_power_inclusion_lower_bound) + shift,
            upper=total(lambda data: data.active_power_inclusion_upper_bound) + shift,
        ),
        exclusion_bounds=Bounds(
            lower=total(lambda data: data.active_power_exclusion_lower_bound),
            upper=total(lambda data: data.active_power_exclusion_upper_bound),
        ),
    )


def bounds_to_send(
    last: SystemBounds | None, new: SystemBounds | None
) -> SystemBounds | None:
    """Return the system bounds that a bounds tracker sends next, if any.

    Bounds are sent when they differ from the last ones sent.  When no usable component
    is left, bounds without inclusion and exclusion bounds are sent once, so that the
    last ones don't stay, unless no bounds were sent yet.

    Args:
        last: The last bounds sent, or `None` if none were sent yet.
        new: The current bounds, or `None` if no component is usable.

    Returns:
        The bounds to send, or `None` if there is nothing to send.
    """
    if new is None:
        if last is None:
            return None
        new = SystemBounds(
            timestamp=datetime.now(tz=timezone.utc),
            inclusion_bounds=None,
            exclusion_bounds=None,
        )
    if (
        last is not None
        and last.inclusion_bounds == new.inclusion_bounds
        and last.exclusion_bounds == new.exclusion_bounds
    ):
        return None
    return new
