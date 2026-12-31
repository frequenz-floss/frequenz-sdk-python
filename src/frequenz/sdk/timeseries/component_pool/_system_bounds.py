# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Aggregate the system bounds of a pool of components."""

from collections import abc
from datetime import datetime
from typing import Protocol

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from .._base_types import Bounds, SystemBounds, no_system_bounds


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
    latest_data: abc.Mapping[ComponentId, ComponentBoundsData],
    usable_ids: abc.Set[ComponentId],
    unreachable_power: Power | None,
) -> SystemBounds:
    """Sum usable components' bounds; add unreachable power to the inclusion bounds.

    The unreachable power is the power measured on the components that aren't usable.
    They can still produce or consume power, for example at their last command, and the
    power distributor subtracts their measured power from the target power, so the
    inclusion bounds must include it.

    Args:
        latest_data: The latest data of the components, usable or not.
        usable_ids: The components whose bounds are added up.
        unreachable_power: The power measured on the components that aren't
            usable.  `None` counts as zero.  It means that the power isn't known, or
            that every component is usable.

    Returns:
        The system bounds.  If no usable component has data, the inclusion and
            exclusion bounds are `None`.
    """
    usable_data = [data for cid, data in latest_data.items() if cid in usable_ids]
    if not usable_data:
        return no_system_bounds()
    shift = unreachable_power if unreachable_power is not None else Power.zero()

    def total(bound: abc.Callable[[ComponentBoundsData], float]) -> Power:
        return Power.from_watts(sum(bound(data) for data in usable_data))

    return SystemBounds(
        timestamp=max(data.timestamp for data in usable_data),
        inclusion_bounds=Bounds(
            lower=total(lambda data: data.active_power_inclusion_lower_bound) + shift,
            upper=total(lambda data: data.active_power_inclusion_upper_bound) + shift,
        ),
        exclusion_bounds=Bounds(
            lower=total(lambda data: data.active_power_exclusion_lower_bound),
            upper=total(lambda data: data.active_power_exclusion_upper_bound),
        ),
    )
