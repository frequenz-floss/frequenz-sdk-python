# License: MIT
# Copyright © 2023 Frequenz Energy-as-a-Service GmbH

"""Types for exposing battery pool reports."""

import abc
import typing

from frequenz.quantities import Power

from ...microgrid._power_distributing import (
    Error,
    OutOfBounds,
    PartialFailure,
    Result,
    Success,
)
from .._base_types import Bounds
from ..component_pool._component_pool_report import ComponentPoolReport


# This class is used to expose the generic reports from the PowerManager with specific
# documentation for the battery pool.
class BatteryPoolReport(ComponentPoolReport, typing.Protocol):
    """A status report for a battery pool."""

    @property
    def target_power(self) -> Power | None:
        """The currently set power for the batteries.

        When other pools share some of the batteries, this includes their power in the
        shared ones.
        """

    @property
    def allocated_power(self) -> Power | None:
        """The power set for all of the pool's proposals with the actor's priority.

        It is the part of the target power that the actor's own proposal gets, unless
        other actors propose for the same pool with the same priority: then it is the
        total for all of them.  With `SHIFTING_MATRYOSHKA`, it is the power before the
        target powers are moved out of exclusion bounds.

        It differs from the proposed power when the bounds change it, or when other
        proposals, of its own pool or of pools that share batteries, set the power of
        some of its batteries.  With `MATRYOSHKA`, a lower priority actor that proposes
        a power for the same pool overrides it, so it is 0 W.

        It is `None` when none of these proposals has a power, or when none of them is
        used: for example before all its batteries have bounds, or when the bounds of
        higher priority actors can't be kept together; see the microgrid module
        documentation.  While its proposal waits for the bounds of batteries that a new
        pool split off, it keeps its last value.  It is always `None` with the default
        power manager, as only the power manager for pools that share components sets
        it.
        """

    @property
    def bounds(self) -> Bounds[Power] | None:
        """The usable bounds for the batteries.

        These bounds are adjusted to any restrictions placed by actors with higher
        priorities.

        There might be exclusion zones within these bounds. If necessary, the
        [`adjust_to_bounds`][frequenz.sdk.timeseries.battery_pool.messages.BatteryPoolReport.adjust_to_bounds]
        method may be used to check if a desired power value fits the bounds, or to get
        the closest possible power values that do fit the bounds.
        """

    @abc.abstractmethod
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
            proposing them, because the battery pool will do this automatically.  This
            method is provided for convenience, and for granular control when there are
            two possible power values, both of which fall within the available bounds.

        Example:
            ```python
            from frequenz.sdk import microgrid

            power_status_rx = microgrid.new_battery_pool(
                priority=5,
            ).power_status.new_receiver()
            power_status = await power_status_rx.receive()
            desired_power = Power.from_watts(1000.0)

            match power_status.adjust_to_bounds(desired_power):
                case (power, _) if power == desired_power:
                    print("Desired power is available.")
                case (None, power) | (power, None) if power:
                    print(f"Closest available power is {power}.")
                case (lower, upper) if lower and upper:
                    print(f"Two options {lower}, {upper} to propose to battery pool.")
                case (None, None):
                    print("No available power")
            ```

        Args:
            power: The power value to adjust.

        Returns:
            A tuple of the closest power values to the desired power that fall within
                the available bounds for the actor.
        """


__all__ = [
    "BatteryPoolReport",
    "Error",
    "OutOfBounds",
    "PartialFailure",
    "Result",
    "Success",
]
