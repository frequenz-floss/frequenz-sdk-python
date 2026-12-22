# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Types for exposing component pool reports."""

import typing

from frequenz.quantities import Power

from .._base_types import Bounds


class ComponentPoolReport(typing.Protocol):
    """A status report for a component pool."""

    @property
    def target_power(self) -> Power | None:
        """The currently set power for the components.

        When other pools share some of the components, this includes their power in the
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
        proposals, of its own pool or of pools that share components, set the power of
        some of its components.  With `MATRYOSHKA`, a lower priority actor that proposes
        a power for the same pool overrides it, so it is 0 W.

        It is `None` when none of these proposals has a power, or when none of them is
        used: for example before all its components have bounds, or when the bounds of
        higher priority actors can't be kept together; see the microgrid module
        documentation.  While its proposal waits for the bounds of components that a new
        pool split off, it keeps its last value.  It is always `None` with the default
        power manager, as only the power manager for pools that share components sets
        it.
        """

    @property
    def bounds(self) -> Bounds[Power] | None:
        """The usable bounds for the components.

        These bounds are adjusted to any restrictions placed by actors with higher
        priorities.
        """
