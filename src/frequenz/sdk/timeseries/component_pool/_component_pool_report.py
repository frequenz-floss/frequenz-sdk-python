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
        shared ones.  It also includes the power measured on components that can't be
        controlled, unless none of the pool's components can be.
        """

    @property
    def allocated_power(self) -> Power | None:
        """The part of the target power that comes from the actor's own proposal.

        It is the part before exclusion bounds are applied.  When other actors propose
        for the same pool with the same priority, it is the total for all of them.

        It can differ from the proposed power because of bounds and other proposals.

        It is `None` when there is no proposal, or when the proposal has no power or
        isn't used.  A proposal isn't used when its lower bound is above its upper
        bound, or when the bounds of several proposals above it together leave no power
        for it.

        In rare cases the power manager finds no answer.  Until there is one, each
        proposal keeps the power it had before, and one that had none doesn't count.

        When 0 W is all the proposal can get, this is 0 W.

        Only the power manager for pools that share components sets it.  It is always
        `None` with the default power manager.
        """

    @property
    def bounds(self) -> Bounds[Power] | None:
        """The usable bounds for the components.

        These bounds are adjusted to any restrictions placed by actors with higher
        priorities.
        """
