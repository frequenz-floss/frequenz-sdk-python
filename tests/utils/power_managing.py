# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Utilities to build the inputs of the power manager algorithms."""

import asyncio
from datetime import datetime, timezone

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from frequenz.sdk import timeseries
from frequenz.sdk.microgrid._power_managing import Proposal
from frequenz.sdk.timeseries._base_types import SystemBounds


def system_bounds(
    lower: float, upper: float, exclusion: tuple[float, float] | None = (0.0, 0.0)
) -> SystemBounds:
    """Return system bounds with the current time.

    Args:
        lower: The lower inclusion bound, in watts.
        upper: The upper inclusion bound, in watts.
        exclusion: The exclusion bounds in watts, or `None` to have none.

    Returns:
        The system bounds.
    """
    return SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            Power.from_watts(lower), Power.from_watts(upper)
        ),
        exclusion_bounds=(
            None
            if exclusion is None
            else timeseries.Bounds(
                Power.from_watts(exclusion[0]), Power.from_watts(exclusion[1])
            )
        ),
    )


def no_system_bounds() -> SystemBounds:
    """Return the system bounds of components that are all not usable."""
    return SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=None,
        exclusion_bounds=None,
    )


def proposal(  # pylint: disable=too-many-arguments
    component_ids: frozenset[ComponentId],
    priority: int,
    power: float | None,
    bounds: tuple[float | None, float | None] = (None, None),
    *,
    source_id: str | None = None,
    creation_time: float | None = None,
) -> Proposal:
    """Return a proposal.

    Args:
        component_ids: The component IDs of the pool.
        priority: The priority of the proposal.
        power: The preferred power in watts.
        bounds: The lower and upper bounds in watts.
        source_id: The source ID.  By default, it names the priority.
        creation_time: The loop time of the proposal.  By default, it is the current
            one.

    Returns:
        The proposal.
    """
    return Proposal(
        component_ids=component_ids,
        source_id=f"actor-{priority}" if source_id is None else source_id,
        preferred_power=None if power is None else Power.from_watts(power),
        bounds=timeseries.Bounds(
            None if bounds[0] is None else Power.from_watts(bounds[0]),
            None if bounds[1] is None else Power.from_watts(bounds[1]),
        ),
        priority=priority,
        creation_time=(
            asyncio.get_event_loop().time() if creation_time is None else creation_time
        ),
    )
