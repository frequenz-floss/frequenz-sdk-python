# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""A power manager for pools that share components.

It splits the components of all pools into buckets of components that belong to the
same pools, and calculates a target power for each bucket.
"""

from ._power_managing_actor import OverlappingPowerManagingActor

__all__ = ["OverlappingPowerManagingActor"]
