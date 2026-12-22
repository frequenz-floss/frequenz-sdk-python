# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""A harness for the tests of the algorithms for pools that share components."""

from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from frequenz.sdk.microgrid._power_managing._overlapping._bucket_algorithm import (
    BucketAlgorithm,
)
from frequenz.sdk.microgrid._power_managing._overlapping._buckets import Bucket

from ....utils.power_managing import proposal, system_bounds

A = ComponentId(1)
B = ComponentId(2)
C = ComponentId(3)
D = ComponentId(4)


def ids(*component_ids: ComponentId) -> frozenset[ComponentId]:
    """Return the set of some component IDs."""
    return frozenset(component_ids)


class Harness:
    """Drives an algorithm with pools of components that each have their own bounds."""

    def __init__(
        self,
        algorithm: BucketAlgorithm,
        bounds: dict[ComponentId, tuple[float, float]],
        pools: list[frozenset[ComponentId]],
        exclusion: tuple[float, float] = (0.0, 0.0),
    ) -> None:
        """Create a harness, with the pools and the bounds of each component."""
        self.algorithm = algorithm
        for pool in pools:
            algorithm.add_pool(pool)
        for bucket in algorithm.buckets:
            algorithm.update_bounds(
                bucket,
                system_bounds(
                    sum(bounds[cid][0] for cid in bucket),
                    sum(bounds[cid][1] for cid in bucket),
                    (len(bucket) * exclusion[0], len(bucket) * exclusion[1]),
                ),
            )
        self.targets: dict[Bucket, Power] = {}

    def propose(  # pylint: disable=too-many-arguments
        self,
        pool: frozenset[ComponentId],
        priority: int,
        power: float | None,
        bounds: tuple[float | None, float | None] = (None, None),
        creation_time: float | None = None,
    ) -> dict[Bucket, Power]:
        """Send a proposal and return the targets of the buckets sent."""
        self.algorithm.update_proposal(
            proposal(pool, priority, power, bounds, creation_time=creation_time)
        )
        return self.calculate()

    def calculate(self) -> dict[Bucket, Power]:
        """Recalculate the targets and return the ones sent."""
        sent = self.algorithm.calculate_targets()
        self.targets.update(sent)
        return sent

    def target(self, *component_ids: ComponentId) -> float:
        """Return the last target of the bucket with these components, in watts."""
        return self.targets[ids(*component_ids)].as_watts()

    def allocated(self, pool: frozenset[ComponentId], priority: int) -> float:
        """Return the power allocated to a pool at a priority, in watts."""
        power = self.algorithm.get_status(pool, priority).allocated_power
        assert power is not None
        return power.as_watts()

    def bounds(
        self, pool: frozenset[ComponentId], priority: int
    ) -> tuple[float, float]:
        """Return the bounds reported to a pool at a priority, in watts."""
        bounds = self.algorithm.get_status(pool, priority).bounds
        assert bounds is not None
        return (bounds.lower.as_watts(), bounds.upper.as_watts())


def broken_bounds_warning(priority: int, *component_ids: ComponentId) -> str:
    """Return the warning about the broken bounds of a proposal for some components."""
    return (
        f"OverlappingPowerManagingActor: The bounds of actor-{priority} for component "
        f"IDs {sorted(component_ids)} can't be kept outside the exclusion bounds of the "
        "components."
    )
