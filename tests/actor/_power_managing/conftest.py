# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Run the single-pool algorithm tests against both power managers."""

from collections import abc
from datetime import timedelta

import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from frequenz.sdk.microgrid._power_managing import Proposal
from frequenz.sdk.microgrid._power_managing._base_classes import (
    BaseAlgorithm,
    DefaultPower,
    _Report,
)
from frequenz.sdk.microgrid._power_managing._overlapping._bucket_algorithm import (
    BucketAlgorithm,
)
from frequenz.sdk.timeseries._base_types import SystemBounds


class BucketAdapter(BaseAlgorithm):
    """Gives a `BucketAlgorithm` the interface of the single-pool algorithms."""

    def __init__(
        self,
        algorithm_type: type[BucketAlgorithm],
        *,
        max_proposal_age: timedelta,
        default_power: DefaultPower,
    ) -> None:
        """Create the adapter and its algorithm.

        Args:
            algorithm_type: The type of the algorithm to adapt.
            max_proposal_age: How long a proposal is kept without being updated.
            default_power: The default power of the components.
        """
        self.algorithm = algorithm_type(max_proposal_age, default_power)

    def _add_pool(
        self, component_ids: frozenset[ComponentId], system_bounds: SystemBounds
    ) -> None:
        """Add a pool, giving each of its buckets the system bounds."""
        self.algorithm.add_pool(component_ids)
        for bucket in self.algorithm.buckets:
            self.algorithm.update_bounds(bucket, system_bounds)

    def calculate_target_power(
        self,
        component_ids: frozenset[ComponentId],
        proposal: Proposal | None,
        system_bounds: SystemBounds,
    ) -> Power | None:
        """Return the total target of the pool's buckets, or `None` if none is sent."""
        self._add_pool(component_ids, system_bounds)
        if proposal is not None:
            self.algorithm.update_proposal(proposal)
        targets = self.algorithm.calculate_targets()
        sent = [
            targets[bucket]
            for bucket in self.algorithm.buckets_of(component_ids)
            if bucket in targets
        ]
        return sum(sent, Power.zero()) if sent else None

    def get_status(
        self,
        component_ids: frozenset[ComponentId],
        priority: int,
        system_bounds: SystemBounds,
    ) -> _Report:
        """Return the status of the pool."""
        self._add_pool(component_ids, system_bounds)
        return self.algorithm.get_status(component_ids, priority)

    def drop_old_proposals(self, loop_time: float) -> None:
        """Drop old proposals."""
        self.algorithm.drop_old_proposals(loop_time)


@pytest.fixture
def power_manager(
    request: pytest.FixtureRequest,
    allow_overlapping_pools: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> abc.Iterator[None]:
    """Make a test module's `StatefulTester` test each power manager's algorithm.

    `StatefulTester` creates its algorithm with `new_algorithm`.  It names the
    algorithm of the power manager for pools that share components in
    `overlapping_algorithm`.

    Args:
        request: The fixture request, with the test module.
        allow_overlapping_pools: Whether to test the power manager for pools that share
            components.
        monkeypatch: Used to replace `new_algorithm`.

    Yields:
        Nothing.
    """
    if not allow_overlapping_pools:
        yield
        return
    tester = request.module.StatefulTester
    adapters: list[BucketAdapter] = []

    def new_adapter(
        max_proposal_age: timedelta, default_power: DefaultPower
    ) -> BucketAdapter:
        adapter = BucketAdapter(
            tester.overlapping_algorithm,
            max_proposal_age=max_proposal_age,
            default_power=default_power,
        )
        adapters.append(adapter)
        return adapter

    monkeypatch.setattr(tester, "new_algorithm", staticmethod(new_adapter))
    yield
    assert adapters, "The test didn't use the power manager's algorithm."
