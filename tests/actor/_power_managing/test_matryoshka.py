# License: MIT
# Copyright © 2023 Frequenz Energy-as-a-Service GmbH

"""Tests for the Matryoshka power manager algorithm."""

import asyncio
import re
from datetime import datetime, timedelta, timezone

import pytest
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.quantities import Power

from frequenz.sdk import timeseries
from frequenz.sdk.microgrid._power_managing import Proposal
from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower
from frequenz.sdk.microgrid._power_managing._matryoshka import Matryoshka
from frequenz.sdk.timeseries import _base_types


class StatefulTester:
    """A stateful tester for the Matryoshka algorithm."""

    def __init__(
        self,
        batteries: frozenset[ComponentId],
        system_bounds: _base_types.SystemBounds,
        default_power: DefaultPower = DefaultPower.ZERO,
    ) -> None:
        """Create a new instance of the stateful tester."""
        self._call_count = 0
        self._batteries = batteries
        self._system_bounds = system_bounds
        self.algorithm = Matryoshka(
            max_proposal_age=timedelta(seconds=60.0), default_power=default_power
        )

    def set_system_bounds(self, system_bounds: _base_types.SystemBounds) -> None:
        """Set the system bounds for the following calls."""
        self._system_bounds = system_bounds

    def tgt_power(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        priority: int,
        power: float | None,
        bounds: tuple[float | None, float | None],
        expected: float | None,
        creation_time: float | None = None,
        batteries: frozenset[ComponentId] | None = None,
    ) -> None:
        """Test the target power calculation."""
        self._call_count += 1
        tgt_power = self.algorithm.calculate_target_power(
            self._batteries if batteries is None else batteries,
            Proposal(
                component_ids=self._batteries if batteries is None else batteries,
                source_id=f"actor-{priority}",
                preferred_power=None if power is None else Power.from_watts(power),
                bounds=timeseries.Bounds(
                    None if bounds[0] is None else Power.from_watts(bounds[0]),
                    None if bounds[1] is None else Power.from_watts(bounds[1]),
                ),
                priority=priority,
                creation_time=(
                    creation_time
                    if creation_time is not None
                    else asyncio.get_event_loop().time()
                ),
            ),
            self._system_bounds,
        )
        assert tgt_power == (
            Power.from_watts(expected) if expected is not None else None
        )

    def bounds(
        self,
        priority: int,
        expected_power: float | None,
        expected_bounds: tuple[float, float],
    ) -> None:
        """Test the status report."""
        report = self.algorithm.get_status(
            self._batteries, priority, self._system_bounds
        )
        if expected_power is None:
            assert report.target_power is None
        else:
            assert report.target_power is not None
            assert report.target_power.as_watts() == expected_power
        # pylint: disable=protected-access
        assert report._inclusion_bounds is not None
        assert report._inclusion_bounds.lower.as_watts() == expected_bounds[0]
        assert report._inclusion_bounds.upper.as_watts() == expected_bounds[1]
        # pylint: enable=protected-access


async def test_matryoshka_no_excl() -> None:  # pylint: disable=too-many-statements
    """Tests for the power managing actor.

    With just inclusion bounds, and no exclusion bounds.
    """
    batteries = frozenset({ComponentId(2), ComponentId(5)})

    system_bounds = _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-200.0), upper=Power.from_watts(200.0)
        ),
        exclusion_bounds=timeseries.Bounds(lower=Power.zero(), upper=Power.zero()),
    )

    tester = StatefulTester(batteries, system_bounds)

    tester.tgt_power(priority=2, power=25.0, bounds=(25.0, 50.0), expected=25.0)
    tester.bounds(priority=2, expected_power=25.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=1, expected_power=25.0, expected_bounds=(25.0, 50.0))

    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=25.0)
    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=25.0)
    tester.bounds(priority=1, expected_power=25.0, expected_bounds=(25.0, 50.0))

    tester.tgt_power(priority=3, power=10.0, bounds=(10.0, 15.0), expected=15.0)
    tester.bounds(priority=3, expected_power=15.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=15.0, expected_bounds=(10.0, 15.0))
    tester.bounds(priority=1, expected_power=15.0, expected_bounds=(10.0, 15.0))

    tester.tgt_power(priority=3, power=10.0, bounds=(10.0, 22.0), expected=22.0)
    tester.bounds(priority=3, expected_power=22.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=22.0, expected_bounds=(10.0, 22.0))
    tester.bounds(priority=1, expected_power=22.0, expected_bounds=(10.0, 22.0))

    tester.tgt_power(priority=1, power=30.0, bounds=(20.0, 50.0), expected=22.0)
    tester.bounds(priority=1, expected_power=22.0, expected_bounds=(10.0, 22.0))

    tester.tgt_power(priority=3, power=10.0, bounds=(10.0, 50.0), expected=30.0)
    tester.bounds(priority=3, expected_power=30.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=30.0, expected_bounds=(10.0, 50.0))
    tester.bounds(priority=1, expected_power=30.0, expected_bounds=(25.0, 50.0))

    tester.tgt_power(priority=2, power=40.0, bounds=(40.0, None), expected=40.0)
    tester.bounds(priority=3, expected_power=40.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=40.0, expected_bounds=(10.0, 50.0))
    tester.bounds(priority=1, expected_power=40.0, expected_bounds=(40.0, 50.0))

    tester.tgt_power(priority=2, power=0.0, bounds=(None, None), expected=30.0)
    tester.bounds(priority=4, expected_power=30.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=3, expected_power=30.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=30.0, expected_bounds=(10.0, 50.0))
    tester.bounds(priority=1, expected_power=30.0, expected_bounds=(10.0, 50.0))

    tester.tgt_power(priority=4, power=-50.0, bounds=(None, -50.0), expected=-50.0)
    tester.bounds(priority=4, expected_power=-50.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=3, expected_power=-50.0, expected_bounds=(-200.0, -50.0))
    tester.bounds(priority=2, expected_power=-50.0, expected_bounds=(-200.0, -50.0))
    tester.bounds(priority=1, expected_power=-50.0, expected_bounds=(-200.0, -50.0))

    tester.tgt_power(priority=3, power=-0.0, bounds=(-200.0, 200.0), expected=-50.0)
    tester.bounds(priority=1, expected_power=-50.0, expected_bounds=(-200.0, -50.0))

    tester.tgt_power(priority=1, power=-150.0, bounds=(-200.0, -150.0), expected=-150.0)
    tester.bounds(priority=2, expected_power=-150.0, expected_bounds=(-200.0, -50.0))
    tester.bounds(priority=1, expected_power=-150.0, expected_bounds=(-200.0, -50.0))

    tester.tgt_power(priority=4, power=-180.0, bounds=(-200.0, -50.0), expected=-150.0)
    tester.bounds(priority=1, expected_power=-150.0, expected_bounds=(-200.0, -50.0))

    tester.tgt_power(priority=4, power=50.0, bounds=(50.0, None), expected=50.0)
    tester.bounds(priority=4, expected_power=50.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=3, expected_power=50.0, expected_bounds=(50.0, 200.0))
    tester.bounds(priority=2, expected_power=50.0, expected_bounds=(50.0, 200.0))
    tester.bounds(priority=1, expected_power=50.0, expected_bounds=(50.0, 200.0))

    tester.tgt_power(priority=4, power=0.0, bounds=(-200.0, 200.0), expected=-150.0)
    tester.bounds(priority=4, expected_power=-150.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=3, expected_power=-150.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=-150.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=1, expected_power=-150.0, expected_bounds=(-200.0, 200.0))

    tester.tgt_power(priority=3, power=0.0, bounds=(-200.0, 200.0), expected=-150.0)
    tester.bounds(priority=3, expected_power=-150.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=-150.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=1, expected_power=-150.0, expected_bounds=(-200.0, 200.0))

    tester.tgt_power(priority=2, power=50.0, bounds=(-100, 100), expected=-100.0)
    tester.bounds(priority=3, expected_power=-100.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=2, expected_power=-100.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=1, expected_power=-100.0, expected_bounds=(-100.0, 100.0))

    tester.tgt_power(priority=1, power=100.0, bounds=(100, 200), expected=100.0)
    tester.bounds(priority=1, expected_power=100.0, expected_bounds=(-100.0, 100.0))

    tester.tgt_power(priority=1, power=50.0, bounds=(50, 200), expected=50.0)
    tester.bounds(priority=1, expected_power=50.0, expected_bounds=(-100.0, 100.0))

    tester.tgt_power(priority=1, power=200.0, bounds=(50, 200), expected=100.0)
    tester.bounds(priority=1, expected_power=100.0, expected_bounds=(-100.0, 100.0))

    tester.tgt_power(priority=1, power=0.0, bounds=(-200, 200), expected=0.0)
    tester.bounds(priority=1, expected_power=0.0, expected_bounds=(-100.0, 100.0))

    tester.tgt_power(priority=1, power=None, bounds=(-200, 200), expected=50.0)
    tester.bounds(priority=1, expected_power=50.0, expected_bounds=(-100.0, 100.0))


async def test_matryoshka_with_excl_1() -> None:
    """Tests for the power managing actor.

    With inclusion bounds, and exclusion bounds -30.0 to 0.0.
    """
    batteries = frozenset({ComponentId(2), ComponentId(5)})

    system_bounds = _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-200.0), upper=Power.from_watts(200.0)
        ),
        exclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-30.0), upper=Power.zero()
        ),
    )

    tester = StatefulTester(batteries, system_bounds)

    tester.tgt_power(priority=2, power=25.0, bounds=(25.0, 50.0), expected=25.0)
    tester.bounds(priority=2, expected_power=25.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=1, expected_power=25.0, expected_bounds=(25.0, 50.0))

    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=25.0)
    tester.bounds(priority=1, expected_power=25.0, expected_bounds=(25.0, 50.0))

    tester.tgt_power(priority=2, power=-10.0, bounds=(-10.0, 50.0), expected=20.0)
    tester.bounds(priority=1, expected_power=20.0, expected_bounds=(0.0, 50.0))
    tester.bounds(priority=0, expected_power=20.0, expected_bounds=(20.0, 50.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-10.0, 50.0), expected=0.0)
    tester.bounds(priority=0, expected_power=0.0, expected_bounds=(0.0, 50.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-10.0, 20.0), expected=0.0)
    tester.bounds(priority=0, expected_power=0.0, expected_bounds=(0.0, 20.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-10.0, -5.0), expected=0.0)
    tester.bounds(priority=0, expected_power=0.0, expected_bounds=(0.0, 50.0))

    tester.tgt_power(priority=2, power=-10.0, bounds=(-200.0, -5.0), expected=-30.0)
    tester.bounds(priority=1, expected_power=-30.0, expected_bounds=(-200.0, -30.0))
    tester.bounds(priority=0, expected_power=-30.0, expected_bounds=(-200.0, -30.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-100.0, -5.0), expected=-30.0)
    tester.bounds(priority=0, expected_power=-30.0, expected_bounds=(-100.0, -30.0))

    tester.tgt_power(priority=1, power=-40.0, bounds=(-100.0, -35.0), expected=-40.0)
    tester.bounds(priority=0, expected_power=-40.0, expected_bounds=(-100.0, -35.0))


async def test_matryoshka_with_excl_2() -> None:
    """Tests for the power managing actor.

    With inclusion bounds, and exclusion bounds 0.0 to 30.0.
    """
    batteries = frozenset({ComponentId(2), ComponentId(5)})

    system_bounds = _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-200.0), upper=Power.from_watts(200.0)
        ),
        exclusion_bounds=timeseries.Bounds(
            lower=Power.zero(), upper=Power.from_watts(30.0)
        ),
    )

    tester = StatefulTester(batteries, system_bounds)

    tester.tgt_power(priority=2, power=25.0, bounds=(25.0, 50.0), expected=30.0)
    tester.bounds(priority=2, expected_power=30.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=1, expected_power=30.0, expected_bounds=(30.0, 50.0))

    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=30.0)
    tester.bounds(priority=1, expected_power=30.0, expected_bounds=(30.0, 50.0))

    tester.tgt_power(priority=1, power=10.0, bounds=(5.0, 10.0), expected=30.0)
    tester.bounds(priority=0, expected_power=30.0, expected_bounds=(30, 50.0))

    tester.tgt_power(priority=2, power=-10.0, bounds=(-10.0, 50.0), expected=0.0)
    tester.bounds(priority=1, expected_power=0.0, expected_bounds=(-10.0, 50.0))
    tester.bounds(priority=0, expected_power=0.0, expected_bounds=(-10.0, 50.0))

    tester.tgt_power(priority=0, power=40, bounds=(None, None), expected=40.0)
    tester.tgt_power(priority=0, power=-10, bounds=(None, None), expected=-10.0)
    tester.tgt_power(priority=0, power=10, bounds=(None, None), expected=0.0)
    tester.tgt_power(priority=0, power=20, bounds=(None, None), expected=30.0)
    tester.tgt_power(priority=0, power=None, bounds=(None, None), expected=0.0)

    tester.tgt_power(priority=1, power=-10.0, bounds=(-10.0, 50.0), expected=-10.0)
    tester.bounds(priority=0, expected_power=-10.0, expected_bounds=(-10.0, 50.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-10.0, 20.0), expected=-10.0)
    tester.bounds(priority=0, expected_power=-10.0, expected_bounds=(-10.0, 0.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-10.0, -5.0), expected=-10.0)
    tester.bounds(priority=0, expected_power=-10.0, expected_bounds=(-10.0, -5.0))

    tester.tgt_power(priority=2, power=-10.0, bounds=(-200.0, -5.0), expected=-10.0)
    tester.bounds(priority=1, expected_power=-10.0, expected_bounds=(-200.0, -5.0))
    tester.bounds(priority=0, expected_power=-10.0, expected_bounds=(-10.0, -5.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-100.0, -5.0), expected=-10.0)
    tester.bounds(priority=0, expected_power=-10.0, expected_bounds=(-100.0, -5.0))

    tester.tgt_power(priority=1, power=-40.0, bounds=(-100.0, -35.0), expected=-40.0)
    tester.bounds(priority=0, expected_power=-40.0, expected_bounds=(-100.0, -35.0))


async def test_matryoshka_with_excl_3() -> None:
    """Tests for the power managing actor.

    With inclusion bounds, and exclusion bounds -30.0 to 30.0.
    """
    batteries = frozenset({ComponentId(2), ComponentId(5)})

    system_bounds = _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-200.0), upper=Power.from_watts(200.0)
        ),
        exclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-30.0), upper=Power.from_watts(30.0)
        ),
    )

    tester = StatefulTester(batteries, system_bounds)
    tester.tgt_power(priority=2, power=10.0, bounds=(None, None), expected=30.0)
    tester.tgt_power(priority=2, power=-10.0, bounds=(None, None), expected=-30.0)
    tester.tgt_power(priority=2, power=0.0, bounds=(None, None), expected=0.0)
    tester.tgt_power(priority=3, power=20.0, bounds=(None, None), expected=0.0)
    tester.tgt_power(priority=1, power=-20.0, bounds=(None, None), expected=-30.0)
    tester.tgt_power(priority=3, power=None, bounds=(None, None), expected=-30.0)
    tester.tgt_power(priority=1, power=None, bounds=(None, None), expected=0.0)

    tester.tgt_power(priority=2, power=25.0, bounds=(25.0, 50.0), expected=30.0)
    tester.bounds(priority=2, expected_power=30.0, expected_bounds=(-200.0, 200.0))
    tester.bounds(priority=1, expected_power=30.0, expected_bounds=(30.0, 50.0))

    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=30.0)
    tester.bounds(priority=1, expected_power=30.0, expected_bounds=(30.0, 50.0))

    tester.tgt_power(priority=1, power=10.0, bounds=(5.0, 10.0), expected=30.0)
    tester.bounds(priority=0, expected_power=30.0, expected_bounds=(30, 50.0))

    tester.tgt_power(priority=2, power=-10.0, bounds=(-10.0, 50.0), expected=30.0)
    tester.bounds(priority=1, expected_power=30.0, expected_bounds=(30.0, 50.0))
    tester.bounds(priority=0, expected_power=30.0, expected_bounds=(30.0, 50.0))

    tester.tgt_power(priority=1, power=40.0, bounds=(-10.0, 50.0), expected=40.0)
    tester.bounds(priority=0, expected_power=40.0, expected_bounds=(30.0, 50.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-10.0, 20.0), expected=30.0)
    tester.bounds(priority=0, expected_power=30.0, expected_bounds=(30.0, 50.0))

    tester.tgt_power(priority=2, power=-10.0, bounds=(-200.0, -5.0), expected=-30.0)
    tester.bounds(priority=1, expected_power=-30.0, expected_bounds=(-200.0, -30.0))
    tester.bounds(priority=0, expected_power=-30.0, expected_bounds=(-200.0, -30.0))

    tester.tgt_power(priority=1, power=-10.0, bounds=(-100.0, -5.0), expected=-30.0)
    tester.bounds(priority=0, expected_power=-30.0, expected_bounds=(-100.0, -30.0))

    tester.tgt_power(priority=1, power=-40.0, bounds=(-100.0, -35.0), expected=-40.0)
    tester.bounds(priority=0, expected_power=-40.0, expected_bounds=(-100.0, -35.0))


async def test_matryoshka_drop_old_proposals() -> None:
    """Tests for the power managing actor.

    With inclusion bounds, and exclusion bounds -30.0 to 30.0.
    """
    batteries = frozenset({ComponentId(2), ComponentId(5)})
    overlapping_batteries = frozenset({ComponentId(5), ComponentId(8)})

    system_bounds = _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-200.0), upper=Power.from_watts(200.0)
        ),
        exclusion_bounds=timeseries.Bounds(lower=Power.zero(), upper=Power.zero()),
    )

    tester = StatefulTester(batteries, system_bounds)

    now = asyncio.get_event_loop().time()

    tester.tgt_power(priority=3, power=22.0, bounds=(22.0, 30.0), expected=22.0)

    # When a proposal is too old and hasn't been updated, it is dropped.
    tester.tgt_power(
        priority=2,
        power=25.0,
        bounds=(25.0, 50.0),
        creation_time=now - 70.0,
        expected=25.0,
    )

    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=25.0)
    tester.algorithm.drop_old_proposals(now)
    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=22.0)

    # When overwritten by a newer proposal, that proposal is not dropped.
    tester.tgt_power(
        priority=2,
        power=25.0,
        bounds=(25.0, 50.0),
        creation_time=now - 70.0,
        expected=25.0,
    )
    tester.tgt_power(
        priority=2,
        power=25.0,
        bounds=(25.0, 50.0),
        creation_time=now - 30.0,
        expected=25.0,
    )

    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=25.0)
    tester.algorithm.drop_old_proposals(now)
    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=25.0)

    # When all proposals are too old, they are dropped, and the buckets are dropped as
    # well.  After that, sending a request for a different but overlapping bucket will
    # succeed.  And it will fail until then.
    with pytest.raises(
        NotImplementedError,
        match=re.escape(
            "PowerManagingActor: CID5, CID8 are already part of another bucket. "
            "Overlapping buckets are not yet supported."
        ),
    ):
        tester.tgt_power(
            priority=1,
            power=25.0,
            bounds=(25.0, 50.0),
            expected=25.0,
            batteries=overlapping_batteries,
        )

    tester.tgt_power(
        priority=1,
        power=25.0,
        bounds=(25.0, 50.0),
        creation_time=now - 70.0,
        expected=25.0,
    )
    tester.tgt_power(
        priority=2,
        power=25.0,
        bounds=(25.0, 50.0),
        creation_time=now - 70.0,
        expected=25.0,
    )
    tester.tgt_power(
        priority=3,
        power=25.0,
        bounds=(25.0, 50.0),
        creation_time=now - 70.0,
        expected=25.0,
    )

    tester.algorithm.drop_old_proposals(now)

    tester.tgt_power(
        priority=1,
        power=25.0,
        bounds=(25.0, 50.0),
        expected=25.0,
        batteries=overlapping_batteries,
    )


async def test_matryoshka_none_proposals() -> None:
    """Tests for the power managing actor.

    When a `None` proposal is received, is source id should be dropped from the bucket.
    Then if the bucket becomes empty, it should be dropped as well.
    """
    batteries = frozenset({ComponentId(2), ComponentId(5)})
    overlapping_batteries = frozenset({ComponentId(5), ComponentId(8)})

    system_bounds = _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(-200.0), upper=Power.from_watts(200.0)
        ),
        exclusion_bounds=timeseries.Bounds(lower=Power.zero(), upper=Power.zero()),
    )

    def ensure_overlapping_bucket_request_fails() -> None:
        with pytest.raises(
            NotImplementedError,
            match=re.escape(
                "PowerManagingActor: CID5, CID8 are already part of another bucket. "
                "Overlapping buckets are not yet supported."
            ),
        ):
            tester.tgt_power(
                priority=1,
                power=None,
                bounds=(20.0, 50.0),
                expected=None,
                batteries=overlapping_batteries,
            )

    tester = StatefulTester(batteries, system_bounds)

    tester.tgt_power(priority=3, power=22.0, bounds=(22.0, 30.0), expected=22.0)
    tester.tgt_power(priority=2, power=25.0, bounds=(25.0, 50.0), expected=25.0)
    tester.tgt_power(priority=1, power=20.0, bounds=(20.0, 50.0), expected=25.0)

    ensure_overlapping_bucket_request_fails()
    tester.tgt_power(priority=1, power=None, bounds=(None, None), expected=25.0)
    ensure_overlapping_bucket_request_fails()
    tester.tgt_power(priority=3, power=None, bounds=(None, None), expected=25.0)
    ensure_overlapping_bucket_request_fails()
    tester.tgt_power(priority=2, power=None, bounds=(None, None), expected=0.0)

    # Overlapping battery bucket is dropped.
    tester.tgt_power(
        priority=1,
        power=20.0,
        bounds=(20.0, 50.0),
        expected=20.0,
        batteries=overlapping_batteries,
    )


def _system_bounds(
    lower: float, upper: float, exclusion: tuple[float, float] = (0.0, 0.0)
) -> _base_types.SystemBounds:
    return _base_types.SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(lower), upper=Power.from_watts(upper)
        ),
        exclusion_bounds=timeseries.Bounds(
            lower=Power.from_watts(exclusion[0]), upper=Power.from_watts(exclusion[1])
        ),
    )


async def test_matryoshka_bounds_only_min_default() -> None:
    """Without a preferred power, the MIN default power is kept within the bounds."""
    tester = StatefulTester(
        frozenset({ComponentId(2)}), _system_bounds(-100.0, 0.0), DefaultPower.MIN
    )

    tester.tgt_power(priority=5, power=None, bounds=(-30.0, None), expected=-30.0)
    tester.bounds(priority=4, expected_power=-30.0, expected_bounds=(-30.0, 0.0))

    tester.tgt_power(priority=1, power=-50.0, bounds=(None, None), expected=-30.0)
    tester.tgt_power(priority=1, power=None, bounds=(None, None), expected=-30.0)

    tester.tgt_power(priority=5, power=None, bounds=(-60.0, -60.0), expected=-60.0)
    tester.tgt_power(priority=5, power=None, bounds=(-120.0, None), expected=-100.0)
    tester.tgt_power(priority=5, power=None, bounds=(None, None), expected=-100.0)
    tester.bounds(priority=4, expected_power=None, expected_bounds=(-100.0, 0.0))

    # With bounds disjoint from the higher priority bounds, the default power is the
    # closest power that the higher priority bounds allow.
    tester.tgt_power(priority=5, power=None, bounds=(None, -60.0), expected=-100.0)
    tester.tgt_power(priority=3, power=None, bounds=(-30.0, None), expected=-60.0)
    # The disjoint bounds don't narrow the bounds of lower priority actors, and the
    # proposals of those actors are ignored.
    tester.bounds(priority=2, expected_power=-60.0, expected_bounds=(-100.0, -60.0))
    tester.tgt_power(priority=1, power=-80.0, bounds=(None, None), expected=-60.0)


async def test_matryoshka_bounds_only_max_default() -> None:
    """Without a preferred power, the MAX default power is kept within the bounds."""
    tester = StatefulTester(
        frozenset({ComponentId(2)}), _system_bounds(0.0, 200.0), DefaultPower.MAX
    )

    tester.tgt_power(priority=5, power=None, bounds=(None, 110.0), expected=110.0)
    tester.tgt_power(priority=5, power=None, bounds=(None, None), expected=200.0)


async def test_matryoshka_bounds_only_min_default_with_excl() -> None:
    """A MIN default in the exclusion bounds moves to their upper edge."""
    tester = StatefulTester(
        frozenset({ComponentId(2)}),
        _system_bounds(-100.0, 0.0, exclusion=(-40.0, 0.0)),
        DefaultPower.MIN,
    )

    tester.tgt_power(priority=5, power=None, bounds=(-30.0, None), expected=0.0)
    tester.tgt_power(priority=5, power=None, bounds=(-60.0, None), expected=-60.0)


async def test_matryoshka_bounds_only_within_excl() -> None:
    """Without a preferred power, 0 W is used if only excluded powers are left."""
    ev_tester = StatefulTester(
        frozenset({ComponentId(2)}),
        _system_bounds(0.0, 220.0, exclusion=(0.0, 41.0)),
        DefaultPower.MAX,
    )
    ev_tester.tgt_power(priority=5, power=None, bounds=(10.0, 20.0), expected=0.0)
    ev_tester.tgt_power(priority=3, power=None, bounds=(50.0, 100.0), expected=0.0)
    # The preferred power of a lower priority actor is still used.
    ev_tester.tgt_power(priority=1, power=80.0, bounds=(None, None), expected=80.0)
    ev_tester.tgt_power(priority=1, power=None, bounds=(None, None), expected=0.0)
    # Higher priority bounds that don't overlap these bounds decide the power.
    ev_tester.tgt_power(priority=7, power=None, bounds=(50.0, 100.0), expected=50.0)

    pv_tester = StatefulTester(
        frozenset({ComponentId(2)}),
        _system_bounds(-100.0, 0.0, exclusion=(-40.0, 0.0)),
        DefaultPower.MIN,
    )
    pv_tester.tgt_power(priority=5, power=None, bounds=(-30.0, -10.0), expected=0.0)


async def test_matryoshka_bounds_only_outside_system_bounds() -> None:
    """If the bounds are out of reach, the closest available power is used."""
    components = frozenset({ComponentId(2)})

    pv_tester = StatefulTester(
        components, _system_bounds(-100.0, 0.0), DefaultPower.MIN
    )
    pv_tester.tgt_power(priority=5, power=None, bounds=(-10.0, None), expected=-10.0)
    assert pv_tester.algorithm.calculate_target_power(
        components, None, _system_bounds(-100.0, -20.0)
    ) == Power.from_watts(-20.0)

    ev_tester = StatefulTester(components, _system_bounds(0.0, 220.0), DefaultPower.MAX)
    ev_tester.tgt_power(priority=5, power=None, bounds=(None, 10.0), expected=10.0)
    assert ev_tester.algorithm.calculate_target_power(
        components, None, _system_bounds(20.0, 220.0)
    ) == Power.from_watts(20.0)

    # If the closest power is inside the exclusion bounds, 0 W is used, also when a
    # higher priority actor sets wider bounds.
    ev_tester = StatefulTester(
        components,
        _system_bounds(20.0, 220.0, exclusion=(0.0, 41.0)),
        DefaultPower.MAX,
    )
    ev_tester.tgt_power(priority=5, power=None, bounds=(None, 10.0), expected=0.0)
    ev_tester.tgt_power(priority=7, power=None, bounds=(None, 200.0), expected=0.0)


async def test_matryoshka_warns_once_about_inverted_bounds(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Inverted bounds are logged once, until the actor sends valid bounds."""
    tester = StatefulTester(
        frozenset({ComponentId(2)}), _system_bounds(-100.0, 0.0), DefaultPower.MIN
    )

    def warnings() -> list[str]:
        return [msg for msg in caplog.messages if "Ignoring the bounds" in msg]

    tester.tgt_power(priority=5, power=None, bounds=(-30.0, None), expected=-30.0)
    assert not warnings()

    tester.tgt_power(priority=5, power=None, bounds=(-5.0, -10.0), expected=-100.0)
    tester.tgt_power(priority=5, power=None, bounds=(-5.0, -20.0), expected=-100.0)
    assert len(warnings()) == 1
    assert "-5 W to -10 W" in warnings()[0]
    assert "actor-5" in warnings()[0]

    # Another actor gets its own warning.
    tester.tgt_power(priority=3, power=None, bounds=(-5.0, -10.0), expected=-100.0)
    assert len(warnings()) == 2

    tester.tgt_power(priority=5, power=None, bounds=(-30.0, None), expected=-30.0)
    tester.tgt_power(priority=5, power=None, bounds=(-5.0, -10.0), expected=-100.0)
    assert len(warnings()) == 3


@pytest.mark.parametrize("power", [-10000.0, 0.0])
@pytest.mark.parametrize("own_power", [True, False])
async def test_matryoshka_almost_equal_bounds(power: float, own_power: bool) -> None:
    """Bounds that are inverted only by a rounding error still limit the power."""
    tester = StatefulTester(
        frozenset({ComponentId(2)}), _system_bounds(-100000.0, 0.0), DefaultPower.MIN
    )
    bounds = (power, power - 1e-11)

    tester.tgt_power(
        priority=5, power=power if own_power else None, bounds=bounds, expected=power
    )
    tester.tgt_power(priority=3, power=-80000.0, bounds=(None, None), expected=power)
    tester.tgt_power(priority=2, power=None, bounds=(-90000.0, None), expected=power)


async def test_matryoshka_inverted_bounds() -> None:
    """Bounds with the lower bound above the upper bound are ignored."""
    tester = StatefulTester(
        frozenset({ComponentId(2)}), _system_bounds(-100.0, 0.0), DefaultPower.MIN
    )

    tester.tgt_power(priority=5, power=None, bounds=(-5.0, -10.0), expected=-100.0)
    tester.tgt_power(priority=3, power=None, bounds=(-30.0, None), expected=-30.0)
    tester.bounds(priority=2, expected_power=-30.0, expected_bounds=(-30.0, 0.0))
    tester.tgt_power(priority=1, power=-20.0, bounds=(None, None), expected=-20.0)

    # The power of a proposal with such bounds is still used.
    tester.tgt_power(priority=1, power=-15.0, bounds=(-5.0, -10.0), expected=-15.0)


async def test_matryoshka_bounds_only_zero_default() -> None:
    """Without a preferred power, the ZERO default power is 0 W, even out of bounds."""
    tester = StatefulTester(frozenset({ComponentId(2)}), _system_bounds(-200.0, 200.0))

    tester.tgt_power(priority=5, power=None, bounds=(20.0, 50.0), expected=0.0)
    tester.tgt_power(priority=1, power=10.0, bounds=(None, None), expected=20.0)
    tester.tgt_power(priority=1, power=None, bounds=(None, None), expected=0.0)


@pytest.mark.parametrize("power, expected", [(None, -60.0), (-50.0, -50.0)])
async def test_matryoshka_no_system_bounds(
    power: float | None, expected: float
) -> None:
    """With proposals, the target power is 0 W until the system bounds are back."""
    components = frozenset({ComponentId(2)})
    tester = StatefulTester(components, _system_bounds(-100.0, 0.0), DefaultPower.MIN)

    tester.tgt_power(priority=5, power=power, bounds=(-60.0, None), expected=expected)

    assert (
        tester.algorithm.calculate_target_power(
            components, None, _base_types.no_system_bounds()
        )
        == Power.zero()
    )

    # The target power comes back with the bounds, without a new proposal.
    assert tester.algorithm.calculate_target_power(
        components, None, _system_bounds(-100.0, 0.0)
    ) == Power.from_watts(expected)


async def test_matryoshka_no_system_bounds_first_proposal() -> None:
    """A first proposal without system bounds isn't applied when they are back."""
    components = frozenset({ComponentId(2)})
    tester = StatefulTester(
        components, _base_types.no_system_bounds(), DefaultPower.MIN
    )

    tester.tgt_power(priority=5, power=-50.0, bounds=(None, None), expected=None)
    assert (
        tester.algorithm.calculate_target_power(
            components, None, _system_bounds(-100.0, 0.0)
        )
        is None
    )


async def test_matryoshka_no_system_bounds_withdrawal() -> None:
    """A withdrawal while there are no system bounds sends no default power."""
    components = frozenset({ComponentId(2)})
    bounds = _system_bounds(-100.0, 0.0)
    tester = StatefulTester(components, bounds, DefaultPower.MIN)
    tester.tgt_power(priority=5, power=-50.0, bounds=(None, None), expected=-50.0)

    tester.set_system_bounds(_base_types.no_system_bounds())
    tester.tgt_power(priority=5, power=None, bounds=(None, None), expected=None)
    assert tester.algorithm.calculate_target_power(components, None, bounds) is None


async def test_matryoshka_ignored_proposal_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Without system bounds, an ignored proposal is logged, a withdrawal isn't."""
    tester = StatefulTester(frozenset({ComponentId(2)}), _base_types.no_system_bounds())

    tester.tgt_power(priority=5, power=None, bounds=(None, None), expected=None)
    assert "No system bounds available" not in caplog.text

    tester.tgt_power(priority=5, power=0.0, bounds=(None, None), expected=None)
    assert "No system bounds available" in caplog.text
