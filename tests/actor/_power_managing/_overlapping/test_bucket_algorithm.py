# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests that every algorithm for pools that share components has to pass."""

import asyncio
import math
from datetime import timedelta
from unittest import mock

import pytest
from frequenz.quantities import Power

from frequenz.sdk.microgrid._power_managing._base_classes import DefaultPower
from frequenz.sdk.microgrid._power_managing._overlapping._bucket_algorithm import (
    BucketAlgorithm,
)
from frequenz.sdk.microgrid._power_managing._overlapping._program import SolverError
from frequenz.sdk.microgrid._power_managing._overlapping._shifting_matryoshka import (
    OverlappingShiftingMatryoshka,
)

from ....utils.power_managing import no_system_bounds, proposal, system_bounds
from .harness import A, B, C, Harness, ids


@pytest.fixture(
    params=[OverlappingShiftingMatryoshka],
    ids=["shifting"],
)
def algorithm(request: pytest.FixtureRequest) -> BucketAlgorithm:
    """Return a new algorithm of each type, with a default power of 0 W."""
    new: BucketAlgorithm = request.param(timedelta(seconds=60.0), DefaultPower.ZERO)
    return new


async def test_resent_proposal_keeps_results_and_renews_age(
    algorithm: BucketAlgorithm,
) -> None:
    """A resent proposal that changes nothing keeps the results, and doesn't expire."""
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [ids(A, B), ids(B, C)],
    )
    now = asyncio.get_event_loop().time()
    tester.propose(ids(A, B), priority=5, power=50.0, creation_time=now - 50.0)
    tester.propose(ids(B, C), priority=1, power=20.0, creation_time=now - 50.0)
    # pylint: disable=protected-access
    (linked_pools,) = algorithm._linked_pools()
    allocation = linked_pools.allocation
    assert allocation is not None

    tester.propose(ids(A, B), priority=5, power=50.0, creation_time=now)
    assert algorithm._linked_pools() == [linked_pools]
    assert linked_pools.allocation is allocation

    algorithm.drop_old_proposals(now + 20.0)
    assert algorithm.get_status(ids(A, B), 5).allocated_power is not None
    assert algorithm.get_status(ids(B, C), 1).allocated_power is None

    tester.calculate()
    (linked_pools,) = algorithm._linked_pools()
    tester.propose(ids(A, B), priority=5, power=40.0, creation_time=now)
    assert algorithm._linked_pools()[0] is not linked_pools


async def test_resent_proposal_with_new_bounds_changes_results(
    algorithm: BucketAlgorithm,
) -> None:
    """A resent proposal with the same power and new bounds is used."""
    tester = Harness(
        algorithm,
        {A: (-100.0, 100.0), B: (-100.0, 100.0), C: (-100.0, 100.0)},
        [ids(A, B), ids(B, C)],
    )
    tester.propose(ids(A, B), priority=5, power=None, bounds=(-50.0, 50.0))
    tester.propose(ids(B, C), priority=1, power=150.0)
    assert tester.target(B) + tester.target(C) == pytest.approx(150.0)

    tester.propose(ids(A, B), priority=5, power=None, bounds=(-20.0, 20.0))
    assert tester.target(A) + tester.target(B) <= 20.0 + 1e-6
    assert tester.target(B) + tester.target(C) == pytest.approx(120.0)


async def test_new_pool_waits_for_bounds(
    algorithm: BucketAlgorithm,
) -> None:
    """The pools there before stay in control until all new buckets have bounds."""
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [ids(A, B)])
    tester.propose(ids(A, B), priority=1, power=60.0)
    algorithm.add_pool(ids(B))
    assert algorithm.buckets == {ids(A, B), ids(A), ids(B)}
    assert algorithm.buckets_of(ids(B)) == ()
    tester.propose(ids(B), priority=2, power=-50.0, bounds=(-60.0, -40.0))
    assert tester.propose(ids(A, B), priority=1, power=40.0) == {
        ids(A, B): Power.from_watts(40.0)
    }
    waiting = algorithm.get_status(ids(B), 2)
    assert waiting.target_power is None
    assert waiting.allocated_power is None
    assert waiting.bounds is None

    algorithm.update_bounds(ids(B), system_bounds(-100.0, 100.0))
    assert tester.calculate() == {ids(A, B): Power.from_watts(40.0)}

    algorithm.update_bounds(ids(A), system_bounds(-100.0, 100.0))
    assert algorithm.buckets == {ids(A), ids(B)}
    # The components keep their power until the next calculation is sent.
    assert algorithm.get_status(ids(A, B), 1).target_power == Power.from_watts(40.0)
    assert set(tester.calculate()) == {ids(A), ids(B)}
    assert algorithm.get_status(ids(B), 2).bounds is not None


async def test_new_pools_wait_together(
    algorithm: BucketAlgorithm,
) -> None:
    """New pools are used once all of them have bounds, even if they share nothing."""
    tester = Harness(algorithm, {A: (-100.0, 100.0)}, [ids(A)])
    algorithm.add_pool(ids(B))
    algorithm.add_pool(ids(C))
    tester.propose(ids(B), priority=1, power=10.0)
    algorithm.update_bounds(ids(B), system_bounds(-100.0, 100.0))
    assert not tester.calculate()
    algorithm.update_bounds(ids(C), system_bounds(-100.0, 100.0))
    assert tester.calculate() == {ids(B): Power.from_watts(10.0)}


async def test_withdrawal_while_a_pool_waits(
    algorithm: BucketAlgorithm,
) -> None:
    """A withdrawal while a new pool waits sets the default power at once."""
    tester = Harness(algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A, B)])
    tester.propose(ids(A, B), priority=1, power=60.0)
    algorithm.add_pool(ids(B))
    assert tester.propose(ids(A, B), priority=1, power=None) == {
        ids(A, B): Power.zero()
    }
    for bucket in (ids(A), ids(B)):
        algorithm.update_bounds(bucket, system_bounds(-50.0, 50.0))
    assert not tester.calculate()


async def test_expiry_while_a_pool_waits(
    algorithm: BucketAlgorithm,
) -> None:
    """A proposal that expires while a new pool waits causes no default power later."""
    tester = Harness(algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [ids(A, B)])
    now = asyncio.get_event_loop().time()
    tester.propose(ids(A, B), priority=1, power=60.0, creation_time=now - 59.0)
    algorithm.add_pool(ids(B))
    algorithm.drop_old_proposals(now + 2.0)
    for bucket in (ids(A), ids(B)):
        algorithm.update_bounds(bucket, system_bounds(-100.0, 100.0))
    assert not tester.calculate()
    assert algorithm.get_status(ids(A, B), 1).target_power is None


@pytest.mark.parametrize(
    "bounds",
    [
        (10.0, 9.0),
        (-math.inf, 1.0),
        (-1.0, math.inf),
        (math.nan, 1.0),
        (-1.0, math.nan),
    ],
)
async def test_invalid_system_bounds_count_as_none(
    algorithm: BucketAlgorithm,
    bounds: tuple[float, float],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A bucket with invalid bounds gets 0 W, and the others work on."""
    tester = Harness(algorithm, {A: (-50.0, 50.0), B: bounds}, [ids(A, B), ids(A)])
    assert "[ComponentId(2)] have invalid values, which count as missing" in caplog.text
    tester.propose(ids(A, B), priority=1, power=40.0)
    assert (tester.target(A), tester.target(B)) == (40.0, 0.0)


@pytest.mark.parametrize(
    "power, bounds",
    [(math.nan, (None, None)), (10.0, (math.nan, 50.0)), (None, (None, math.nan))],
)
async def test_proposals_that_are_not_numbers_are_ignored(
    algorithm: BucketAlgorithm,
    power: float | None,
    bounds: tuple[float | None, float | None],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A proposal with a value that is not a number doesn't replace the last one."""
    tester = Harness(algorithm, {A: (-50.0, 50.0)}, [ids(A)])
    tester.propose(ids(A), priority=1, power=40.0)
    tester.propose(ids(A), priority=1, power=power, bounds=bounds)
    assert tester.target(A) == 40.0
    assert "Ignored a proposal of actor-1" in caplog.text


async def test_no_bounds_before_system_bounds(algorithm: BucketAlgorithm) -> None:
    """A pool without system bounds yet reports no bounds."""
    algorithm.add_pool(ids(A))
    assert algorithm.get_status(ids(A), 1).bounds is None


async def test_empty_pool_is_ignored(algorithm: BucketAlgorithm) -> None:
    """A proposal for a pool without components sets nothing."""
    algorithm.add_pool(frozenset())
    algorithm.update_proposal(proposal(frozenset(), 1, 500.0))
    assert not algorithm.calculate_targets()
    assert algorithm.get_status(frozenset(), 1).allocated_power is None


async def test_unknown_pool_raises_and_unknown_bucket_is_ignored(
    algorithm: BucketAlgorithm,
) -> None:
    """Proposals for unknown pools are refused, bounds of unknown buckets ignored."""
    algorithm.add_pool(ids(A, B))
    assert algorithm.buckets_of(ids(A)) == ()
    with pytest.raises(ValueError):
        algorithm.update_proposal(proposal(ids(A), 1, 10.0))
    # Bounds for A before it is a bucket of its own don't count for the bucket
    # that a new pool makes of it later.
    algorithm.update_bounds(ids(A), system_bounds(-100.0, 100.0))
    algorithm.add_pool(ids(A))
    assert algorithm.bounds_of(ids(A)) is None


async def test_bounds_that_change_nothing_are_not_new(
    algorithm: BucketAlgorithm, caplog: pytest.LogCaptureFixture
) -> None:
    """`update_bounds` tells whether the bounds changed, and warns only if they did."""
    algorithm.add_pool(ids(A))
    assert algorithm.update_bounds(ids(A), system_bounds(-10.0, 10.0))
    assert not algorithm.update_bounds(ids(A), system_bounds(-10.0, 10.0))
    # Exclusion bounds matter too, unless they aren't numbers.
    assert algorithm.update_bounds(ids(A), system_bounds(-10.0, 10.0, (-1.0, 1.0)))
    not_numbers = system_bounds(-10.0, 10.0, (-1.0, math.nan))
    assert algorithm.update_bounds(ids(A), not_numbers)
    assert not algorithm.update_bounds(ids(A), not_numbers)
    assert not algorithm.update_bounds(ids(A), system_bounds(-10.0, 10.0, None))

    assert algorithm.update_bounds(ids(A), system_bounds(math.nan, 10.0, None))
    assert not algorithm.update_bounds(ids(A), system_bounds(math.nan, 10.0, None))
    assert len(caplog.messages) == 2


async def test_default_power_waits_for_a_usable_component(
    algorithm: BucketAlgorithm,
) -> None:
    """After a withdrawal, a bucket without bounds gets the default once it has some."""
    no_bounds = no_system_bounds()
    algorithm.add_pool(ids(A))
    algorithm.update_bounds(ids(A), system_bounds(-10.0, 10.0))
    algorithm.update_proposal(proposal(ids(A), 1, 5.0))
    assert algorithm.calculate_targets() == {ids(A): Power.from_watts(5.0)}
    algorithm.update_bounds(ids(A), no_bounds)
    algorithm.update_proposal(proposal(ids(A), 1, None))
    # Until then it gets 0 W, once.
    assert algorithm.calculate_targets() == {ids(A): Power.zero()}
    assert not algorithm.calculate_targets()
    algorithm.update_bounds(ids(A), system_bounds(-10.0, 10.0))
    assert algorithm.calculate_targets() == {ids(A): Power.zero()}
    assert not algorithm.calculate_targets()


async def test_greater_source_id_counts_as_higher_priority(
    algorithm: BucketAlgorithm,
) -> None:
    """With the same priority, the proposal of the greater source ID is first."""
    tester = Harness(algorithm, {A: (0.0, 50.0), B: (0.0, 50.0)}, [ids(A), ids(A, B)])
    for source_id, pool in (("b", ids(A)), ("a", ids(A, B))):
        algorithm.update_proposal(proposal(pool, 1, 100.0, source_id=source_id))
    tester.calculate()
    assert tester.allocated(ids(A), 1) == 50.0
    assert tester.allocated(ids(A, B), 1) == 50.0


async def test_report_adjusts_to_exclusion_bounds(algorithm: BucketAlgorithm) -> None:
    """The report of a pool has the sum of the exclusion bounds of its buckets."""
    Harness(
        algorithm,
        {A: (-50.0, 50.0), B: (-50.0, 50.0)},
        [ids(A, B), ids(A)],
        exclusion=(-5.0, 5.0),
    )
    power = Power.from_watts(3.0)
    report = algorithm.get_status(ids(A, B), 1)
    assert report.adjust_to_bounds(power) == (
        Power.from_watts(-10.0),
        Power.from_watts(10.0),
    )
    # A bucket without exclusion bounds adds nothing.
    algorithm.update_bounds(ids(B), system_bounds(-50.0, 50.0, None))
    report = algorithm.get_status(ids(A, B), 1)
    assert report.adjust_to_bounds(power) == (
        Power.from_watts(-5.0),
        Power.from_watts(5.0),
    )


async def test_allocated_power_is_the_total_of_the_priority(
    algorithm: BucketAlgorithm,
) -> None:
    """Actors that share a pool and a priority get the total of their powers."""
    tester = Harness(algorithm, {A: (-50.0, 50.0)}, [ids(A)])
    for source_id, power in (("a", 10.0), ("b", 20.0)):
        algorithm.update_proposal(proposal(ids(A), 1, power, source_id=source_id))
    tester.calculate()
    assert tester.allocated(ids(A), 1) == 30.0


async def test_measured_power_is_used_only_without_usable_components(
    algorithm: BucketAlgorithm,
) -> None:
    """The measured power of a bucket counts only while it has no inclusion bounds."""
    tester = Harness(
        algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A, B), ids(B)]
    )
    tester.propose(ids(A, B), priority=1, power=40.0)
    measured = {ids(B): Power.from_watts(30.0), ids(C): Power.from_watts(30.0)}
    algorithm.update_measured_powers(measured)
    assert not tester.calculate().keys() - {ids(A), ids(B)}
    assert (tester.target(A), tester.target(B)) == (20.0, 20.0)

    algorithm.update_bounds(ids(B), no_system_bounds())
    algorithm.update_measured_powers(measured)
    tester.calculate()
    assert (tester.target(A), tester.target(B)) == (10.0, 0.0)
    # A value that is not a number counts as not known.
    algorithm.update_measured_powers({ids(B): Power.from_watts(math.nan)})
    tester.calculate()
    assert (tester.target(A), tester.target(B)) == (40.0, 0.0)

    algorithm.update_measured_powers(measured)
    algorithm.update_bounds(ids(B), system_bounds(-50.0, 50.0))
    tester.calculate()
    assert (tester.target(A), tester.target(B)) == (20.0, 20.0)


async def test_pool_without_usable_components_reports_0_w(
    algorithm: BucketAlgorithm,
) -> None:
    """The power measured on a pool that can't be controlled is not in its report."""
    tester = Harness(
        algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A, B), ids(B)]
    )
    algorithm.update_bounds(ids(B), no_system_bounds())
    algorithm.update_measured_powers({ids(B): Power.from_watts(30.0)})
    tester.propose(ids(B), priority=1, power=10.0)
    assert tester.target(B) == 0.0
    report = algorithm.get_status(ids(B), 1)
    assert (report.target_power, report.allocated_power) == (Power.zero(), Power.zero())
    # It is 0 W once the proposal is withdrawn, too.
    assert tester.propose(ids(B), priority=1, power=None) == {ids(B): Power.zero()}
    assert not tester.calculate()


async def test_first_calculation_without_an_answer(
    algorithm: BucketAlgorithm, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without an answer, only buckets that had a power before keep one."""
    tester = Harness(
        algorithm,
        {A: (-50.0, 50.0), B: (-50.0, 50.0), C: (-50.0, 50.0)},
        [ids(A, B), ids(B, C)],
    )
    tester.propose(ids(B, C), priority=1, power=20.0)
    monkeypatch.setattr(
        algorithm,
        "_allocate_linked_pools",
        mock.Mock(side_effect=SolverError("no answer")),
    )
    assert tester.propose(ids(A, B), priority=2, power=30.0) == {
        ids(B): Power.from_watts(10.0),
        ids(C): Power.from_watts(10.0),
    }
    assert tester.allocated(ids(B, C), 1) == 20.0
    assert algorithm.get_status(ids(A, B), 2).allocated_power is None


async def test_withdrawn_proposal_has_no_power_without_an_answer(
    algorithm: BucketAlgorithm, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without an answer, the allocated power leaves out powers that are withdrawn."""
    tester = Harness(
        algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A, B), ids(B)]
    )
    for source_id, power in (("a", 5.0), ("b", 10.0), ("c", 20.0)):
        algorithm.update_proposal(proposal(ids(A, B), 5, power, source_id=source_id))
    tester.calculate()
    assert tester.allocated(ids(A, B), 5) == 35.0
    monkeypatch.setattr(
        algorithm,
        "_allocate_linked_pools",
        mock.Mock(side_effect=SolverError("no answer")),
    )
    algorithm.update_proposal(proposal(ids(A, B), 5, None, source_id="b"))
    algorithm.update_proposal(
        proposal(ids(A, B), 5, None, (-40.0, None), source_id="c")
    )
    tester.calculate()
    assert tester.allocated(ids(A, B), 5) == 5.0


async def test_each_failure_is_logged_once(
    algorithm: BucketAlgorithm,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A new failure is logged again, but not the warnings from before it."""
    tester = Harness(
        algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A, B), ids(B)]
    )
    tester.propose(ids(A, B), priority=5, power=10.0, bounds=(20.0, 10.0))
    for _ in range(2):
        with monkeypatch.context() as patch:
            patch.setattr(
                algorithm,
                "_allocate_linked_pools",
                mock.Mock(side_effect=SolverError("no answer")),
            )
            tester.propose(ids(B), priority=4, power=1.0)
            tester.propose(ids(B), priority=4, power=3.0)
        tester.propose(ids(B), priority=4, power=2.0)
    assert caplog.text.count("its lower bound is above its upper bound") == 1
    assert caplog.text.count("so the last ones are kept: no answer") == 2


async def test_exclusion_bounds_that_are_not_a_number_are_logged(
    algorithm: BucketAlgorithm, caplog: pytest.LogCaptureFixture
) -> None:
    """Exclusion bounds that are not a number are not used, and a warning says so."""
    tester = Harness(algorithm, {A: (-50.0, 50.0)}, [ids(A)], exclusion=(math.nan, 5.0))
    assert "[ComponentId(1)] have invalid values" in caplog.text
    tester.propose(ids(A), priority=1, power=3.0)
    assert tester.target(A) == 3.0


async def test_reports_without_usable_components(algorithm: BucketAlgorithm) -> None:
    """A pool without usable components has 0 W for its proposals, and no room."""
    tester = Harness(algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A), ids(B)])
    algorithm.update_bounds(ids(B), no_system_bounds())
    algorithm.update_measured_powers({ids(B): Power.from_watts(30.0)})
    tester.propose(ids(A), priority=1, power=10.0)
    # Nothing was proposed for the pool yet.
    assert algorithm.get_status(ids(B), 1).target_power is None
    # Bounds alone set no power.
    tester.propose(ids(B), priority=2, power=None, bounds=(0.0, 10.0))
    assert algorithm.get_status(ids(B), 2).allocated_power is None
    # Each proposal with a power gets 0 W.
    tester.propose(ids(B), priority=1, power=10.0)
    tester.propose(ids(B), priority=3, power=10.0)
    assert (tester.allocated(ids(B), 1), tester.allocated(ids(B), 3)) == (0.0, 0.0)


async def test_same_measured_power_keeps_results(algorithm: BucketAlgorithm) -> None:
    """A measured power that changes by less than 1 mW causes no new calculation."""
    tester = Harness(
        algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A, B), ids(B)]
    )
    algorithm.update_bounds(ids(B), no_system_bounds())
    algorithm.update_measured_powers({ids(B): Power.from_watts(30.0)})
    tester.propose(ids(A, B), priority=1, power=40.0)
    (linked_pools,) = algorithm._linked_pools()  # pylint: disable=protected-access
    algorithm.update_measured_powers({ids(B): Power.from_watts(30.0001)})
    # pylint: disable-next=protected-access
    assert algorithm._linked_pools()[0] is linked_pools


async def test_log_without_an_answer_has_the_measured_power(
    algorithm: BucketAlgorithm,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When the solver has no answer, the log has all that is needed to repeat it."""
    tester = Harness(
        algorithm, {A: (-50.0, 50.0), B: (-50.0, 50.0)}, [ids(A, B), ids(B)]
    )
    algorithm.update_bounds(ids(B), no_system_bounds())
    # The power of a usable bucket doesn't count.
    algorithm.update_measured_powers(
        {ids(A): Power.from_watts(34.0), ids(B): Power.from_watts(12.0)}
    )
    monkeypatch.setattr(
        algorithm,
        "_allocate_linked_pools",
        mock.Mock(side_effect=SolverError("no answer")),
    )
    tester.propose(ids(A, B), priority=1, power=40.0)
    assert "Power(value=12.0" in caplog.text
    assert "Power(value=34.0" not in caplog.text


@pytest.mark.parametrize("split", [False, True])
async def test_measured_power_is_never_set(
    algorithm: BucketAlgorithm, monkeypatch: pytest.MonkeyPatch, split: bool
) -> None:
    """A bucket that is usable again starts at 0 W when the solver has no answer."""
    tester = Harness(
        algorithm,
        dict.fromkeys((A, B, C), (-100.0, 100.0)),
        [ids(A, B, C), ids(B, C)],
    )
    algorithm.update_bounds(ids(B, C), no_system_bounds())
    algorithm.update_measured_powers({ids(B, C): Power.from_watts(500.0)})
    tester.propose(ids(A, B, C), priority=1, power=40.0)
    assert tester.target(B, C) == 0.0
    monkeypatch.setattr(
        algorithm,
        "_allocate_linked_pools",
        mock.Mock(side_effect=SolverError("no answer")),
    )
    if split:
        algorithm.add_pool(ids(C))
    for bucket in [ids(B), ids(C)] if split else [ids(B, C)]:
        algorithm.update_bounds(bucket, system_bounds(-100.0, 100.0))
    targets = algorithm.calculate_targets()
    for bucket in [ids(B), ids(C)] if split else [ids(B, C)]:
        assert targets[bucket] == Power.zero()


async def test_unusable_bucket_has_no_exclusion_bounds(
    algorithm: BucketAlgorithm,
) -> None:
    """A measured power counts in full, also inside exclusion bounds."""
    tester = Harness(
        algorithm, {A: (-100.0, 100.0), B: (-100.0, 100.0)}, [ids(A, B), ids(B)]
    )
    algorithm.update_bounds(ids(B), system_bounds(0.0, math.inf, (-50.0, 50.0)))
    algorithm.update_measured_powers({ids(B): Power.from_watts(30.0)})
    tester.propose(ids(A, B), priority=1, power=50.0)
    assert tester.target(A) == pytest.approx(20.0)
