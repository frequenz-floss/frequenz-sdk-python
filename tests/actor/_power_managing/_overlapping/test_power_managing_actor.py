# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for the power manager for pools that share components."""

# pylint: disable=protected-access

import asyncio
import logging
from collections import abc
from datetime import datetime, timezone
from unittest import mock

import async_solipsism
import pytest
from frequenz.channels import Broadcast, Receiver, Sender
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.client.microgrid.component import Battery
from frequenz.microgrid_component_graph import FormulaGenerationError
from frequenz.quantities import Power

from frequenz.sdk import timeseries
from frequenz.sdk._internal._channels import ChannelRegistry
from frequenz.sdk.microgrid import _data_pipeline, _power_distributing
from frequenz.sdk.microgrid._power_distributing import Request, Result
from frequenz.sdk.microgrid._power_distributing.result import PowerBounds
from frequenz.sdk.microgrid._power_managing._base_classes import (
    DefaultPower,
    PowerManagerAlgorithm,
    Proposal,
    ReportRequest,
    _Report,
)
from frequenz.sdk.microgrid._power_managing._overlapping._bucket_algorithm import (
    BucketAlgorithm,
    _Allocation,
    _LinkedPools,
)
from frequenz.sdk.microgrid._power_managing._overlapping._power_managing_actor import (
    OverlappingPowerManagingActor,
)
from frequenz.sdk.microgrid._power_managing._overlapping._program import SolverError
from frequenz.sdk.timeseries import Sample
from frequenz.sdk.timeseries._base_types import SystemBounds

from ....utils.power_managing import no_system_bounds, proposal, system_bounds
from ....utils.receive_timeout import Timeout, receive_timeout

_Ids = frozenset[ComponentId]


def _ids(*ids: int) -> _Ids:
    return frozenset(map(ComponentId, ids))


@pytest.fixture
def event_loop_policy() -> async_solipsism.EventLoopPolicy:
    """Return an event loop policy that doesn't wait for real time to pass."""
    return async_solipsism.EventLoopPolicy()


class _ActorHarness:
    """Runs a power manager, and gives access to its channels."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Create the power manager, whose bounds come from channels of this class."""
        proposals = Broadcast[Proposal](name="proposals")
        subscriptions = Broadcast[ReportRequest](name="subscriptions")
        requests = Broadcast[Request](name="requests")
        results = Broadcast[Result](name="results")
        self.proposals: Sender[Proposal] = proposals.new_sender()
        self.subscriptions: Sender[ReportRequest] = subscriptions.new_sender()
        self.requests: Receiver[Request] = requests.new_receiver()
        self.results: Sender[Result] = results.new_sender()
        self.registry = ChannelRegistry(name="registry")
        self.bounds: dict[_Ids, Broadcast[SystemBounds]] = {}
        self.powers: dict[_Ids, Broadcast[Sample[Power]]] = {}
        self.release = mock.AsyncMock()
        """Called with each pool that the power manager releases."""

        def new_pool(*, priority: int, component_ids: _Ids) -> mock.Mock:
            del priority
            return mock.Mock(
                system_power_bounds=self.bounds_channel_of(component_ids),
                power=self.power_channel_of(component_ids),
                ids=component_ids,
            )

        monkeypatch.setattr(_data_pipeline, "new_battery_pool", new_pool)
        monkeypatch.setattr(_data_pipeline, "_release_pool", self.release)
        self.actor = OverlappingPowerManagingActor(
            proposals_receiver=proposals.new_receiver(),
            bounds_subscription_receiver=subscriptions.new_receiver(),
            power_distributing_requests_sender=requests.new_sender(),
            power_distributing_results_receiver=results.new_receiver(),
            channel_registry=self.registry,
            algorithm=PowerManagerAlgorithm.SHIFTING_MATRYOSHKA,
            default_power=DefaultPower.ZERO,
            component_class=Battery,
        )

    def bounds_channel_of(self, bucket: _Ids) -> Broadcast[SystemBounds]:
        """Return the channel for the bounds of a bucket."""
        return self.bounds.setdefault(
            bucket, Broadcast(name=f"bounds-{sorted(bucket)}", resend_latest=True)
        )

    def power_channel_of(self, bucket: _Ids) -> Broadcast[Sample[Power]]:
        """Return the channel for the measured power of a bucket."""
        return self.powers.setdefault(
            bucket, Broadcast(name=f"power-{sorted(bucket)}", resend_latest=True)
        )

    async def measure(self, *ids: int, power: float | None) -> None:
        """Send a measured power for a bucket."""
        value = None if power is None else Power.from_watts(power)
        await self.power_channel_of(_ids(*ids)).new_sender().send(
            Sample(datetime.now(tz=timezone.utc), value)
        )

    async def lose_bounds(self, *ids: int) -> None:
        """Send bounds that say that no component of a bucket is usable."""
        await self.bounds_channel_of(_ids(*ids)).new_sender().send(no_system_bounds())

    async def set_bounds(self, *ids: int, upper: float = 100.0) -> None:
        """Send bounds from 0 W for a bucket."""
        await self.bounds_channel_of(_ids(*ids)).new_sender().send(
            system_bounds(0.0, upper)
        )

    async def subscribe(self, pool: _Ids, priority: int) -> Receiver[_Report]:
        """Subscribe to the reports for a pool."""
        request = ReportRequest(source_id="test", component_ids=pool, priority=priority)
        receiver = self.registry.get_or_create(
            _Report, request.get_channel_name()
        ).new_receiver()
        await self.subscriptions.send(request)
        return receiver

    async def sent(self) -> list[tuple[_Ids, float]]:
        """Return the component IDs and powers of the requests until none comes."""
        requests = []
        while (request := await receive_timeout(self.requests)) is not Timeout:
            assert isinstance(request, Request)
            requests.append(
                (frozenset(request.component_ids), request.power.as_watts())
            )
        return requests


@pytest.fixture
async def batteries(
    monkeypatch: pytest.MonkeyPatch,
) -> abc.AsyncIterator[_ActorHarness]:
    """Run a power manager for batteries."""
    harness = _ActorHarness(monkeypatch)
    async with harness.actor:
        yield harness


async def _last(reports: Receiver[_Report]) -> _Report:
    """Return the last of the reports that are there."""
    last = None
    while (report := await receive_timeout(reports)) is not Timeout:
        last = report
    assert isinstance(last, _Report)
    return last


async def test_new_pool_takes_over_when_it_has_bounds(batteries: _ActorHarness) -> None:
    """The pools there before stay in control until all new buckets have bounds."""
    await batteries.set_bounds(1, 2, upper=200.0)
    reports = await batteries.subscribe(_ids(1, 2), 1)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    assert await batteries.sent() == [(_ids(1, 2), 60.0)]
    assert (await _last(reports)).target_power == Power.from_watts(60.0)

    new_reports = await batteries.subscribe(_ids(2), 2)
    await batteries.proposals.send(proposal(_ids(2), 2, 10.0))
    await batteries.set_bounds(1)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 50.0))
    assert await batteries.sent() == [(_ids(1, 2), 50.0)]
    assert await receive_timeout(new_reports) is Timeout
    batteries.release.assert_not_awaited()

    await batteries.set_bounds(2)
    assert await batteries.sent() == [(_ids(1), 30.0), (_ids(2), 30.0)]
    assert (await _last(new_reports)).target_power == Power.from_watts(30.0)
    assert (await _last(reports)).target_power == Power.from_watts(60.0)
    # The split bucket needs no bounds any more.
    batteries.release.assert_awaited_once()
    assert batteries.release.await_args is not None
    assert batteries.release.await_args.args[0].ids == _ids(1, 2)
    assert batteries.actor._bounds_trackers.keys() == {_ids(1), _ids(2)}


async def test_new_pool_waits_only_for_a_while(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A bucket that gets no bounds gets 0 W after a while, until they come."""
    caplog.set_level(logging.INFO)
    harness = _ActorHarness(monkeypatch)
    async with harness.actor:
        await harness.set_bounds(1)
        await harness.proposals.send(proposal(_ids(1), 2, 0.0))
        await harness.proposals.send(proposal(_ids(1, 2), 1, 150.0))
        assert set(await harness.sent()) == {(_ids(1), 0.0)}
        await asyncio.sleep(5.0)
        assert await harness.sent() == [(_ids(1), 100.0), (_ids(2), 0.0)]
        await harness.set_bounds(2)
        assert await harness.sent() == [(_ids(1), 75.0), (_ids(2), 75.0)]
    assert [
        record.levelno
        for record in caplog.records
        if "No bounds for component IDs [ComponentId(2)]" in record.getMessage()
    ] == [logging.WARNING]


async def test_restarted_tracker_keeps_bounds(
    batteries: _ActorHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bounds tracker restarted after an error keeps its bucket's last bounds."""
    handle_bounds = batteries.actor._handle_bounds
    failures = [RuntimeError("failed once")]

    def failing_handle_bounds(bucket: _Ids, bounds: SystemBounds) -> None:
        handle_bounds(bucket, bounds)
        if failures:
            raise failures.pop()

    monkeypatch.setattr(batteries.actor, "_handle_bounds", failing_handle_bounds)
    await batteries.set_bounds(1)
    await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
    assert await batteries.sent() == [(_ids(1), 50.0)]
    # The bounds don't change, so the restarted tracker gets none, and must not count
    # the bucket as having no bounds.
    await asyncio.sleep(10.0)
    assert not failures
    assert await batteries.sent() == []


async def test_measured_power_of_unusable_components_counts(
    batteries: _ActorHarness,
) -> None:
    """The other buckets make up for components that fail but keep running."""
    for component in (1, 2):
        await batteries.set_bounds(component)
    reports = await batteries.subscribe(_ids(2), 9)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    assert set(await batteries.sent()) == {(_ids(1), 30.0), (_ids(2), 30.0)}
    # The power isn't used while the component is usable.
    await batteries.measure(2, power=30.0)
    assert await batteries.sent() == []

    await batteries.lose_bounds(2)
    # The 30 W of component 2 count, so component 1 keeps its 30 W.
    assert await batteries.sent() == [(_ids(2), 0.0)]
    assert (await _last(reports)).target_power == Power.zero()
    # The first value of a silent component can be 0 W.
    await batteries.measure(2, power=0.0)
    assert await batteries.sent() == [(_ids(1), 60.0)]
    await batteries.measure(2, power=20.0)
    assert await batteries.sent() == [(_ids(1), 40.0)]
    # Without a value, the last one still counts.
    await batteries.measure(2, power=None)
    assert await batteries.sent() == []
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    assert set(await batteries.sent()) == {(_ids(1), 40.0), (_ids(2), 0.0)}

    await batteries.set_bounds(2)
    assert set(await batteries.sent()) == {(_ids(1), 30.0), (_ids(2), 30.0)}


async def test_power_that_cant_be_measured_counts_as_0_w(
    batteries: _ActorHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """Without a formula for the power, the error is logged once."""
    batteries.powers[_ids(2)] = mock.Mock(
        new_receiver=mock.Mock(side_effect=FormulaGenerationError)
    )
    for component in (1, 2):
        await batteries.set_bounds(component)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    await batteries.proposals.send(proposal(_ids(2), 2, 0.0))
    await batteries.sent()
    await batteries.lose_bounds(2)
    assert (await batteries.sent())[-1] == (_ids(2), 0.0)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    assert set(await batteries.sent()) == {(_ids(1), 60.0), (_ids(2), 0.0)}
    assert caplog.text.count("Can't measure the power of component IDs") == 1


async def test_bounds_of_several_buckets_are_used_together(
    batteries: _ActorHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bounds of several buckets that come together need only one calculation."""
    await batteries.set_bounds(1)
    await batteries.set_bounds(2)
    await batteries.proposals.send(proposal(_ids(1), 2, 0.0))
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 50.0))
    await batteries.sent()
    calculate = mock.Mock(wraps=batteries.actor._algorithm.calculate_targets)
    monkeypatch.setattr(batteries.actor._algorithm, "calculate_targets", calculate)
    await batteries.set_bounds(1, upper=20.0)
    await batteries.set_bounds(2, upper=80.0)
    assert await batteries.sent() == [(_ids(1), 10.0), (_ids(2), 40.0)]
    calculate.assert_called_once()


async def test_same_power_is_sent_again(batteries: _ActorHarness) -> None:
    """Each proposal sends the power again, so it doesn't expire in the microgrid."""
    await batteries.set_bounds(1)
    for _ in range(2):
        await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
        assert await batteries.sent() == [(_ids(1), 50.0)]


async def test_report_when_other_pool_changes_it(batteries: _ActorHarness) -> None:
    """A pool gets a report when changes outside its components change its status."""
    for component in (2, 3):
        await batteries.set_bounds(component)
    reports = await batteries.subscribe(_ids(2), 1)
    await batteries.proposals.send(proposal(_ids(2, 3), 5, 20.0, (0.0, 60.0)))
    await batteries.proposals.send(proposal(_ids(3), 4, 0.0))
    assert (await _last(reports)).bounds == timeseries.Bounds(
        Power.from_watts(-20.0), Power.from_watts(40.0)
    )
    # The power for the other component leaves less for the pool.
    await batteries.proposals.send(proposal(_ids(3), 4, 15.0))
    assert (await _last(reports)).bounds == timeseries.Bounds(
        Power.from_watts(-20.0), Power.from_watts(25.0)
    )
    # Without changes, it gets no report for the other component.
    await batteries.proposals.send(proposal(_ids(3), 4, 15.0))
    assert await receive_timeout(reports) is Timeout


async def test_new_subscriber_gets_a_report(batteries: _ActorHarness) -> None:
    """A new subscriber for a pool that has bounds gets a report at once."""
    await batteries.set_bounds(1)
    await batteries.proposals.send(proposal(_ids(1), 2, 30.0))
    await batteries.sent()
    reports = await batteries.subscribe(_ids(1), 1)
    assert (await _last(reports)).target_power == Power.from_watts(30.0)


async def test_expired_proposal_has_no_power(batteries: _ActorHarness) -> None:
    """The proposals of an actor that stops sending them are dropped after a minute."""
    await batteries.set_bounds(1)
    await batteries.proposals.send(proposal(_ids(1), 2, 30.0, (0.0, 40.0)))
    await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
    assert (await batteries.sent())[-1] == (_ids(1), 40.0)
    await asyncio.sleep(40.0)
    await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
    await asyncio.sleep(25.0)
    await batteries.sent()
    await batteries.set_bounds(1, upper=90.0)
    assert await batteries.sent() == [(_ids(1), 50.0)]


async def test_stop_while_a_bucket_is_split(monkeypatch: pytest.MonkeyPatch) -> None:
    """The actor and its trackers stop at any time, also while a bucket is split."""
    for steps in range(40):
        harness = _ActorHarness(monkeypatch)
        harness.actor.start()
        for bucket in ((1, 2), (1,), (2,)):
            await harness.set_bounds(*bucket)
        await harness.proposals.send(proposal(_ids(1, 2), 1, 60.0))
        await asyncio.sleep(1.0)
        await harness.proposals.send(proposal(_ids(2), 2, 0.0))
        for _ in range(steps):
            await asyncio.sleep(0.0)
        await harness.lose_bounds(1)
        await asyncio.sleep(0.0)
        tasks = [tracker.task for tracker in harness.actor._bounds_trackers.values()]
        tasks += harness.actor._power_trackers.values()
        async with asyncio.timeout(5.0):
            await harness.actor.stop()
        await asyncio.sleep(0.0)
        assert all(task.done() for task in tasks)


async def test_stop_ends_the_wait_for_bounds(
    batteries: _ActorHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """After a stop, nothing is logged about bounds that didn't come."""
    await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
    await asyncio.sleep(1.0)
    await batteries.actor.stop()
    await asyncio.sleep(10.0)
    assert not caplog.records


def _result(kind: type[Result], *ids: int) -> Result:
    """Return a result of a request for some components."""
    request = Request(power=Power.from_watts(1.0), component_ids=_ids(*ids))
    if kind is _power_distributing.Success:
        return _power_distributing.Success(
            request=request,
            succeeded_power=Power.zero(),
            succeeded_components=_ids(*ids),
            excess_power=Power.zero(),
        )
    if kind is _power_distributing.Error:
        return _power_distributing.Error(request=request, msg="failed")
    if kind is _power_distributing.OutOfBounds:
        zero = Power.zero()
        return _power_distributing.OutOfBounds(
            request=request,
            bounds=PowerBounds(zero, zero, zero, zero),
        )
    return _power_distributing.PartialFailure(
        request=request,
        succeeded_power=Power.zero(),
        succeeded_components=set(),
        failed_power=Power.zero(),
        failed_components=_ids(*ids),
        excess_power=Power.zero(),
    )


async def test_partial_failure_is_corrected_once_per_bucket(
    batteries: _ActorHarness,
) -> None:
    """After a partial failure, the bucket's power is sent again, but only once.

    After the next success, it can be sent again.
    """
    for component in (1, 2):
        await batteries.set_bounds(component)
        await batteries.proposals.send(proposal(_ids(component), 1, 10.0 * component))
    await batteries.sent()
    failure, success = _power_distributing.PartialFailure, _power_distributing.Success
    for component in (1, 1, 2):
        await batteries.results.send(_result(failure, component))
    assert await batteries.sent() == [(_ids(1), 10.0), (_ids(2), 20.0)]
    await batteries.results.send(_result(success, 1))
    await batteries.results.send(_result(failure, 1))
    assert await batteries.sent() == [(_ids(1), 10.0)]


@pytest.mark.parametrize(
    "kind", [_power_distributing.Error, _power_distributing.OutOfBounds]
)
async def test_requests_that_set_no_power_are_not_corrected(
    batteries: _ActorHarness, kind: type[Result]
) -> None:
    """These results send nothing, and don't end the state of a partial failure."""
    await batteries.set_bounds(1)
    await batteries.proposals.send(proposal(_ids(1), 1, 10.0))
    await batteries.sent()
    await batteries.results.send(_result(kind, 1))
    assert await batteries.sent() == []
    await batteries.results.send(_result(_power_distributing.PartialFailure, 1))
    assert await batteries.sent() == [(_ids(1), 10.0)]
    await batteries.results.send(_result(kind, 1))
    await batteries.results.send(_result(_power_distributing.PartialFailure, 1))
    assert await batteries.sent() == []


async def test_late_result_of_a_split_bucket(batteries: _ActorHarness) -> None:
    """A late result for a split bucket sends the powers of its parts again."""
    await batteries.set_bounds(1, 2, upper=200.0)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    await batteries.sent()
    for component in (1, 2):
        await batteries.set_bounds(component)
    await batteries.proposals.send(proposal(_ids(2), 2, 0.0))
    parts = [(_ids(1), 30.0), (_ids(2), 30.0)]
    assert await batteries.sent() == parts
    await batteries.results.send(_result(_power_distributing.Success, 1, 2))
    assert await batteries.sent() == parts

    # The default power is sent only once, but also again after a late result.
    await batteries.proposals.send(proposal(_ids(1, 2), 1, None))
    await batteries.proposals.send(proposal(_ids(2), 2, None))
    parts = (await batteries.sent())[-2:]
    assert {bucket for bucket, _ in parts} == {_ids(1), _ids(2)}
    await batteries.results.send(_result(_power_distributing.Success, 1, 2))
    assert sorted(await batteries.sent(), key=str) == sorted(parts, key=str)


async def test_late_result_sends_the_current_powers(batteries: _ActorHarness) -> None:
    """After a late result, the parts get their current powers, and others nothing."""
    await batteries.set_bounds(1, 2, upper=200.0)
    await batteries.set_bounds(3)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    await batteries.proposals.send(proposal(_ids(3), 1, 10.0))
    await batteries.proposals.send(proposal(_ids(3), 1, None))
    for component in (1, 2):
        await batteries.set_bounds(component)
    await batteries.proposals.send(proposal(_ids(2), 2, 0.0))
    assert (await batteries.sent())[-2:] == [(_ids(1), 30.0), (_ids(2), 30.0)]
    # The new bounds change the powers, but these are not sent yet.
    batteries.actor._algorithm.update_bounds(_ids(1), system_bounds(0.0, 20.0))
    await batteries.results.send(_result(_power_distributing.Success, 1, 2))
    assert await batteries.sent() == [(_ids(1), 10.0), (_ids(2), 50.0)]


def _fail_for(
    monkeypatch: pytest.MonkeyPatch, algorithm: BucketAlgorithm, pools: abc.Set[_Ids]
) -> None:
    """Let the solver have no answer for pools linked to these, which can change."""
    allocate_linked_pools = algorithm._allocate_linked_pools
    get_status = algorithm.get_status

    def failing_allocate_linked_pools(linked_pools: _LinkedPools) -> _Allocation:
        if any(proposal.component_ids in pools for proposal in linked_pools.proposals):
            raise SolverError("no answer")
        return allocate_linked_pools(linked_pools)

    def failing_get_status(component_ids: _Ids, priority: int) -> _Report:
        if component_ids in pools:
            raise SolverError("no answer")
        return get_status(component_ids, priority)

    monkeypatch.setattr(
        algorithm, "_allocate_linked_pools", failing_allocate_linked_pools
    )
    monkeypatch.setattr(algorithm, "get_status", failing_get_status)


async def test_last_powers_are_kept_without_an_answer(
    batteries: _ActorHarness,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When the solver has no answer, the last powers are sent until it has one."""
    await batteries.set_bounds(1)
    reports = await batteries.subscribe(_ids(1), 1)
    await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
    assert await batteries.sent() == [(_ids(1), 50.0)]
    await _last(reports)

    failing = {_ids(1)}
    _fail_for(monkeypatch, batteries.actor._algorithm, failing)
    for _ in range(12):
        await batteries.proposals.send(proposal(_ids(1), 1, 30.0))
        assert await batteries.sent() == [(_ids(1), 50.0)]
        assert await receive_timeout(reports) is Timeout
        await asyncio.sleep(4.0)
    assert (
        "The target powers of component IDs [ComponentId(1)] can't be calculated, so "
        "the last ones are kept: no answer"
    ) in caplog.text

    failing.clear()
    await batteries.proposals.send(proposal(_ids(1), 1, 30.0))
    assert await batteries.sent() == [(_ids(1), 30.0)]
    assert (await _last(reports)).target_power == Power.from_watts(30.0)


async def test_missing_reports_are_logged_once_per_failure(
    batteries: _ActorHarness,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A subscriber without reports is logged once, and again after the next failure."""
    await batteries.set_bounds(1)
    await batteries.subscribe(_ids(1), 1)
    failing: set[_Ids] = set()
    _fail_for(monkeypatch, batteries.actor._algorithm, failing)
    for _ in range(2):
        failing.add(_ids(1))
        for _ in range(2):
            await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
            await batteries.sent()
        failing.clear()
        await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
        await batteries.sent()
    assert caplog.text.count("No reports for component IDs") == 2


async def test_other_pools_work_without_an_answer(
    batteries: _ActorHarness,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When the solver has no answer for a pool, those not linked to it still work."""
    for component in (1, 2, 3):
        await batteries.set_bounds(component)
    # The pool without an answer comes first, and must not hold back other reports.
    await batteries.subscribe(_ids(1, 2), 1)
    reports = await batteries.subscribe(_ids(3), 1)
    await batteries.proposals.send(proposal(_ids(1, 2), 2, 60.0))
    await batteries.proposals.send(proposal(_ids(2), 1, 10.0))
    await batteries.proposals.send(proposal(_ids(3), 1, 50.0))
    await batteries.sent()
    await _last(reports)

    failing = {_ids(1, 2)}
    _fail_for(monkeypatch, batteries.actor._algorithm, failing)
    await batteries.proposals.send(proposal(_ids(3), 1, 20.0))
    assert await batteries.sent() == [(_ids(3), 20.0)]
    assert (await _last(reports)).allocated_power == Power.from_watts(20.0)
    # The linked pool keeps its last power, too.
    await batteries.proposals.send(proposal(_ids(2), 1, 0.0))
    assert await batteries.sent() == [(_ids(2), 35.0)]
    # Each problem is logged once, although every event tries again.
    assert [caplog.text.count(text) for text in ("so the last ones are", "No rep")] == [
        1,
        1,
    ]
    # A withdrawal resets the power at once.
    await batteries.proposals.send(proposal(_ids(3), 1, None))
    assert await batteries.sent() == [(_ids(3), 0.0)]

    # The next update tries again.
    failing.clear()
    await batteries.set_bounds(3, upper=90.0)
    assert set(await batteries.sent()) == {(_ids(1), 30.0), (_ids(2), 30.0)}


@pytest.mark.parametrize("withdraw", [False, True], ids=["expired", "withdrawn"])
async def test_old_powers_are_not_sent_without_an_answer(
    batteries: _ActorHarness, monkeypatch: pytest.MonkeyPatch, withdraw: bool
) -> None:
    """When the solver has no answer, powers that nobody asks for are not sent again."""
    failing: set[_Ids] = set()
    _fail_for(monkeypatch, batteries.actor._algorithm, failing)
    await batteries.set_bounds(1)
    await batteries.proposals.send(proposal(_ids(1), 1, 50.0))
    assert await batteries.sent() == [(_ids(1), 50.0)]
    failing.add(_ids(1))
    await batteries.set_bounds(1, upper=90.0)
    assert await batteries.sent() == [(_ids(1), 50.0)]
    if withdraw:
        await batteries.proposals.send(proposal(_ids(1), 1, None))
        assert await batteries.sent() == [(_ids(1), 0.0)]
    else:
        await asyncio.sleep(62.0)
    await batteries.set_bounds(1, upper=80.0)
    assert await batteries.sent() == []

    failing.clear()
    await batteries.set_bounds(1, upper=70.0)
    assert await batteries.sent() == []


async def test_split_buckets_keep_their_powers_without_an_answer(
    batteries: _ActorHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The parts of a bucket split while the solver has no answer share its power."""
    await batteries.set_bounds(1, 2, upper=200.0)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    assert await batteries.sent() == [(_ids(1, 2), 60.0)]
    _fail_for(monkeypatch, batteries.actor._algorithm, {_ids(1, 2)})
    for component in (1, 2):
        await batteries.set_bounds(component)
    await batteries.proposals.send(proposal(_ids(2), 2, 0.0))
    assert set(await batteries.sent()) == {(_ids(1), 30.0), (_ids(2), 30.0)}
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 80.0))
    assert set(await batteries.sent()) == {(_ids(1), 30.0), (_ids(2), 30.0)}


async def test_failed_release_of_split_bucket_is_logged(
    batteries: _ActorHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """A split bucket whose bounds tracker fails to stop is logged, and nothing more."""
    batteries.release.side_effect = RuntimeError("release failed")
    await batteries.set_bounds(1, 2)
    for component in (1, 2):
        await batteries.set_bounds(component)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    await batteries.proposals.send(proposal(_ids(1), 2, 0.0))
    assert (await batteries.sent())[-2:] == [(_ids(1), 30.0), (_ids(2), 30.0)]
    assert [record.getMessage() for record in caplog.records if record.exc_info] == [
        "OverlappingPowerManagingActor: Failed to stop tracking the bounds of "
        "component IDs [ComponentId(1), ComponentId(2)]"
    ]


async def test_split_makes_up_for_unusable_components_at_once(
    batteries: _ActorHarness,
) -> None:
    """The power of a bucket's unusable part is known when a new pool splits it."""
    await batteries.set_bounds(1, 2)
    await batteries.proposals.send(proposal(_ids(1, 2), 1, 60.0))
    assert await batteries.sent() == [(_ids(1, 2), 60.0)]
    await batteries.subscribe(_ids(2), 2)
    await batteries.measure(1, 2, power=50.0)
    await batteries.measure(2, power=20.0)
    await batteries.lose_bounds(2)
    assert await batteries.sent() == []
    await batteries.set_bounds(1)
    assert set(await batteries.sent()) == {(_ids(1), 40.0), (_ids(2), 0.0)}
    # The split bucket is not measured any more.
    assert batteries.actor._power_trackers.keys() == {_ids(1), _ids(2)}
    assert batteries.actor._measured_powers.keys() == {_ids(2)}
