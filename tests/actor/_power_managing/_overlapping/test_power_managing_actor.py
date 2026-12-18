# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Tests for the power manager for pools that share components."""

# pylint: disable=protected-access

import asyncio
import logging
import typing
from datetime import datetime, timedelta, timezone

import pytest
from frequenz.channels import Broadcast
from frequenz.client.common.microgrid.components import ComponentId
from frequenz.client.microgrid.component import Battery, EvCharger
from frequenz.quantities import Power

from frequenz.sdk import timeseries
from frequenz.sdk._internal._asyncio import run_forever
from frequenz.sdk._internal._channels import ChannelRegistry
from frequenz.sdk.microgrid import _data_pipeline
from frequenz.sdk.microgrid._power_distributing import Request, Result
from frequenz.sdk.microgrid._power_managing import _base_classes
from frequenz.sdk.microgrid._power_managing._base_classes import (
    DefaultPower,
    PowerManagerAlgorithm,
    Proposal,
    ReportRequest,
)
from frequenz.sdk.microgrid._power_managing._overlapping import (
    _power_managing_actor,
)
from frequenz.sdk.timeseries._base_types import SystemBounds


def _actor(
    component_class: type[Battery] | type[EvCharger],
    proposals: Broadcast[Proposal] | None = None,
    requests: Broadcast[Request] | None = None,
) -> _power_managing_actor.OverlappingPowerManagingActor:
    return _power_managing_actor.OverlappingPowerManagingActor(
        proposals_receiver=(
            proposals or Broadcast[Proposal](name="proposals")
        ).new_receiver(),
        bounds_subscription_receiver=Broadcast[ReportRequest](
            name="subscriptions"
        ).new_receiver(),
        power_distributing_requests_sender=(
            requests or Broadcast[Request](name="requests")
        ).new_sender(),
        power_distributing_results_receiver=Broadcast[Result](
            name="results"
        ).new_receiver(),
        channel_registry=ChannelRegistry(name="registry"),
        algorithm=PowerManagerAlgorithm.MATRYOSHKA,
        default_power=DefaultPower.ZERO,
        component_class=component_class,
    )


def _proposal(
    pool: frozenset[ComponentId],
    power: float,
    priority: int = 1,
    *,
    bounds: tuple[float, float] | None = None,
) -> Proposal:
    return Proposal(
        component_ids=pool,
        source_id="actor",
        preferred_power=Power.from_watts(power),
        bounds=(
            timeseries.Bounds(None, None)
            if bounds is None
            else timeseries.Bounds(
                Power.from_watts(bounds[0]), Power.from_watts(bounds[1])
            )
        ),
        priority=priority,
        creation_time=asyncio.get_running_loop().time(),
    )


def _bounds(lower: float, upper: float) -> SystemBounds:
    return SystemBounds(
        timestamp=datetime.now(tz=timezone.utc),
        inclusion_bounds=timeseries.Bounds(
            Power.from_watts(lower), Power.from_watts(upper)
        ),
        exclusion_bounds=None,
    )


async def test_bucket_without_bounds_counts_as_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bucket that gets no bounds for a while stops holding the pools sharing it."""
    monkeypatch.setattr(
        _power_managing_actor, "_FIRST_BOUNDS_TIMEOUT", timedelta(seconds=0.01)
    )
    requests = Broadcast[Request](name="requests")
    request_receiver = requests.new_receiver()
    actor = _actor(EvCharger, requests=requests)
    working = frozenset({ComponentId(1)})
    silent = frozenset({ComponentId(2)})
    pool = working | silent
    algorithm = actor._algorithm
    algorithm.add_pool(pool)
    algorithm.add_pool(working)
    algorithm.update_bounds(
        working,
        SystemBounds(
            timestamp=datetime.now(tz=timezone.utc),
            inclusion_bounds=timeseries.Bounds(Power.zero(), Power.from_watts(100.0)),
            exclusion_bounds=None,
        ),
    )
    algorithm.update_proposal(_proposal(pool, 50.0))
    assert not algorithm.has_had_bounds(pool)

    actor.start()
    tracker = asyncio.create_task(
        actor._track_bounds(
            silent, Broadcast[SystemBounds](name="silent").new_receiver()
        )
    )
    try:
        requests_sent: dict[frozenset[ComponentId], Power | None] = {}
        while len(requests_sent) < 2:
            request = await asyncio.wait_for(request_receiver.receive(), timeout=1.0)
            requests_sent[frozenset(request.component_ids)] = request.power
    finally:
        tracker.cancel()
        await actor.stop()
    assert algorithm.has_had_bounds(pool)
    assert requests_sent == {working: Power.from_watts(50.0), silent: Power.zero()}


async def test_restarted_tracker_keeps_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    """A bounds tracker restarted after an error keeps its bucket's last bounds."""
    monkeypatch.setattr(
        _power_managing_actor, "_FIRST_BOUNDS_TIMEOUT", timedelta(seconds=0.01)
    )
    requests = Broadcast[Request](name="requests")
    request_receiver = requests.new_receiver()
    actor = _actor(EvCharger, requests=requests)
    bucket = frozenset({ComponentId(1)})
    algorithm = actor._algorithm
    algorithm.add_pool(bucket)
    algorithm.update_proposal(_proposal(bucket, 50.0))

    # The tracker fails once after the first bounds are used, so it restarts.
    update_bounds = actor._update_bounds
    failures = [RuntimeError("failed once")]

    def failing_update_bounds(
        bucket: frozenset[ComponentId], bounds: SystemBounds
    ) -> None:
        update_bounds(bucket, bounds)
        if failures:
            raise failures.pop()

    monkeypatch.setattr(actor, "_update_bounds", failing_update_bounds)

    bounds_channel = Broadcast[SystemBounds](name="bounds", resend_latest=True)
    bounds_receiver = bounds_channel.new_receiver()
    await bounds_channel.new_sender().send(_bounds(0.0, 100.0))
    actor.start()
    tracker = asyncio.create_task(
        run_forever(
            lambda: actor._track_bounds(bucket, bounds_receiver),
            interval=timedelta(seconds=0.01),
        )
    )
    try:
        first = await asyncio.wait_for(request_receiver.receive(), timeout=1.0)
        assert first.power == Power.from_watts(50.0)
        # The bounds don't change, so the restarted tracker gets none, and must not
        # count the bucket as having no bounds.
        with pytest.raises(asyncio.TimeoutError):
            request = await asyncio.wait_for(request_receiver.receive(), timeout=0.2)
            pytest.fail(f"Unexpected request after the restart: {request}")
    finally:
        tracker.cancel()
        await actor.stop()
    assert not failures
    assert algorithm.calculate_targets() == {bucket: Power.from_watts(50.0)}


# pylint: disable-next=too-many-locals
async def test_bounds_of_several_buckets_are_used_together(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bounds of several buckets that come together need only one calculation."""
    requests = Broadcast[Request](name="requests")
    request_receiver = requests.new_receiver()
    actor = _actor(EvCharger, requests=requests)
    first = frozenset({ComponentId(1)})
    second = frozenset({ComponentId(2)})
    pool = first | second
    algorithm = actor._algorithm
    algorithm.add_pool(pool)
    algorithm.add_pool(first)
    algorithm.update_proposal(_proposal(pool, 50.0))
    calculations: list[None] = []
    calculate_targets = algorithm.calculate_targets

    def counted_calculate_targets() -> dict[frozenset[ComponentId], Power]:
        calculations.append(None)
        return calculate_targets()

    monkeypatch.setattr(algorithm, "calculate_targets", counted_calculate_targets)

    receivers = []
    for bucket in (first, second):
        channel = Broadcast[SystemBounds](name=f"bounds-{min(bucket)}")
        receivers.append((bucket, channel.new_receiver()))
        await channel.new_sender().send(_bounds(0.0, 100.0))
    actor.start()
    trackers = [
        asyncio.create_task(actor._track_bounds(bucket, receiver))
        for bucket, receiver in receivers
    ]
    try:
        requests_sent: dict[frozenset[ComponentId], Power | None] = {}
        while len(requests_sent) < 2:
            request = await asyncio.wait_for(request_receiver.receive(), timeout=1.0)
            requests_sent[frozenset(request.component_ids)] = request.power
    finally:
        for tracker in trackers:
            tracker.cancel()
        await actor.stop()
    assert requests_sent == {
        first: Power.from_watts(25.0),
        second: Power.from_watts(25.0),
    }
    assert len(calculations) == 1


async def test_report_when_other_pool_changes_it() -> None:
    """A pool gets a report when changes outside its components change its status."""
    actor = _actor(EvCharger)
    low = frozenset({ComponentId(2)})
    high = frozenset({ComponentId(2), ComponentId(3)})
    other = frozenset({ComponentId(3)})
    algorithm = actor._algorithm
    algorithm.add_pool(high)
    algorithm.add_pool(low)
    algorithm.update_bounds(low, _bounds(-100.0, 100.0))
    algorithm.update_bounds(other, _bounds(-100.0, 100.0))
    algorithm.update_proposal(_proposal(low, 30.0))
    algorithm.update_proposal(_proposal(high, 20.0, priority=5, bounds=(-60.0, 60.0)))
    algorithm.calculate_targets()
    reports = Broadcast[_base_classes._Report](name="low")
    report_receiver = reports.new_receiver()
    actor._subscriptions[low] = {1: reports.new_sender()}
    await actor._send_reports({low})
    first = await report_receiver.receive()
    assert first.bounds == timeseries.Bounds(
        Power.from_watts(-100.0), Power.from_watts(100.0)
    )

    # Narrower bounds for the other bucket leave the low pool less room.
    algorithm.update_bounds(other, _bounds(-10.0, 10.0))
    algorithm.calculate_targets()
    await actor._send_reports({other})
    second = await asyncio.wait_for(report_receiver.receive(), timeout=1.0)
    assert second.bounds == timeseries.Bounds(
        Power.from_watts(-70.0), Power.from_watts(70.0)
    )

    # Without changes, the low pool gets no report for the other bucket.
    await actor._send_reports({other})
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(report_receiver.receive(), timeout=0.05)


@pytest.mark.parametrize(
    "component_class, level, cause",
    [
        (EvCharger, logging.INFO, "none of them is usable"),
        (Battery, logging.WARNING, "no data came for them"),
    ],
)
async def test_no_first_bounds_log(  # pylint: disable=too-many-arguments
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    component_class: type[Battery] | type[EvCharger],
    level: int,
    cause: str,
) -> None:
    """A bucket without first bounds is logged at INFO, or at WARNING for batteries.

    EV chargers send no bounds while no EV is plugged in, which is normal.  The
    battery pool sends bounds without inclusion bounds when no battery is usable, so
    for batteries no data came.  Only pools that share the bucket with other buckets
    are named.
    """
    monkeypatch.setattr(
        _power_managing_actor, "_FIRST_BOUNDS_TIMEOUT", timedelta(seconds=0.01)
    )
    actor = _actor(component_class)
    alone = frozenset({ComponentId(1)})
    shared = frozenset({ComponentId(2)})
    actor._algorithm.add_pool(alone)
    actor._algorithm.add_pool(shared)
    actor._algorithm.add_pool(shared | {ComponentId(3)})
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger=_power_managing_actor.__name__):
        for bucket in (alone, shared):
            await _run_until_timeout(actor, bucket)
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (
            level,
            "OverlappingPowerManagingActor: No bounds for component IDs "
            "[ComponentId(1)] after 0:00:00.010000, maybe because "
            f"{cause}.  They take no power until their bounds come.",
        ),
        (
            level,
            "OverlappingPowerManagingActor: No bounds for component IDs "
            "[ComponentId(2)] after 0:00:00.010000, maybe because "
            f"{cause}.  They take no power until their bounds come, and the proposals "
            "of the pools [[ComponentId(2), ComponentId(3)]] use the pools' other "
            "components.",
        ),
    ]
    assert actor._algorithm.has_had_bounds(alone)
    assert actor._algorithm.has_had_bounds(shared)


async def _run_until_timeout(
    actor: _power_managing_actor.OverlappingPowerManagingActor,
    bucket: frozenset[ComponentId],
) -> None:
    """Run a bucket's bounds tracker on a silent channel until it gave up waiting."""
    task = asyncio.create_task(
        actor._track_bounds(
            bucket, Broadcast[SystemBounds](name="silent").new_receiver()
        )
    )
    try:
        async with asyncio.timeout(1.0):
            while not actor._algorithm.has_had_bounds(bucket):
                await asyncio.sleep(0.005)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_failed_release_of_split_bucket_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A split bucket whose bounds tracker fails to stop is logged, and nothing more."""
    proposals = Broadcast[Proposal](name="proposals")
    actor = _actor(EvCharger, proposals)
    started: list[frozenset[ComponentId]] = []

    def add_tracker(bucket: frozenset[ComponentId]) -> None:
        started.append(bucket)
        actor._bounds_trackers[bucket] = _power_managing_actor._BoundsTracker(
            asyncio.create_task(asyncio.sleep(3600.0)),
            typing.cast(typing.Any, None),
            Broadcast[SystemBounds](name=f"bounds-{min(bucket)}").new_receiver(),
        )

    async def failing_release(_: typing.Any) -> None:
        raise RuntimeError("release failed")

    monkeypatch.setattr(actor, "_add_bounds_tracker", add_tracker)
    monkeypatch.setattr(_data_pipeline, "_release_pool", failing_release)
    sender = proposals.new_sender()
    actor.start()
    try:
        with caplog.at_level(logging.ERROR):
            # The pool of component 1 splits the bucket of 1 and 2, so its tracker is
            # stopped.  The pool of component 3 shows that the actor runs on.
            for pool in (
                frozenset({ComponentId(1), ComponentId(2)}),
                frozenset({ComponentId(1)}),
                frozenset({ComponentId(3)}),
            ):
                await sender.send(_proposal(pool, 10.0))
            async with asyncio.timeout(1.0):
                while frozenset({ComponentId(3)}) not in started:
                    await asyncio.sleep(0.005)
    finally:
        await actor.stop()
        for tracker in actor._bounds_trackers.values():
            tracker.task.cancel()
    assert set(started) == {
        frozenset({ComponentId(1), ComponentId(2)}),
        frozenset({ComponentId(1)}),
        frozenset({ComponentId(2)}),
        frozenset({ComponentId(3)}),
    }
    assert [
        record.getMessage()
        for record in caplog.records
        if record.name == _power_managing_actor.__name__
    ] == [
        "OverlappingPowerManagingActor: Failed to stop tracking the bounds of "
        "component IDs [ComponentId(1), ComponentId(2)]"
    ]
