# License: MIT
# Copyright © 2022 Frequenz Energy-as-a-Service GmbH

"""A {{glossary("microgrid")}} is a local electrical grid that connects a set of
electrical components together.  They are often built around a passive power consumer,
to supplement the electricity consumed from the {{glossary("grid", "public grid")}} with
on-site power generation or storage systems.

Microgrids can also function in {{glossary("island", "island-mode")}}, without a grid
connection, or without a local power consumer, but they have to have at least one of the
two, to be meaningful.

## Frequenz SDK Microgrid Model

The SDK aims to provide an abstract model of the microgrid that enables high-level
interactions with {{glossary("component", "microgrid components")}}, without having to
worry about (or even be aware of) location-specific details such as:

- where the {{glossary("meter", "meters")}} are placed,
- how many {{glossary("battery", "batteries")}},
- whether there's a grid connection or a passive consumer,
- what models the {{glossary("inverter", "inverters")}} are, etc.
- whether components are having downtimes, because {{glossary("metric", "metrics")}} and
  limits get adjusted automatically when components are having downtimes.

Users of the SDK can develop applications around this interface once and deploy
anywhere, and the SDK will take care of translating the requests and instructions to
correspond to the specific microgrid configurations.

``` mermaid
flowchart LR

subgraph Left[Measurements only]
direction LR
  grid["Grid Connection Point"]
  consumer["Consumer"]
  pv["PV Arrays"]
  chp["CHP"]
end

junction(( ))

subgraph Right[Measurements and control]
direction LR
  bat["Batteries"]
  ev["EV Chargers"]
end

grid --- junction
consumer --- junction
pv --- junction
chp --- junction

junction --- bat
junction --- ev
```

## Grid

This refers to a microgrid's {{glossary("grid-connection-point")}}.  The power flowing
through this connection can be streamed through
[`grid_power`][frequenz.sdk.timeseries.grid.Grid.power].

In locations without a grid connection point, this method remains accessible, and
streams zero values.

## Consumer

This is the main power consumer at the site of a microgrid, and often the
{{glossary("load")}} the microgrid is built to support.  The power drawn by the consumer
is available through [`consumer_power`][frequenz.sdk.timeseries.consumer.Consumer.power]

In locations without a consumer, this method streams zero values.

## Producers: PV Arrays, CHP

The total CHP production in a site can be streamed through
[`chp_power`][frequenz.sdk.timeseries.logical_meter.LogicalMeter.chp_power].  PV Power
is available through the PV pool described below.  And total producer power is available
through [`microgrid.producer().power`][frequenz.sdk.timeseries.producer.Producer.power].

As is the case with the other methods, if PV Arrays or CHPs are not available in a
microgrid, the corresponding methods stream zero values.

## PV Arrays

The total PV power production is available through
[`pv_pool`][frequenz.sdk.microgrid.new_pv_pool]'s
[`power`][frequenz.sdk.timeseries.pv_pool.PVPool.power].  The PV pool by default uses
all PV inverters available at a location, but PV pool instances can be created for
subsets of PV inverters if necessary, by specifying the inverter ids.

The `pv_pool` also provides available power bounds through the
[`power_status`][frequenz.sdk.timeseries.pv_pool.PVPool.power_status] method.

The `pv_pool` also provides a control method
[`propose_power`][frequenz.sdk.timeseries.pv_pool.PVPool.propose_power], which accepts
values in the {{glossary("psc", "Passive Sign Convention")}} and supports only
production.


## Batteries

The total Battery power is available through the
[`battery_pool`][frequenz.sdk.microgrid.new_battery_pool]'s
[`power`][frequenz.sdk.timeseries.battery_pool.BatteryPool.power].  The battery pool by
default uses all batteries available at a location, but battery pool instances can be
created for subsets of batteries if necessary, by specifying the battery ids.

The `battery_pool` also provides
[`soc`][frequenz.sdk.timeseries.battery_pool.BatteryPool.soc],
[`capacity`][frequenz.sdk.timeseries.battery_pool.BatteryPool.capacity],
[`temperature`][frequenz.sdk.timeseries.battery_pool.BatteryPool.temperature] and
available power bounds through the
[`power_status`][frequenz.sdk.timeseries.battery_pool.BatteryPool.power_status] method.

The `battery_pool` also provides control methods
[`propose_power`][frequenz.sdk.timeseries.battery_pool.BatteryPool.propose_power] (which
accepts values in the {{glossary("psc", "Passive Sign Convention")}} and supports both
charging and discharging), or through
[`propose_charge`][frequenz.sdk.timeseries.battery_pool.BatteryPool.propose_charge], or
[`propose_discharge`][frequenz.sdk.timeseries.battery_pool.BatteryPool.propose_discharge].

## EV Chargers

The [`ev_charger_pool`][frequenz.sdk.microgrid.new_ev_charger_pool] offers a
[`power`][frequenz.sdk.timeseries.ev_charger_pool.EVChargerPool.power] method that
streams the total power measured for all the {{glossary("ev-charger", "EV Chargers")}}
at a site.

The `ev_charger_pool` also provides available power bounds through the
[`power_status`][frequenz.sdk.timeseries.ev_charger_pool.EVChargerPool.power_status]
method.


The `ev_charger_pool` also provides a control method
[`propose_power`][frequenz.sdk.timeseries.ev_charger_pool.EVChargerPool.propose_power],
which accepts values in the {{glossary("psc", "Passive Sign Convention")}} and supports
only charging.

## Steam Boilers

The [`steam_boiler_pool`][frequenz.sdk.microgrid.new_steam_boiler_pool] offers a
[`power`][frequenz.sdk.timeseries.steam_boiler_pool.SteamBoilerPool.power] method that
streams the total power measured for all the steam boilers at a site.

The `steam_boiler_pool` also provides available power bounds through the
[`power_status`][frequenz.sdk.timeseries.steam_boiler_pool.SteamBoilerPool.power_status]
method.

The `steam_boiler_pool` also provides a control method
[`propose_power`][frequenz.sdk.timeseries.steam_boiler_pool.SteamBoilerPool.propose_power],
which accepts values in the {{glossary("psc", "Passive Sign Convention")}} and supports
only consumption.

# Component pools

The SDK provides a unified interface for interacting with sets of Batteries, EV
chargers, PV arrays and steam boilers, through their corresponding `Pool`s.

* [Battery pool][frequenz.sdk.microgrid.new_battery_pool]
* [EV charger pool][frequenz.sdk.microgrid.new_ev_charger_pool]
* [PV pool][frequenz.sdk.microgrid.new_pv_pool]
* [Steam boiler pool][frequenz.sdk.microgrid.new_steam_boiler_pool]

All of them provide support for streaming aggregated data and for setting the
power values of the components.

## Streaming component data

All pools have a `power` property, which is a
[`Formula`][frequenz.sdk.timeseries.formulas.Formula] that can

- provide a stream of resampled power values, which correspond to the sum of the
power measured from all the components in the pool together.

- be composed with other power streams to for composite formulas.

In addition, the battery pool has some additional properties that can be used as
streams for metrics specific to batteries:
[`soc`][frequenz.sdk.timeseries.battery_pool.BatteryPool.soc],
[`capacity`][frequenz.sdk.timeseries.battery_pool.BatteryPool.capacity] and
[`temperature`][frequenz.sdk.timeseries.battery_pool.BatteryPool.temperature].

## Setting power

All pools provide a `propose_power` method for setting power for the pool.  This
would then be distributed to the individual components in the pool, using an
algorithm that's suitable for the category of the components.  For example, when
controlling batteries, power could be distributed based on the `SoC` of the
individual batteries, to keep the batteries in balance.

### How to work with other actors

If multiple actors are trying to control (by proposing power values) the same
set of components, the power manager will aggregate their desired power values,
while considering the priority of the actors and the bounds they set, to
calculate the target power for the components.

The final target power can be accessed using the receiver returned from the
[`power_status`][frequenz.sdk.timeseries.battery_pool.BatteryPool.power_status]
method available for all pools, which also streams the bounds that an actor
should comply with, based on its priority.

### Pools that share components

By default, pools can't control power when they share only some of their
components.  The power manager for pools that share components allows it for
batteries.  It is experimental: to use it, pass `allow_overlapping_pools=True` to
`microgrid.initialize()`.

For now it is used only for batteries, with the `SHIFTING_MATRYOSHKA` algorithm.
The other component categories keep using the default power manager.
`microgrid.initialize()` raises a `ValueError` when the option is used with
`PowerManagerAlgorithm.MATRYOSHKA`.

For example, actor A can control batteries 1 and 2 while actor B controls batteries
2 and 3.  The power manager splits the components into buckets.  A bucket is a set
of components that belong to exactly the same pools, here `{1}`, `{2}` and `{3}`.
Each bucket gets its own target power.  Only pools that propose power or use
`power_status` count here, and they count until the application ends.

The sections below describe how proposals for the same components work together.
This section describes what is different when pools share only some components.

#### How powers are combined

The powers of the proposals add up.  From the highest priority down, each proposal
gets the power closest to its own that is possible while the higher priorities keep
theirs.  A lower priority can move the power of a higher one to other buckets,
but it can't change how much power the higher one gets.

For example, actor A has the higher priority, and actor B wants all the power that
batteries 2 and 3 can take.  Then the power of actor A goes to battery 1, as far as
it fits there.

Where there is a choice, the power is split as evenly as possible, relative to
what each bucket can take.

Give the actors different priorities.  Between proposals with the same priority,
the one with the greater source ID counts as the higher one.  The source ID starts
with the `name` of the pool, or is random without a name.

#### Bounds

The bounds of a proposal apply to all of its pool's buckets together, not to each
bucket.  They limit the power of the proposal together with those of the lower
priorities.

Bounds that are completely outside the range that the higher priorities leave are
moved to the nearest edge of that range.  If the bounds of several proposals still
leave no power for a lower priority, its proposal is not used, and a warning in the
log names it.  The same happens to a proposal whose lower bound is above its upper
bound.

A proposal can charge some batteries and discharge others when the bounds need it.
For example, batteries 1 and 2 can each take up to 100 kW in both directions, and a
higher priority limits battery 1 to 30 kW to 60 kW.  Then a proposal of 0 W for both
sets battery 1 to 30 kW and battery 2 to -30 kW.

Exclusion bounds are applied last, and don't make some batteries charge others.
For example, the same two batteries are in different buckets, and each has exclusion
bounds of -10 kW to 10 kW.  Then a proposal of 4 kW for both sets them to 0 kW, not
to 14 kW and -10 kW, and one of 6 kW sets one of them to 10 kW.

Only the bounds of the batteries and those of the highest priority are more important
than this rule.

When exclusion bounds leave no way to keep all other powers and bounds, the lowest
priorities give way first.  A warning in the log names the proposals whose bounds
are not kept.  As with the default power manager, there is no warning when the
proposals cover only one bucket.

#### New pools and missing bounds

A new pool can split the buckets of other pools.  All new buckets need bounds first,
for which the power manager waits for up to 5 seconds.  Meanwhile, the other pools
work as before.  The new pool gets no reports yet, and its proposals are used once
the bounds are there.

When more new pools come in that time, they all wait until each of them is ready, up
to 5 seconds after the last one.

A bucket with proposals gets 0 W while it has no bounds after that time, or while
none of its components is usable.  The proposals then use the other buckets of their
pools.

Components that are not usable can keep running, for example at their last power.  When
a bucket has no usable component, the power measured on it counts in the totals and
bounds of its pools, so the other buckets make up for it whenever it changes.  They also
do that when a proposal has only bounds, as far as it takes to keep these.  A proposal
for a pool without any usable component sets no power, and its bounds are not used.

There is one exception.  A component that sends data as usual, but whose power requests
fail, counts as usable while no other component of its bucket works.  Then nothing makes
up for the power that it doesn't follow.

#### Reports

The report from `power_status` is different from that of a single pool:

 - The target power is for all of the pool's components, so it includes the power
   that other pools set in the shared ones.  It also includes the power measured on
   buckets without usable components, unless none of the pool's components is usable.
 - `allocated_power` is the part that is set for the actor's own proposal.  It is
   the power before exclusion bounds are applied, so it can differ from what is set.
 - The bounds are what the higher priorities leave.  Other proposals with the same
   priority are not counted.  A power within the bounds is not always set: a
   proposal with the same priority can use the room first, and exclusion bounds can
   move it.

#### Batteries that share an inverter

The batteries behind an inverter are controlled together.  With this power manager,
a battery pool that has some, but not all, of the batteries behind an inverter can't
control power.  Its `propose_power`, `propose_charge`, `propose_discharge` and
`power_status` raise a `ValueError`.  Its metrics still work.

### Working with other actors to control Batteries

This section describes the details of the power manager's reconciliation
algorithm for controlling batteries.

#### Adding the power proposals of individual actors

When an actor A calls the `propose_power` method with a power, the proposed
power of the lower priority actor will get added to actor A's power.  This works
as follows:

 - the lower priority actor would see bounds shifted by the power proposed by
   actor A.
 - After lower priority actor B sets a power in its shifted bounds, it will get
   shifted back by the power set by actor A.

This has the effect of adding the powers set by actors A and B.

*Example 1*: Battery bounds available for use: -100kW to 100kW

| Actor | Priority | Available Bounds | Requested Bounds | Requested Power | Adjusted Power | Aggregate Power |
|------:|---------:|-----------------:|-----------------:|----------------:|---------------:|----------------:|
|     A |        3 |  -100kW .. 100kW |             None |            20kW |           20kW |            20kW |
|     B |        2 |   -120kW .. 80kW |             None |            50kW |           50kW |            70kW |
|     C |        1 |   -170kW .. 30kW |             None |            50kW |           30kW |           100kW |
|       |          |                  |                  |                 |   target power |           100kW |

1. Actor A sees the full system: Available Bounds = `-100kW .. 100kW`.  It
   proposes a power of `20kW`, but no bounds.

2. This becomes the operating point for actor B, so actor B sees bounds shifted
   by A's proposal = `-120kW .. 80kW`.  It can operate only in this range.

3. Actor B proposes a power of `50kW` on this shifted range, and if this is
   applied on to the original bounds (aka shift the bounds back to the original
   range), it would be `20kW + 50kW = 70kW`.

4. So Actor C sees bounds shifted by `70kW` from the original bounds, and sets
   `50kW` on this shifted range, but it can't exceed `30kW`, so its request gets
   limited to 30kW.

5. Shifting this back by `70kW`, the target power is calculated to be `100kW`.

Irrespective of what any actor sets, the final power won't exceed the available
battery bounds.

*Example 2*:

| Actor | Priority | Available Bounds | Requested Bounds | Requested Power | Adjusted Power | Aggregate Power |
|------:|---------:|-----------------:|-----------------:|----------------:|---------------:|----------------:|
|     A |        3 |  -100kW .. 100kW |             None |            20kW |           20kW |            20kW |
|     B |        2 |   -120kW .. 80kW |             None |           -20kW |          -20kW |             0kW |
|       |          |                  |                  |                 |   target power |             0kW |

Actors with exactly opposite requests cancel each other out.

#### Limiting bounds for lower priority actors

When an actor A calls the `propose_power` method with bounds (either both lower
and upper bounds or at least one of them), lower priority actors will see their
(shifted) bounds restricted and can only propose power values within that range.

*Example 1*: Battery bounds available for use: -100kW to 100kW

| Actor | Priority | Available Bounds | Requested Bounds | Requested Power | Adjusted Power | Aggregate Power |
|------:|---------:|-----------------:|-----------------:|----------------:|---------------:|----------------:|
|     A |        3 |  -100kW .. 100kW |   -20kW .. 100kW |            50kW |           50kW |            50kW |
|     B |        2 |    -70kW .. 50kW |     -90kW .. 0kW |           -10kW |          -10kW |            40kW |
|     C |        1 |    -60kW .. 10kW |             None |           -20kW |          -20kW |            20kW |
|       |          |                  |                  |                 |   target power |            20kW |

1. Actor A with the highest priority has the entire battery bounds available to
   it.  It sets limited bounds of `-20kW .. 100kW`, and proposes a power of
   `50kW`.

2. Actor B's operating point is now `50kW`.  So, Actor B sees Actor A's limit of
   `-20kW..100kW` shifted by `50kW` as `-70kW..50kW`, and can only operate
   within this range.

3. Actor B tries to limit the bounds of actor C to `-90kW .. 0kW`, but it
   doesn't have access to that full range and can only operate in the
   `-70kW .. 50kW` range, so its specified bounds get restricted to
   `-70kW .. 0kW`.

4. Actor C sees this as `-60kW .. 10kW`, because it gets shifted by Actor B's
   proposed power of `-10kW`.

5. Actor C proposes a power within its bounds and the proposals of all the actors
   are added to get the target power.

*Example 2*:

| Actor | Priority | Available Bounds | Requested Bounds | Requested Power | Adjusted Power | Aggregate Power |
|------:|---------:|-----------------:|-----------------:|----------------:|---------------:|----------------:|
|     A |        3 |  -100kW .. 100kW |   -20kW .. 100kW |            50kW |           50kW |            50kW |
|     B |        2 |    -70kW .. 50kW |     -90kW .. 0kW |           -90kW |          -70kW |           -20kW |
|       |          |                  |                  |                 |   target power |           -20kW |

When an actor requests a power that's outside its available bounds, the closest
available power is used.

#### Comprehensive example

Battery bounds available for use: -100kW to 100kW

| Priority |  Available Bounds | Requested Bounds | Requested Power | Adjusted Power | Aggregate Power |
|---------:|------------------:|-----------------:|----------------:|---------------:|----------------:|
|        7 | -100 kW .. 100 kW |             None |           10 kW |          10 kW |           10 kW |
|        6 |  -110 kW .. 90 kW | -110 kW .. 80 kW |           10 kW |          10 kW |           20 kW |
|        5 |  -120 kW .. 70 kW | -100 kW .. 80 kW |           80 kW |          70 kW |           90 kW |
|        4 |   -170 kW .. 0 kW |             None |         -120 kW |        -120 kW |          -30 kW |
|        3 |  -50 kW .. 120 kW |             None |           60 kW |          60 kW |           30 kW |
|        2 |  -110 kW .. 60 kW |  -40 kW .. 30 kW |           20 kW |          20 kW |           50 kW |
|        1 |   -60 kW .. 10 kW |  -50 kW .. 40 kW |           25 kW |          10 kW |           60 kW |
|        0 |    -60 kW .. 0 kW |             None |           12 kW |           0 kW |           60 kW |
|       -1 |    -60 kW .. 0 kW | -40 kW .. -10 kW |          -10 kW |         -10 kW |           50 kW |
|          |                   |                  |                 |   Target Power |           50 kW |

### Working with other actors to control PV inverters and EV chargers

The power manager reconciles power proposals for PV inverters and EV chargers
similarly to batteries, but with one key difference:

There is no shifting of operating point between actors, and the powers are not
added together.

Higher priority actors can strictly limit the bounds available to lower priority
actors, but the power proposals by lower priority actors take precedence, as
long as they are within the bounds set by higher priority actors.

This is because PV inverters can only produce power (negative power according to
the PSC), and EV chargers can only consume power (positive power according to
the PSC), and shifting bounds would make ranges available to actors that a PV
inverter or EV charger can't operate in.

*A PV pool Example*

| Actor | Priority | Available Bounds | Requested Bounds | Requested Power | Adjusted Power |
|------:|---------:|-----------------:|-----------------:|----------------:|---------------:|
|     A |        4 |     -100kW .. 0W |     -90kW .. 0kW |           -20kW |          -20kW |
|     B |        3 |     -90kW .. 0kW |   -75kW .. -20kW |           -50kW |          -50kW |
|     C |        2 |   -75kW .. -20kW |             None |          -100kW |          -75kW |
|     D |        1 |   -75kW .. -20kW |   -60kW .. -60kW |           -60kW |          -60kW |
|     E |        0 |   -60kW .. -60kW |             None |           -20kW |          -60kW |
|       |          |                  |                  |     Final Power |          -60kW |

1. Actor A with the highest priority has access to the entire range of the PV
   inverters.  In this case `-100kW .. 0W`.

2. It wants to limit production to a maximum of `-90kW`, so it sets bounds of
   `-90kW .. 0W`.  It also proposes a power of `-20kW`.  If there are no lower
   priority actors, that power will get set to the inverters.  But here, it gets
   *overridden* by lower priority actors.

3. Actor B limits the bounds further, and proposes its preferred power.

4. Actor C proposes `-100kW`, which is outside of what Actor B has allowed, so it
   gets clamped to `-75kW`, which is the closest Actor C can get to its requested
   power in its available range of `-75kW .. -20kW`.

5. Actor D wants exactly `-60kW`, so it clamps the bounds to `-60kW .. -60kW`, and
   sets `-60kW`, making sure Actor E or other lower priority actors can't change
   the power further.


## Withdrawing power proposals

An actor can withdraw its power proposal by calling `propose_power` with `None`
target_power and `None` bounds (which are the default anyway).  As soon as an actor
calls `pool.propose_power(None)`, its proposal is dropped and the target power is
recalculated and the component powers are updated.

When all the proposals for a pool are withdrawn, the components get reset to their
default powers immediately.  With the power manager for pools that share components,
components that another pool still has a proposal for get the power that the
remaining proposals set.  A new pool that still waits for bounds doesn't count here.
The default powers are:

| component category | default power (according to Passive Sign Convention) |
|--------------------|------------------------------------------------------|
| Batteries          | Zero                                                 |
| PV                 | Max production (Min power according to PSC)          |
| EV Chargers        | Max consumption (Max power according to PSC)         |
| Steam Boilers      | Zero                                                 |

When there are proposals but none of them sets a power, the components get their
default power, within the bounds set by the proposals.  If the available powers are all
outside those bounds, the components get the closest available power.  If only powers
inside the exclusion bounds are left, they get zero.  The bounds set by the proposals
don't change a default power of zero.
"""  # noqa: D205, D400, E501

from datetime import timedelta

from frequenz.microgrid_component_graph import ComponentGraphConfig, FormulaOverrides

from ..timeseries._resampling._config import (
    ResamplerConfig,
    ResamplerConfig2,
    ResamplerConfig3,
)
from . import _data_pipeline, connection_manager
from ._data_pipeline import (
    consumer,
    frequency,
    grid,
    logical_meter,
    new_battery_pool,
    new_ev_charger_pool,
    new_pv_pool,
    new_steam_boiler_pool,
    producer,
    voltage_per_phase,
)
from ._example_resampler_config import EXAMPLE_RESAMPLER_CONFIG
from ._power_managing import PowerManagerAlgorithm
from ._resampling_functions import latest_window_mean


async def initialize(  # pylint: disable=too-many-arguments
    server_url: str,
    resampler_config: ResamplerConfig3 | ResamplerConfig2 | ResamplerConfig,
    *,
    api_power_request_timeout: timedelta = timedelta(seconds=5.0),
    # pylint: disable-next: line-too-long
    battery_power_manager_algorithm: PowerManagerAlgorithm = PowerManagerAlgorithm.SHIFTING_MATRYOSHKA,  # noqa: E501
    component_graph_config: ComponentGraphConfig | None = None,
    allow_overlapping_pools: bool = False,
) -> None:
    """Initialize the microgrid connection manager and the data pipeline.

    The resampler configuration decides how the data of all the microgrid
    timeseries is resampled, for example the data of component pools, formulas and
    the grid.

    Applications that control a microgrid can use
    [`EXAMPLE_RESAMPLER_CONFIG`][frequenz.sdk.microgrid.EXAMPLE_RESAMPLER_CONFIG] as
    a baseline for their configuration. Its documentation explains why it uses
    those values.

    Args:
        server_url: The location of the microgrid API server in the form of a URL.
            The following format is expected: `grpc://hostname{:port}{?ssl=ssl}`,
            where the port should be an int between `0` and `65535` (defaulting to
            `9090`) and ssl should be a boolean (defaulting to false). For example:
            `grpc://localhost:1090?ssl=true`.
        resampler_config: Configuration for the resampling actor.
        api_power_request_timeout: Timeout to use when making power requests to
            the microgrid API.  When requests to components timeout, they will
            be marked as blocked for a short duration, during which time they
            will be unavailable from the corresponding component pools.
        battery_power_manager_algorithm: The power manager algorithm to use for
            batteries.
        component_graph_config: The configuration for building the component
            graph.  Use it, for example, to make the per-category formulas
            (like the battery or PV formulas) read from the meter first
            (`prefer_meters_in_component_formulas`), or to set per-formula
            overrides through `FormulaOverrides`.  When `None`, the library's
            default configuration is used.
        allow_overlapping_pools: Whether to use the power manager for pools that
            share components, which is experimental.  It is used only for
            batteries.  See the
            [pools that share components][frequenz.sdk.microgrid--pools-that-share-components]
            section.

    Raises:
        ValueError: If `allow_overlapping_pools` is used with
            `PowerManagerAlgorithm.MATRYOSHKA`.
    """  # noqa: E501
    if (
        allow_overlapping_pools
        and battery_power_manager_algorithm
        is not PowerManagerAlgorithm.SHIFTING_MATRYOSHKA
    ):
        raise ValueError(
            "`allow_overlapping_pools` can't be used with "
            f"{battery_power_manager_algorithm} yet."
        )
    await connection_manager.initialize(
        server_url,
        component_graph_config=component_graph_config,
    )
    await _data_pipeline.initialize(
        resampler_config,
        api_power_request_timeout=api_power_request_timeout,
        battery_power_manager_algorithm=battery_power_manager_algorithm,
        allow_overlapping_pools=allow_overlapping_pools,
    )


__all__ = [
    "ComponentGraphConfig",
    "EXAMPLE_RESAMPLER_CONFIG",
    "FormulaOverrides",
    "PowerManagerAlgorithm",
    "initialize",
    "latest_window_mean",
    "consumer",
    "grid",
    "frequency",
    "logical_meter",
    "new_battery_pool",
    "new_ev_charger_pool",
    "new_pv_pool",
    "new_steam_boiler_pool",
    "producer",
    "voltage_per_phase",
]
