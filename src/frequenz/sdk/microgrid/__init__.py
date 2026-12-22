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

With the power manager for pools that share components, pools that control
power can share components.  It is experimental and off by default: to use it,
pass `allow_overlapping_pools=True` to `microgrid.initialize()`.  The default
power manager doesn't support proposals for pools that share components.

For example, a trading actor can control batteries 1 and 2 while a peak shaving
actor controls batteries 2 and 3.  The power manager then splits the components
into buckets of components that belong to exactly the same pools, here `{1}`,
`{2}` and `{3}`, and calculates a target power for each bucket:

 - With `SHIFTING_MATRYOSHKA`, the default algorithm for batteries, the powers
   of the proposals add up.  A proposal moves its power away from the powers
   closest to 0 W that keep all bounds.

   It moves it first in the buckets where lower priority proposals want power
   only in the other direction.  Then it moves it in the buckets that no lower
   priority proposal wants.  Last, it moves it in the buckets that lower
   priority proposals want in the same direction, even if others want them in
   the other direction.  If that breaks any bounds, the nearest powers that keep
   them are used.

   Then each proposal's power is spread over its buckets again, in proportion to
   the room the others leave.  This never makes some batteries charge from
   others more than the first spread did.

   The highest priority proposal gets as much of its power as its bounds allow,
   but a lower priority proposal can get less than it could.  For example, a
   bucket that lower priority proposals want only in the other direction is
   filled first, whatever their priority.  So a new proposal at the lowest
   priority can take room that a proposal between them needed.

 - With `MATRYOSHKA`, the algorithm for PV inverters, EV chargers and steam
   boilers, and for batteries when chosen in `microgrid.initialize()`, the power
   of a bucket belongs to the lowest priority proposal with a power that covers
   it.  A proposal that is overridden in some of its buckets puts only the rest
   of its power into its other buckets, so that its pool's total stays at the
   proposed power where the bounds allow.

   The bounds of higher priorities are kept whenever they can be.  A proposal
   gets the power closest to its own that keeps the bounds above it, given the
   powers of the higher priority proposals.  A proposal that is overridden waits
   for the lower priority proposals that override it, and then also keeps the
   bounds they kept.  These include the bounds of the proposals between them,
   even for buckets that the overriding proposal doesn't set.

   For example, with PV inverters 1 and 2 in a pool, a 0 W proposal for inverter
   2 alone at the lowest priority and a proposal with only bounds, of -10 kW to
   0 W, for inverter 1 alone at a middle priority leave a high priority proposal
   for the pool only -10 kW to 0 W, all in inverter 1.

   When the powers of higher priorities leave no way to keep some bounds, the
   total of their buckets goes as close to them as it can.  The bounds reported
   to a pool are those its power can take if no lower priority overrides any of
   its buckets.

 - The bounds of a proposal limit the total power of all of its pool's buckets.
   With `SHIFTING_MATRYOSHKA`, they limit it for the proposal itself and the
   proposals with lower priorities.  With `MATRYOSHKA`, as for a single pool,
   they limit it for the proposals with lower priorities.  When a lower priority
   proposal sets some of the pool's buckets, they also limit the proposal
   itself.

 - With `SHIFTING_MATRYOSHKA`, bounds outside the range that higher priorities
   leave are moved to the nearest edge of that range, as for a single pool.
   Buckets that no proposal has put power in yet count at their power closest
   to 0 W.

   A proposal for which the bounds of higher priorities leave no power is not
   used at all, instead of being moved to the nearest power.  This can happen to
   a proposal for part of a pool with bounds, because the pool's other buckets
   count at their power closest to 0 W until a proposal puts power in them.

   A proposal's power can go in opposite directions in its buckets, to keep the
   bounds of a higher priority.  For example, when a higher priority proposal
   for battery 1 alone limits it to 30 W to 60 W, a 0 W proposal for batteries
   1 and 2 sets battery 1 to 30 W and battery 2 to -30 W.

 - With `MATRYOSHKA`, when a proposal's bounds can't be kept together with the
   bounds of higher priorities, the lower priority proposals that cover any of
   its buckets are not used at all.

 - As for a single pool, a bucket that no proposal sets a power for stays at
   0 W when the default power is zero, even outside the bounds.  With
   `MATRYOSHKA`, these buckets count at 0 W when the bounds of the pools they
   are not in are checked, unless that would let a proposal be used that sets
   one of them.

 - With `SHIFTING_MATRYOSHKA`, exclusion bounds are applied last, and the other
   buckets of the same proposal make up for the change.

 - With `MATRYOSHKA`, exclusion bounds are applied to each proposal's power as
   it is spread over its buckets, and the other buckets of the same proposal
   make up for the change.  As for a single pool, bounds that are entirely
   inside the exclusion bounds are ignored.  A default power is not moved out of
   the exclusion bounds in a bucket whose proposals are all for pools of just
   that bucket.

 - With both, when only powers inside exclusion bounds could keep the bounds,
   the bounds can be broken.  With `MATRYOSHKA`, a warning names a proposal
   whose pool's total ends up outside its bounds, but only when the total is
   further from them than the higher priorities, the components' bounds, the
   buckets that stay at 0 W and its own power had put it before any lower
   priority proposal got its power.

   This is best effort and can miss broken bounds, for example bounds that are
   ignored, whose proposal is not used, that can't be kept with the bounds of
   higher priorities, or that are for a single bucket and don't narrow the
   bounds that its components and the higher priorities for that bucket alone
   leave.

 - Proposals with the same priority are used as if the one with the greater
   source ID, in string order, and then the one with the greater component IDs,
   had the higher priority.  The report for a priority shows the bounds before
   all proposals of that priority.

 - A bucket that no proposal covers is not controlled.  When the last proposal
   for a bucket is withdrawn, the bucket gets the default power of its
   components, within its bounds, if it has inclusion bounds.  A new bucket that
   has no bounds yet, after a split, gets it when its first bounds come, if they
   have inclusion bounds.

 - When the last proposal for a bucket expires, nothing is sent, as with the
   default power manager.  The components keep the last power that was set,
   until it expires in the microgrid service or a later calculation changes it.
   The reports don't count that power in their target power.

 - A proposal waits until all of its pool's buckets have bounds.  When a new
   pool splits a bucket, the pools with components in it wait for the bounds of
   the new buckets.  A pool with proposals that shares a bucket with a waiting
   pool that has proposals waits with it, and so on through any number of such
   pools.

   Meanwhile, the components of all waiting pools keep their last target power.
   The reports for these pools, and for any pool that shares a bucket with a
   waiting pool that has proposals, keep their last bounds.  If there was no
   report for a pool and priority before, its report has no bounds until the
   wait ends.

   A bucket that has no bounds after 5 seconds counts as having none, so it
   takes no power.

   A bucket whose components all stop being usable, for example because they
   report errors or stop sending data, also counts as having no bounds.  It
   takes no power, and the proposals of its pools use their other buckets, until
   one of its components is usable again.

The report from `power_status` gives the target power of all of the pool's
buckets, so it includes the power of other pools in the shared components.

Its `allocated_power` is the total power set for the pool's proposals with the
actor's priority.  That is the part of the target power that the actor's own
proposal gets, unless other actors propose for the same pool with the same
priority: then it is the total for all of them.  With `SHIFTING_MATRYOSHKA`, it
is the power before the target powers are moved out of exclusion bounds.

Its bounds are what the actor can use, given the proposals of higher priority
actors.

With `SHIFTING_MATRYOSHKA`, higher priority proposals fill their buckets in an
order that depends on the direction of the power that lower priority proposals
want, so the room they leave for an actor can depend on the direction of its own
proposal.  The reported bounds cover both directions: they reach from the lowest
to the highest power the pool can get in either direction, or with its current
proposals.

With `SHIFTING_MATRYOSHKA`, the power an actor gets is within its bounds unless
another pool has a proposal with the same priority: the bounds for a priority are
those before all of its proposals, and that proposal can come first and change
the room that is left.  Proposing exactly a bound doesn't always get it, mostly
when both bounds are on the same side of 0 W.

With this power manager, a battery pool can control power only if it has either
all or none of the batteries behind an inverter, because the batteries behind an
inverter are controlled together.  Other battery pools can still be used for
their metrics, but their `propose_power`, `propose_charge`, `propose_discharge`
and `power_status` raise a `ValueError`.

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
remaining proposals set.  The default powers are:

| component category | default power (according to Passive Sign Convention) |
|--------------------|------------------------------------------------------|
| Batteries          | Zero                                                 |
| PV                 | Max production (Min power according to PSC)          |
| EV Chargers        | Max consumption (Max power according to PSC)         |
| Steam Boilers      | Zero                                                 |

When there are proposals but none of them sets a power, the components get their
default power, within the bounds set by the proposals.  A default power of zero stays
zero, even when it is outside those bounds.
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
            share components, which is experimental.  See the
            [pools that share components][frequenz.sdk.microgrid--pools-that-share-components]
            section.
    """  # noqa: E501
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
