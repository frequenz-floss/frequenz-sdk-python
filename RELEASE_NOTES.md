# Frequenz Python SDK Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- An EV charger gets power only from the pools that it is in. Before, the last power that was set for any pool was shared between all EV chargers.

    - EV chargers stay at 0 W until a power is set for a pool that they are in. If an application relied on the old behavior, replace its pool with one that has all EV chargers that should charge, and propose the power for that pool. For all EV chargers, use `microgrid.new_ev_charger_pool(priority=...)` without `component_ids`. Don't keep the old pool as well, because pools with different sets of EV chargers can't have proposals at the same time if they share any.
    - The powers of separate pools add up. For example, two pools with 11 kW each can now use 22 kW together. Before, all EV chargers together were limited to the last power that was set. If you need a limit for all EV chargers, use one pool for all of them, or split the limit between the pools.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- The power manager for EV chargers no longer fails with a `KeyError` and restarts when setting an EV charger to 0 W fails at the start, before any actor has proposed a power.

- Several EV charger pools without shared chargers no longer overwrite each other's power. Now each pool's power is distributed only to its own chargers. See the upgrading notes.

    Pools that share some chargers, but don't have exactly the same ones, still can't have proposals at the same time. A second pool can set a power only after the proposals of the first one have expired or were withdrawn. Once the second pool sets a power, the power of the first pool doesn't count any more for any of its chargers, not only for the shared ones. The power of the second pool is only for the chargers of the second pool.

    The SDK then doesn't change the last power limit of the chargers that are only in the first pool, while their EV stays plugged in. This limit comes on top of the power of the second pool. If the proposals of the first pool were withdrawn, the limit can be the maximum power of the charger, because EV chargers are reset to it when all proposals are withdrawn. This doesn't happen when the proposals expire.

    An EV that is plugged in at such a charger later gets no power. For each charger, this lasts until a power is set again for a pool that includes it.
