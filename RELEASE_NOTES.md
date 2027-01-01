# Frequenz Python SDK Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- The pool report protocols (`BatteryPoolReport`, `PVPoolReport`, `EVChargerPoolReport` and `SteamBoilerPoolReport`) have a new `allocated_power` property. Classes that implement them, for example fakes in tests, need to add it.

- The SDK now depends on `highspy`, the Python bindings of the HiGHS linear program solver. Only the new power manager for pools that share components uses it (see New Features), but it is always installed. It has binary wheels for the common platforms, for example Linux on x86_64 and aarch64, macOS and Windows. On others, such as 32-bit ARM, pip builds it from source.

    HiGHS sets up a pool of worker threads in each thread that solves, at its first solve there. The new power manager solves in the thread of its event loop and leaves HiGHS's `threads` option at its default, which works with a pool of any size.

    If application code also uses HiGHS in that thread, for example through cvxpy, its solves fail when they ask for a different number of threads than the pool there has. It should leave HiGHS's `threads` option at its default too.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

- A new power manager lets battery pools that control power share only some of their batteries. For example, actor A can control batteries 1 and 2 while actor B controls batteries 2 and 3. With the default power manager, proposals for pools that share only some of their batteries are still not supported.

    The new power manager is experimental and off by default. To use it, pass `allow_overlapping_pools=True` to `microgrid.initialize()`. For now it is used only for batteries, with the `SHIFTING_MATRYOSHKA` algorithm. The other component categories keep using the default power manager. `microgrid.initialize()` raises a `ValueError` when the option is used with `PowerManagerAlgorithm.MATRYOSHKA`.

    It splits the components into buckets of components that belong to exactly the same pools, and calculates a target power for each bucket. Each proposal gets the power closest to its own that is possible while the higher priorities keep theirs. See the microgrid module documentation for the rules.

    With the new power manager:

    - A battery pool whose component IDs include some, but not all, of the batteries behind an inverter can't control power, because the batteries behind an inverter are controlled together. Its `propose_power`, `propose_charge`, `propose_discharge` and `power_status` raise a `ValueError`; its metrics still work.
    - `power_distribution_results` streams a result for each bucket of the pool. When other pools share some of the pool's components, a bucket is only a part of the pool.
    - When no component of a bucket is usable, but some keep running, their measured power counts in the totals and bounds of the bucket's pools, so the other buckets make up for it. This doesn't work for a component that sends data as usual, but whose power requests fail, while no other component of its bucket works.
    - A proposal sent before its components have bounds is kept and used once its pool is in use (see the next point), instead of being ignored.
    - A new pool gets its first report, and its proposals are used, once the power manager has bounds for all new buckets, including those that the new pool makes of older pools. This can take up to 5 seconds after the last new pool was added. The other pools work as before in that time.
    - Pools with proposals that share components, also through other such pools, have one `PowerManager allocations` log line together. It shows the power that each actor got for its pool, before exclusion bounds are applied, and the target power of each bucket. For a bucket without usable components, it shows the power measured on it instead. It is logged when one of these target powers changed, and a proposal sets a power or a measured power counts, but never for status reports.

- Pool reports have a new `allocated_power`, the part of the target power that is set for the actor's own proposal. It is the power before exclusion bounds are applied, so it can differ from what is set. When other actors propose for the same pool with the same priority, it is the total for all of them. Only the new power manager sets it; with the default power manager it is always `None`.

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->
