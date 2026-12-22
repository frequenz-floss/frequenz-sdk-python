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

- Pool reports have a new `allocated_power`, the part of the target power that is set for the actor's own proposal. It is the power before exclusion bounds are applied, so it can differ from what is set. When other actors propose for the same pool with the same priority, it is the total for all of them. Only the new power manager sets it; with the default power manager it is always `None`.

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->
