# Frequenz Python SDK Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- PV and steam boiler pools don't keep their last bounds any more when none of their components is usable. In the `power_status` reports, `bounds` is then `None`, and `system_power_bounds` sends one `SystemBounds` with `inclusion_bounds` and `exclusion_bounds` set to `None`. As before, `system_power_bounds` sends nothing until the pool has bounds for the first time.

    - Check these bounds for `None` before you use their `lower` or `upper`. `None` means that no power is available.
    - While a pool has no bounds, the power manager keeps the proposals that it has until they expire. As long as there is at least one, actors can update their proposals and add new ones. But when there is no proposal for the components of the pool, the power manager ignores a new one and logs a warning. This happens, for example, when the only actor that uses the pool starts during that time, or when all proposals have expired. Send the proposal again once the reports have bounds.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- When the last usable component of a PV or steam boiler pool stopped being usable, the pool kept its last bounds, and its reports kept showing a target power that no component could take. The pool now has no bounds in that case, and its target power is 0 W while there are proposals for it. When a component is usable again, the bounds come back, and the target power is calculated from the proposals that are left. See the upgrading notes.

- When a PV inverter or steam boiler is usable again, the bounds of its pool include it at once. Before, they could leave it out until its next data message.

- `propose_power(None)` doesn't log a warning about an ignored proposal any more while a pool has no bounds.
