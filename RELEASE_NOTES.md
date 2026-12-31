# Frequenz Python SDK Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- When a PV inverter or steam boiler is usable again, the bounds of its pool include it at once. Before, they could leave it out until its next data message.

- `propose_power(None)` doesn't log a warning about an ignored proposal any more while a pool has no bounds.
