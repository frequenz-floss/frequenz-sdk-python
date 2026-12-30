# Frequenz Python SDK Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

- Configuration updates are no longer lost when the file watcher misses them, for example when a file is written twice in the same second while polling (the default). The config actor now also compares the contents of the configuration files to the last ones read every 10 seconds, and sends an update if they changed.
