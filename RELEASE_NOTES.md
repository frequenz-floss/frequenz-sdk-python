# Frequenz Python SDK Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- Fixed `_ResamplingHelper._update_source_sample_period()` waiting for `resampling_period.total_seconds() * max_data_age_in_periods` samples (comparing sample count with seconds); input sampling period estimation now waits only for `input_period_estimation_samples` (or `initial_buffer_len` in legacy configs).
