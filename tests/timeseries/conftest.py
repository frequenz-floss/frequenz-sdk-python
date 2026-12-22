# License: MIT
# Copyright © 2026 Frequenz Energy-as-a-Service GmbH

"""Fixtures for the timeseries tests."""

import pytest


@pytest.fixture(params=[False, True], ids=["default-pm", "overlapping-pm"])
def allow_overlapping_pools(request: pytest.FixtureRequest) -> bool:
    """Run a test with each power manager.

    Fixtures that create the data pipeline pass this on as `allow_overlapping_pools`.

    Args:
        request: The fixture request, with the parameter.

    Returns:
        Whether to use the power manager for pools that share components.
    """
    allowed: bool = request.param
    return allowed
