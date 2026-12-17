import os

import pytest


def pytest_collection_modifyitems(config, items):
    if os.getenv("DBT_API_KEY"):
        return
    skip = pytest.mark.skip(reason="DBT_API_KEY is not set")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)
