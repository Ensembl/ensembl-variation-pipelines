import pytest


@pytest.fixture(scope="session", autouse=True)
def locator_databases(setup_core_db, setup_metadata_db):
    """Locator tests resolve paths from both databases."""
