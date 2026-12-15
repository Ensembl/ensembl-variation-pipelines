import pytest


@pytest.fixture(scope="session", autouse=True)
def locator_databases(setup_core_db):
    """Resolve paths against the disposable core database."""
