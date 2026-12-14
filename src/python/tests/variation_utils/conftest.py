import os
from pathlib import Path

import pytest

from ensembl.variation_utils.clients import clients


def pytest_generate_tests(metafunc):
    os.environ["FTP_NFS_DIR"] = "/path/to/ftp/dir"
    os.environ["OLD_FTP_NFS_DIR"] = "/path/to/old/ftp/dir"
    os.environ["PLUGIN_DATA_DIR"] = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "data", "enseweb-data_tools"
    )
    os.environ["ENSEMBL_ROOT_DIR"] = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "data", "ensembl_repos"
    )


@pytest.fixture(scope="session")
def data_dir():
    script_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(script_dir, "data")


@pytest.fixture(scope="session")
def ini_file(data_dir):
    return os.getenv("VARIATION_TEST_INI", os.path.join(data_dir, "db_config.ini"))


@pytest.fixture(scope="session")
def repo_dir(data_dir):
    return os.path.join(data_dir, "ensembl_repos")


@pytest.fixture(scope="session")
def plugin_data_dir(data_dir):
    return os.path.join(data_dir, "enseweb-data_tools")


@pytest.fixture(scope="session")
def setup_core_db(ini_file, data_dir):
    load_fixture(ini_file, data_dir, "core", "homo_sapiens_core_110_38")


@pytest.fixture(scope="session")
def setup_metadata_db(ini_file, data_dir):
    load_fixture(ini_file, data_dir, "metadata", "ensembl_genome_metadata")


def load_fixture(ini_file, data_dir, section, dbname):
    client = clients.DBClient(ini_file=ini_file, section=section)
    if client.run_query(f"CREATE DATABASE {dbname}") is None:
        pytest.fail(f"Use an empty disposable MySQL instance for {dbname}")
    fixtures = (
        Path(__file__).resolve().parents[4] / "nextflow/vcf_prepper/tests/testdata"
    )
    assert client.load_sql(fixtures / f"{dbname}.dump", dbname) is not None
