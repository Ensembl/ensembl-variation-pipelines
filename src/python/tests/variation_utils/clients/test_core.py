import pytest

from ensembl.variation_utils.clients import core


class TestCoreDBClient:
    @pytest.fixture()
    def core_db_client(self, ini_file):
        return core.CoreDBClient(ini_file=ini_file)

    def test_setup(self, core_db_client):
        assert core_db_client.section == "core"
        assert core_db_client.dbname is None

        assert core_db_client.host == "127.0.0.1"
        assert core_db_client.port.isdigit()
        assert core_db_client.user == "root"

    def test_update_db(self, core_db_client, setup_core_db):
        core_db_client.update_db(species="homo_sapiens", version="110")

        assert core_db_client.dbname == "homo_sapiens_core_110_38"
