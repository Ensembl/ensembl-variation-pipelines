import pytest

from ensembl.variation_utils.clients import core
from ensembl.variation_utils.file_locator import ftp


class TestOldFTPFileLocator:
    @pytest.fixture()
    def core_db_client(self, ini_file):
        core_db_client = core.CoreDBClient(ini_file=ini_file)
        core_db_client.update_db(species="homo_sapiens", version="110")

        return core_db_client

    @pytest.fixture()
    def old_ftp_file_locator(self):
        return ftp.OldFTPFileLocator()

    def test_defaults(self, old_ftp_file_locator):
        # default storage media - disk
        assert old_ftp_file_locator.storage_media == ftp.StorageMediaType.DISK
        assert old_ftp_file_locator.division == "EnsemblVertebrates"
        assert old_ftp_file_locator.assembly == "GRCh38"

        assert old_ftp_file_locator.base_path == "/path/to/old/ftp/dir"

    def test_change_storage_media(self, old_ftp_file_locator):
        old_ftp_file_locator.storage_media = ftp.StorageMediaType.SERVER

        assert old_ftp_file_locator.storage_media == ftp.StorageMediaType.SERVER
        assert old_ftp_file_locator.base_path == "https://ftp.ensembl.org/pub"

    def test_change_division(self, old_ftp_file_locator):
        old_ftp_file_locator.division = "EnsemblPlants"
        assert old_ftp_file_locator.base_path == "/path/to/old/ftp/dir"

        old_ftp_file_locator.storage_media = ftp.StorageMediaType.SERVER
        assert old_ftp_file_locator.base_path == "https://ftp.ensemblgenomes.org/pub"

    def test_change_assembly(self, old_ftp_file_locator):
        old_ftp_file_locator.assembly = "GRCh37"
        assert old_ftp_file_locator.base_path == "/path/to/old/ftp/dir"

        old_ftp_file_locator.storage_media = ftp.StorageMediaType.SERVER
        assert old_ftp_file_locator.base_path == "https://ftp.ensembl.org/pub/grch37"

    def test_division_segment(self, old_ftp_file_locator):
        assert old_ftp_file_locator.get_division_segment() == ""

        old_ftp_file_locator.division = "EnsemblPlants"
        assert old_ftp_file_locator.get_division_segment() == "plants"

        old_ftp_file_locator.division = "EnsemblMetazoa"
        assert old_ftp_file_locator.get_division_segment() == "metazoa"

    def test_version(self, old_ftp_file_locator, core_db_client):
        with pytest.raises(Exception):
            old_ftp_file_locator.get_version()

        old_ftp_file_locator.core_db_client = core_db_client
        assert old_ftp_file_locator.get_version() == "110"
