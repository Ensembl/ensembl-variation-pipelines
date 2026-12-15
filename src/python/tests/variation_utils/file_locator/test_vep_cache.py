import pytest

from ensembl.variation_utils.clients import core
from ensembl.variation_utils.file_locator import ftp, vep_cache


class TestVEPCacheLocatorFactory:
    @pytest.fixture
    def vep_cache_locator_factory(self):
        return vep_cache.VEPCacheLocatorFactory()

    def test_default(self, vep_cache_locator_factory):
        assert vep_cache_locator_factory._locator is None

    def test_set_locator(self, vep_cache_locator_factory):
        vep_cache_locator_factory.set_locator("old")
        assert (
            type(vep_cache_locator_factory._locator) is vep_cache.OldFTPVEPCacheLocator
        )

        with pytest.raises(Exception):
            vep_cache_locator_factory.set_locator("non_existing")


class TestOldFTPVEPCacheLocator:
    @pytest.fixture()
    def old_vep_cache_locator(self):
        return vep_cache.OldFTPVEPCacheLocator()

    @pytest.fixture()
    def core_db_client(self, ini_file):
        return core.CoreDBClient(
            ini_file=ini_file, species="homo_sapiens", version="110"
        )

    def test_defaults(self, old_vep_cache_locator):
        assert old_vep_cache_locator.storage_media == ftp.StorageMediaType.DISK
        assert old_vep_cache_locator.division == "EnsemblVertebrates"
        assert old_vep_cache_locator.assembly == "GRCh38"

        assert old_vep_cache_locator.base_path == "/path/to/old/ftp/dir"

    def test_locate_file(self, old_vep_cache_locator, core_db_client):
        old_vep_cache_locator.core_db_client = core_db_client
        assert (
            old_vep_cache_locator.locate_file()
            == "/path/to/old/ftp/dir/release-110/variation/indexed_vep_cache/homo_sapiens_vep_110_GRCh38.tar.gz"
        )


def test_disk_copy(tmp_path, monkeypatch):
    monkeypatch.setenv("OLD_FTP_NFS_DIR", str(tmp_path))
    locator = ftp.OldFTPFileLocator()
    locator.locate_file("archive")
    assert not locator.copy_file(tmp_path / "missing")
    (tmp_path / "archive").write_bytes(b"cache")
    assert locator.copy_file(tmp_path / "copy")
    assert (tmp_path / "copy").read_bytes() == b"cache"
