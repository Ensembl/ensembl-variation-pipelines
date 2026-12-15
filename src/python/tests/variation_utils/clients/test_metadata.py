import pytest

from ensembl.variation_utils.clients import metadata


class TestMetadataDBClient:
    @pytest.fixture()
    def metadata_db_client(self, ini_file):
        return metadata.MetadataDBClient(ini_file=ini_file)

    def test_setup(self, metadata_db_client):
        assert metadata_db_client.section == "metadata"
        assert metadata_db_client.dbname == "ensembl_genome_metadata"

        assert metadata_db_client.host == "127.0.0.1"
        assert metadata_db_client.port.isdigit()
        assert metadata_db_client.user == "root"

    def test_scientific_name(self, metadata_db_client, setup_metadata_db):
        assert (
            metadata_db_client.get_scientific_name(
                "2b5fb047-5992-4dfb-b2fa-1fb4e18d1abb"
            )
            == "Homo sapiens"
        )
        assert metadata_db_client.get_scientific_name("non_existing_genome_uuid") == ""

    def test_assembly_accession(self, metadata_db_client, setup_metadata_db):
        assert (
            metadata_db_client.get_assembly_accession(
                "2b5fb047-5992-4dfb-b2fa-1fb4e18d1abb"
            )
            == "GCA_000001405.29"
        )
        assert (
            metadata_db_client.get_assembly_accession("non_existing_genome_uuid") == ""
        )

    def test_invalid_identifier(self, metadata_db_client):
        with pytest.raises(ValueError):
            metadata_db_client.get_scientific_name("bad'identifier")
