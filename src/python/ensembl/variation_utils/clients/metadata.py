import re

from . import clients


def _identifier(value):
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+", value):
        raise ValueError("Invalid metadata identifier")
    return value


class MetadataDBClient(clients.DBClient):
    def __init__(
        self,
        ini_file: str,
        section: str = "metadata",
        dbname: str = "ensembl_genome_metadata",
    ):
        super().__init__(ini_file=ini_file, section=section)
        self.dbname = dbname

    def get_scientific_name(self, genome_uuid: str) -> str:
        query = (
            "SELECT o.scientific_name"
            + " FROM genome g"
            + " JOIN organism o on o.organism_id = g.organism_id"
            + f" WHERE g.genome_uuid = '{_identifier(genome_uuid)}';"
        )
        return self.run_query(query, self.dbname)

    def get_assembly_accession(self, genome_uuid: str) -> str:
        query = f"SELECT a.accession FROM assembly AS a, genome AS g WHERE g.assembly_id = a.assembly_id AND g.genome_uuid = '{_identifier(genome_uuid)}';"
        return self.run_query(query, self.dbname)

    def get_dataset_uuid(
        self, genome_uuid: str, dataset_type: str, release_id: int = None
    ) -> str:
        release_clause = (
            " AND gd.is_current = 1"
            if release_id is None
            else f" AND gd.release_id = {int(release_id)}"
        )

        query = (
            "SELECT DISTINCT d.dataset_uuid FROM genome g"
            + " JOIN genome_dataset gd on g.genome_id = gd.genome_id"
            + " JOIN dataset d on gd.dataset_id = d.dataset_id"
            + " JOIN dataset_type dt on d.dataset_type_id = dt.dataset_type_id"
            + " JOIN dataset_attribute da on d.dataset_id = da.dataset_id"
            + f" WHERE g.genome_uuid = '{_identifier(genome_uuid)}'"
            + f" AND dt.name = '{_identifier(dataset_type)}'"
            + release_clause
            + ";"
        )
        return self.run_query(query, self.dbname)

    def get_dataset_attribute_value(self, dataset_uuid: str, attrib_name: str) -> str:
        query = (
            "SELECT da.value FROM dataset d"
            + " JOIN dataset_attribute da on d.dataset_id = da.dataset_id"
            + " JOIN attribute a on da.attribute_id = a.attribute_id"
            + f" WHERE d.dataset_uuid = '{_identifier(dataset_uuid)}'"
            + f" AND a.name = '{_identifier(attrib_name)}';"
        )
        return self.run_query(query, self.dbname)
