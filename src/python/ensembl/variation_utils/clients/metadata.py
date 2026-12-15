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
