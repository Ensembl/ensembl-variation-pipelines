import re

from . import clients


class CoreDBClient(clients.DBClient):
    def __init__(
        self, ini_file, section="core", dbname=None, species=None, version=None
    ):
        super().__init__(ini_file, section)
        self.dbname = dbname
        if not dbname and species and version:
            self.update_db(species, version)

    def update_db(self, species, version):
        if not re.fullmatch(r"[a-zA-Z0-9_]+", species) or not str(version).isdigit():
            raise ValueError("Expected a production name and numeric release")
        names = super().run_query("SHOW DATABASES")
        if names is None:
            raise RuntimeError("Could not list core databases")
        matches = [
            name
            for name in names.splitlines()
            if re.fullmatch(f"{species}_core(_[0-9]+)?_{version}_.+", name)
        ]
        if not matches:
            raise ValueError(f"No core database for {species} release {version}")
        self.species, self.version = species, str(version)
        self.dbname = sorted(matches)[0]

    def run_query(self, query):
        return super().run_query(query, self.dbname)

    def get_meta_value(self, meta_key):
        if not re.fullmatch(r"[a-zA-Z0-9_.-]+", meta_key):
            raise ValueError("Invalid metadata key")
        return self.run_query(
            f"SELECT meta_value FROM meta WHERE meta_key = '{meta_key}';"
        )

    def get_schema_version(self) -> str:
        return self.get_meta_value("schema_version")

    def get_species_production_name(self) -> str:
        return self.get_meta_value("species.production_name")

    def get_species_url(self) -> str:
        return self.get_meta_value("species.url")

    def get_assembly_default(self) -> str:
        return self.get_meta_value("assembly.default")

    def get_division(self) -> str:
        # TMP: this is only temp as ensemblgenome FTP had problem in 110
        if self.dbname.startswith("drosophila_melanogaster"):
            return "EnsemblVertebrates"
        division = self.get_meta_value("species.division")

        ensembl_divisions = [
            "EnsemblVertebrates",
            "EnsemblFungi",
            "EnsemblMetazoa",
            "EnsemblPlants",
            "EnsemblProtists",
        ]
        if division not in ensembl_divisions:
            print(f"[WARNING] Invalid ensembl division - {division}")
            return None

        return division
