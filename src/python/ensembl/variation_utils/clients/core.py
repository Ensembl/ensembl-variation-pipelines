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
