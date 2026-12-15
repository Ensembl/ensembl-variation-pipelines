"""Connection used by the genome preparation commands."""
import configparser
import re
import subprocess
import tempfile


class DBClient:
    def __init__(self, ini_file, section="database"):
        self.ini_file = ini_file
        self.section = section

    @property
    def section(self):
        return self._section

    @section.setter
    def section(self, name):
        config = configparser.ConfigParser(interpolation=None)
        config.read(self.ini_file)
        server = config[name]
        self.host = server["host"]
        self.port = server["port"]
        self.user = server["user"]
        self.password = server.get("password")
        self._section = name

    def _run_mysql(self, command, **kwargs):
        """Keep the password out of process arguments and captured diagnostics."""
        if not self.password:
            return subprocess.run(command, **kwargs)
        password = (
            self.password.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
        )
        with tempfile.NamedTemporaryFile(mode="w") as options:
            options.write(f'[client]\npassword="{password}"\n')
            options.flush()
            return subprocess.run(
                [command[0], f"--defaults-extra-file={options.name}", *command[1:]],
                **kwargs,
            )


    def run_query(self, query, dbname=None):
        command = ["mysql", "--host", self.host, "--port", self.port, "--user", self.user, "-N"]
        if dbname:
            command.append(dbname)
        result = self._run_mysql(command + ["-e", query], capture_output=True)
        if result.returncode:
            return None
        return result.stdout.decode().strip()


class CoreDBClient(DBClient):
    def __init__(self, ini_file, section="core", dbname=None, species=None, version=None):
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
        matches = [name for name in names.splitlines()
                   if re.fullmatch(f"{species}_core(_[0-9]+)?_{version}_.+", name)]
        if not matches:
            raise ValueError(f"No core database for {species} release {version}")
        self.species, self.version = species, str(version)
        self.dbname = sorted(matches)[0]

    def run_query(self, query):
        return super().run_query(query, self.dbname)
