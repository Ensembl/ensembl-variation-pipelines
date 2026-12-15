"""Connection used by the genome preparation commands."""

import configparser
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
        command = [
            "mysql",
            "--host",
            self.host,
            "--port",
            self.port,
            "--user",
            self.user,
            "-N",
        ]
        if dbname:
            command.append(dbname)
        result = self._run_mysql(command + ["-e", query], capture_output=True)
        if result.returncode:
            return None
        return result.stdout.decode().strip()

    def load_sql(self, input_sql: str, dbname: str = None) -> str:
        dbname_part = ""
        if dbname is not None:
            dbname_part = dbname

        with open(input_sql) as file:
            process = self._run_mysql(
                [
                    "mysql",
                    "--host",
                    self.host,
                    "--port",
                    self.port,
                    "--user",
                    self.user,
                    dbname_part,
                    "-N",
                ],
                stdin=file,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            if process.returncode != 0:
                print("[WARNING] SQL loading failed")
                print(
                    f"\tDatabase server - mysql://{self.user}:@{self.host}:{self.port}"
                )
                print(f"\tError - {process.stderr.decode().strip()}")

                return None

            return process.stdout.decode().strip()

        return None
