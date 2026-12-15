import subprocess
from pathlib import Path

from ensembl.variation_utils.clients.clients import DBClient


def test_password(tmp_path, monkeypatch):
    ini = tmp_path / "mysql.ini"
    ini.write_text(
        '[database]\nhost=localhost\nport=3306\nuser=test\npassword=secret%"#\n'
    )
    paths = []

    def check(command, **kwargs):
        assert "secret" not in str(command)
        path = Path(command[1].split("=", 1)[1])
        assert path.stat().st_mode & 0o077 == 0
        assert path.read_text() == '[client]\npassword="secret%\\"#"\n'
        paths.append(path)
        return subprocess.CompletedProcess(command, 1, stderr=b"Access denied")

    monkeypatch.setattr(subprocess, "run", check)
    assert DBClient(ini).run_query("SELECT 1") is None
    assert not paths[0].exists()
