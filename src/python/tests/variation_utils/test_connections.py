import functools
import subprocess
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from ensembl.variation_utils.clients.clients import DBClient
from ensembl.variation_utils.file_locator import ftp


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


def test_server_fallback_and_mirror(tmp_path, monkeypatch):
    (tmp_path / "source").write_text("complete")
    handler = functools.partial(SimpleHTTPRequestHandler, directory=str(tmp_path))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            for var, cls in [
                ("FTP_NFS_DIR", ftp.FTPFileLocator),
                ("OLD_FTP_NFS_DIR", ftp.OldFTPFileLocator),
            ]:
                monkeypatch.delenv(var, raising=False)
                assert cls().storage_media == ftp.StorageMediaType.SERVER
                monkeypatch.setenv(var, f"http://127.0.0.1:{server.server_port}")
                locator = cls()
                locator.locate_file("source")
                target = tmp_path / "copy"
                assert locator.copy_file(target)
                locator.locate_file("missing")
                assert not locator.copy_file(target)
                assert target.read_text() == "complete"
        finally:
            server.shutdown()
            thread.join()


def test_interrupted_download_preserves_previous_file(tmp_path, monkeypatch):
    from ensembl.variation_utils.file_locator import utils

    target = tmp_path / "reference"
    target.write_text("original")

    def interrupt(command, **kwargs):
        Path(command[command.index("-O") + 1]).write_text("partial")
        return subprocess.CompletedProcess(command, 1)

    monkeypatch.setattr(subprocess, "run", interrupt)
    assert not utils.download_file("https://example.org/reference", target)
    assert target.read_text() == "original"
    assert list(tmp_path.iterdir()) == [target]
