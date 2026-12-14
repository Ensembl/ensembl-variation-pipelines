import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pytest


@pytest.mark.parametrize("index", ["tbi", "csi", None])
def test_remote_index_and_retry(tmp_path, index):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if len(requests) == 1:
                self.send_error(503)
            elif self.path == "/data" or self.path == f"/data.{index}":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(self.path.encode())
            else:
                self.send_error(404)

    command = Path(__file__).resolve().parents[1] / "bin/stage_vcf.sh"
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            result = subprocess.run(
                [command, "true", f"http://127.0.0.1:{server.server_port}/data"],
                cwd=tmp_path, timeout=15,
            )
        finally:
            server.shutdown()
            thread.join()
    assert requests[:3] == ["/data", "/data", "/data.tbi"]
    assert ("/data.csi" in requests) == (index != "tbi")
    assert (result.returncode == 0) == bool(index)
    if index:
        assert (tmp_path / "input.vcf.gz").read_text() == "/data"
        assert (tmp_path / f"input.vcf.gz.{index}").read_text() == f"/data.{index}"
