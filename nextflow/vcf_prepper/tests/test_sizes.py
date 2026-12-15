import runpy
from pathlib import Path


def test_duplicate_aliases(monkeypatch):
    scripts = Path(__file__).resolve().parents[1] / "bin"
    monkeypatch.syspath_prepend(str(scripts))
    resolve = runpy.run_path(str(scripts / "generate_chrom_sizes.py"))["chromosome_sizes"]
    rows = ["X\t9", "alias\t42", "alias\t3"]
    assert resolve(rows) == resolve(reversed(rows)) == {"X": 10, "alias": 43}
