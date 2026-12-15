import runpy
from pathlib import Path


def test_long_names_and_duplicate_aliases(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "bin"))
    script = Path(__file__).resolve().parents[1] / "bin/generate_synonym_file.py"
    resolve = runpy.run_path(str(script))["resolve_synonyms"]
    name, alias = "a" * 32, "b" * 32
    lines = [f"{alias}\t{name}", f"short\t{name}", f"other\t{name}", "dup\tY", "dup\tX"]
    assert resolve(lines) == resolve(reversed(lines)) == {
        alias: "other", name: "other", "short": "other", "dup": "X", "chrX": "X"
    }
