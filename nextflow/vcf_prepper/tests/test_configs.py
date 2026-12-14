import json
from pathlib import Path

import jsonschema
import pytest

ROOT = Path(__file__).resolve().parents[1]


def load(name):
    return json.loads((ROOT / name).read_text())


@pytest.mark.parametrize("kind", ["input_config", "vep_config"])
def test_contract(kind):
    schema = load(f"assets/schema/{kind}.json")
    jsonschema.validate(load(f"assets/examples/example_{kind}.json"), schema)
    jsonschema.validate(load(f"tests/testdata/{kind}.json"), schema)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({}, schema)


def test_release_number():
    schema = load("nextflow_schema.json")
    jsonschema.validate({"input_config": "inputs.json", "version": 110}, schema)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({"input_config": "inputs.json", "version": True}, schema)


@pytest.mark.parametrize("resource,options", [
    ("cache", {"file": "ignored"}),
    ("cache", {"factory": "current"}),
    ("gff", {"factory": "old"}),
    ("gff", {"dir": "folder", "file": "file"}),
    ("fasta", {"dir": "folder", "file": "file"}),
])
def test_invalid_resources(resource, options):
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({"annotation_source": {resource: options}}, load("assets/schema/vep_config.json"))


def test_launch_paths(tmp_path, monkeypatch):
    import runpy
    validate = runpy.run_path(str(ROOT / "bin/validate_config.py"))["validate"]
    monkeypatch.chdir(ROOT)
    params = {"input_config": "assets/examples/example_input_config.json",
              "vep_config": "assets/examples/example_vep_config.json"}
    validate(params)
    inputs = load(params["input_config"])
    inputs["homo_sapiens_grch38"][0]["file_location"] = str(tmp_path / "missing")
    path = tmp_path / "missing.json"
    path.write_text(json.dumps(inputs))
    with pytest.raises(ValueError, match="Missing local VCF or index"):
        validate(dict(params, input_config=str(path)))


@pytest.mark.parametrize("change,message", [
    ({"source_name": "DBSNP"}, "Duplicate output"),
    ({"assembly": "GRCh37"}, "Conflicting genome"),
])
def test_conflicting_inputs(tmp_path, monkeypatch, change, message):
    import runpy
    validate = runpy.run_path(str(ROOT / "bin/validate_config.py"))["validate"]
    monkeypatch.chdir(ROOT)
    source = load("assets/examples/example_input_config.json")["homo_sapiens_grch38"][0]
    inputs = tmp_path / "inputs.json"
    inputs.write_text(json.dumps({"test": [source, dict(source, **change)]}))
    with pytest.raises(ValueError, match=message):
        validate({"input_config": str(inputs), "vep_config": "assets/examples/example_vep_config.json"})
