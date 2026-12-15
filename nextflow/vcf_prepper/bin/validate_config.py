#!/usr/bin/env python3
"""Validate configured launches locally before scheduling any tasks."""

import json
import sys
from pathlib import Path
from urllib.parse import urlsplit

import jsonschema

ROOT = Path(__file__).resolve().parents[1]


def load(path):
    return Path(path).read_text(encoding="utf-8")


def validate_inputs(location):
    inputs = json.loads(load(location))
    jsonschema.validate(inputs, json.loads(load(ROOT / "assets/schema/input_config.json")))
    genomes = {}
    outputs = set()
    for key, group in inputs.items():
        for source in group:
            uuid = source["genome_uuid"]
            identity = (key, source["species"], source["assembly"])
            if genomes.setdefault(uuid, identity) != identity:
                raise ValueError(f"Conflicting genome metadata for {uuid}")
            output = (uuid, source["source_name"].replace(" ", "_").replace("/", "%2F").lower())
            if output in outputs:
                raise ValueError(f"Duplicate output for {uuid} and {source['source_name']}")
            outputs.add(output)
            location = source["file_location"]
            if source["file_type"] == "remote":
                parsed = urlsplit(location)
                if parsed.scheme not in ("http", "https", "ftp") or not parsed.netloc:
                    raise ValueError(f"Invalid remote location {location}")
            elif not Path(location).is_file() or not any(
                Path(location + suffix).is_file() for suffix in (".tbi", ".csi")
            ):
                raise ValueError(f"Missing local VCF or index for {location}")


def validate(params):
    schema = json.loads(load(ROOT / "nextflow_schema.json"))
    jsonschema.validate(params, schema)
    validate_inputs(params["input_config"])
    jsonschema.validate(json.loads(load(params["vep_config"])), json.loads(load(ROOT / "assets/schema/vep_config.json")))
    for key in ("ini_file", "population_data_file", "rank_file", "bed_fields", "sources_meta_file"):
        if key in ("bed_fields", "rank_file") and params.get("skip_tracks"):
            continue
        if key == "sources_meta_file" and params.get("skip_vep"):
            continue
        if params.get(key) and not Path(params[key]).is_file():
            raise ValueError(f"Missing --{key} file {params[key]}")


def main():
    if "--help" in sys.argv:
        print("nextflow run main.nf --vep_config VEP.json --input_config INPUT.json [options]")
        schema = json.loads(load(ROOT / "nextflow_schema.json"))
        for name, spec in schema["properties"].items():
            print(f"  --{name:<24} {spec['type']:<8} {spec.get('default', '')}")
        return
    try:
        if len(sys.argv) == 1:
            validate(json.load(sys.stdin))
        elif sys.argv[1] == "--vep":
            jsonschema.validate(json.loads(load(sys.argv[2])), json.loads(load(ROOT / "assets/schema/vep_config.json")))
        else:
            validate_inputs(sys.argv[1])
    except jsonschema.ValidationError as error:
        sys.exit(f"{error.json_path} {error.message}")
    except (OSError, ValueError, KeyError) as error:
        sys.exit(str(error))


if __name__ == "__main__":
    main()
