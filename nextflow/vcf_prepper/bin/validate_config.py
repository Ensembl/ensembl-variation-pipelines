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



if __name__ == "__main__":
    try:
        if sys.argv[1] == "--vep":
            jsonschema.validate(json.loads(load(sys.argv[2])), json.loads(load(ROOT / "assets/schema/vep_config.json")))
        else:
            validate_inputs(sys.argv[1])
    except (OSError, ValueError, jsonschema.ValidationError) as exc:
        sys.exit(str(exc))
