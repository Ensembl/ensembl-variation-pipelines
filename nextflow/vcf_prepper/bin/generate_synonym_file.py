#!/usr/bin/env python3

# See the NOTICE file distributed with this work for additional information
# regarding copyright ownership.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import sys
import argparse
import os

from ensembl.variation_utils.clients import core


def parse_args(args=None):
    """Parse command-line arguments for generate_synonym_file.

    Args:
        args (list|None): Optional argument list for testing; if None uses sys.argv.

    Returns:
        argparse.Namespace: Parsed arguments.
    """
    parser = argparse.ArgumentParser()

    parser.add_argument(dest="species", type=str, help="species production name")
    parser.add_argument(dest="assembly", type=str, help="assembly default")
    parser.add_argument(dest="version", type=int, help="Ensembl release version")
    parser.add_argument(
        "-I",
        "--ini_file",
        dest="ini_file",
        type=str,
        required=False,
        help="full path database configuration file, default - DEFAULT.ini in the same directory.",
    )
    parser.add_argument(
        "--synonym_file",
        dest="synonym_file",
        type=str,
        required=False,
        help="file with chromomsome synonyms, default - <species>_<assembly>.synonyms in the same directory.",
    )

    parser.add_argument("--force", action="store_true")
    return parser.parse_args(args)


def main(args=None):
    """Main entry point to create a synonyms file.

    Parses arguments, determines the core database and invokes generate_synonym_file.

    Args:
        args (list|None): Optional argument list for testing.

    Returns:
        None
    """
    args = parse_args(args)

    species = args.species
    assembly = args.assembly
    version = args.version
    synonym_file = args.synonym_file or f"{species}_{assembly}.synonyms"
    ini_file = args.ini_file or "DEFAULT.ini"

    if not args.force and os.path.exists(synonym_file):
        print(f"[INFO] {synonym_file} file already exists, skipping ...")
        return

    core_client = core.CoreDBClient(ini_file=ini_file, species=species, version=version)

    query = f"SELECT ss.synonym, sr.name FROM seq_region AS sr, seq_region_synonym AS ss WHERE sr.seq_region_id = ss.seq_region_id;"
    query_output = core_client.run_query(query)
    if query_output is None:
        raise RuntimeError("Could not load sequence region synonyms")
    names = resolve_synonyms(query_output.splitlines())
    with open(synonym_file, "w") as file:
        for synonym, name in names.items():
            file.write(f"{synonym}\t{name}\n")


def resolve_synonyms(lines):
    """Resolve duplicate names first, then choose one short alias per long region."""
    def rank(name):
        return len(name), name

    canonical = {}
    for line in lines:
        alias, name = line.strip().split("\t")
        canonical[alias] = min(name, canonical.get(alias, name), key=rank)

    short = {}
    for alias, name in canonical.items():
        if len(name) > 31 and len(alias) <= 31:
            short[name] = min(alias, short.get(name, alias), key=rank)

    result = {}
    for alias, name in canonical.items():
        if name.isdigit() or name in ("X", "Y", "MT"):
            result[f"chr{name}"] = name
        if len(name) <= 31:
            result[alias] = name
        elif name in short:
            result[name] = short[name]
            if alias != short[name]:
                result[alias] = short[name]
        else:
            print(f"[WARNING] No short alias for {name}")
            result[alias] = alias
    return result


if __name__ == "__main__":
    sys.exit(main())
