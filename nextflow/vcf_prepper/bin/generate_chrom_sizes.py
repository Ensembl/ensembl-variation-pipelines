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
    """Parse command-line arguments for generate_chrom_sizes.

    Args:
        args (list|None): Optional argument list for testing.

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
        "--chrom_sizes",
        dest="chrom_sizes",
        type=str,
        required=False,
        help="file with chromomsome sizes, default - <species>_<assembly>.chrom.sizes in the same directory.",
    )

    parser.add_argument("--force", action="store_true")
    return parser.parse_args(args)


def main(args=None):
    """Main entry point to create chromosome sizes file.

    Parses arguments, determines the core DB and invokes generate_chrom_sizes.

    Args:
        args (list|None): Optional argument list for testing.

    Returns:
        None
    """
    args = parse_args(args)

    species = args.species
    assembly = args.assembly
    version = args.version
    chrom_sizes = args.chrom_sizes or f"{species}_{assembly}.chrom.sizes"
    ini_file = args.ini_file or "DEFAULT.ini"

    if not args.force and os.path.exists(chrom_sizes):
        print(f"[INFO] {chrom_sizes} file already exists, skipping ...")
        return

    core_client = core.CoreDBClient(ini_file=ini_file, species=species, version=version)

    if not assembly or any(c in assembly for c in ("'", chr(92))):
        raise ValueError("Invalid assembly")
    rows = core_client.run_query(f"""
        SELECT sr.name, sr.length FROM seq_region sr JOIN coord_system cs USING (coord_system_id)
        WHERE cs.version = '{assembly}'
        UNION ALL
        SELECT ss.synonym, sr.length FROM seq_region sr
        JOIN coord_system cs USING (coord_system_id)
        JOIN seq_region_synonym ss USING (seq_region_id)
        WHERE cs.version = '{assembly}'
    """)
    if not rows:
        raise RuntimeError("No chromosome sizes returned")
    lengths = chromosome_sizes(rows.splitlines())
    with open(chrom_sizes, "w") as output:
        for name, length in lengths.items():
            print(name, length, sep="\t", file=output)


def chromosome_sizes(rows):
    """Reserve one extra position for insertions at the track boundary."""
    lengths = {}
    for row in rows:
        name, size = row.split("\t")
        lengths[name] = max(lengths.get(name, 0), int(size) + 1)
    return lengths


if __name__ == "__main__":
    sys.exit(main())
