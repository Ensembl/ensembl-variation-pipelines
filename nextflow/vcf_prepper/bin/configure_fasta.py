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

import argparse
import os
import subprocess
import sys

from ensembl.variation_utils.file_utils import is_bgzip

FASTA_FILE_NAME = "unmasked.fa.gz"

def parse_args(args=None):
    """Parse command-line arguments for processing FASTA files."""
    parser = argparse.ArgumentParser()

    parser.add_argument('--genome_uuid', help='Genome uuid')
    parser.add_argument('--species', nargs='?', help='species production name')
    parser.add_argument('--assembly', nargs='?', help='assembly default')
    parser.add_argument('--version', nargs='?', help='Ensembl release version')
    parser.add_argument('--fasta_file', nargs='?', default=None, help='FASTA file')
    parser.add_argument('--fasta_dir', nargs='?', default=None, help='FASTA directory')
    parser.add_argument('--factory', help='FASTA factory')
    parser.add_argument('--out_dir', nargs='?', help='Out directory where processed GFF file will be created')
    parser.add_argument('-I', '--ini_file', help='full path database configuration file, default - DEFAULT.ini in the same directory.')

    return parser.parse_args(args)


def index_fasta(bgzipped_fasta: str, force: str = False) -> None:
    """Index a bgzipped FASTA file, creating .fai and .gzi files."""
    if not os.path.isfile(bgzipped_fasta):
        FileNotFoundError(
            f"Cannot index fasta. File does not exist - {bgzipped_fasta}."
        )
        exit(1)

    fai = bgzipped_fasta + ".fai"
    gzi = bgzipped_fasta + ".gzi"

    if os.path.isfile(fai) and os.path.isfile(gzi) and not force:
        print(f"[INFO] both .fai and .gzi file exist. Skipping ...")
        return

    if os.path.isfile(fai):
        print(f"[INFO] {fai} exist. Deleting ...")
        os.remove(fai)

    if os.path.isfile(gzi):
        print(f"[INFO] {gzi} exist. Deleting ...")
        os.remove(gzi)

    subprocess.run(["samtools", "faidx", bgzipped_fasta], check=True)


def main(args=None):
    """Main entry point for processing FASTA files for VEP."""
    args = parse_args(args)

    species = args.species
    assembly = args.assembly
    version = args.version
    genome_uuid = args.genome_uuid
    fasta_file = args.fasta_file
    fasta_dir = args.fasta_dir
    out_dir = args.out_dir or os.getcwd()
    factory = args.factory
    ini_file = args.ini_file or "DEFAULT.ini"

    fasta_vep_config_file = genome_uuid + ".fasta.txt"

    if fasta_file:
        if is_bgzip(fasta_file) and (os.path.isfile(fasta_file + ".fai") and os.path.isfile(fasta_file + ".gzi")):
            with open(fasta_vep_config_file, "w") as f:
                f.write(f"fasta\t{fasta_file}\n")
        else:
            print(f"[ERROR] {fasta_file} either not bgzipped or missing index")
            exit(1)

    elif fasta_dir:
        filename = FASTA_FILE_NAME
        if factory == "old":
            filename = f"{species[0].upper() + species[1:]}.{assembly}.dna.toplevel.fa.gz"

        fasta_file = os.path.join(fasta_dir, filename)
        if not os.path.isfile(fasta_file):
            raise FileNotFoundError(f"[ERROR] {filename} not found in {fasta_dir}")

        if is_bgzip(fasta_file) and (os.path.isfile(fasta_file + ".fai") and os.path.isfile(fasta_file + ".gzi")):
            with open(fasta_vep_config_file, "w") as f:
                f.write(f"fasta\t{fasta_file}\n")
        else:
            print(f"[ERROR] {fasta_file} either not bgzipped or missing index")
            exit(1)

    else:
        raise ValueError("Provide an explicit file or resource directory")


if __name__ == "__main__":
    sys.exit(main())
