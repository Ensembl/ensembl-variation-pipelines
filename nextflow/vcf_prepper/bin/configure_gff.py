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

GFF_FILE_NAME = "genes.gff3.gz"

def parse_args(args=None):
    """Parse command-line arguments for processing a GFF."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--genome_uuid', help='Genome uuid')
    parser.add_argument('--gff_file', nargs='?', default=None, help='GFF file')
    parser.add_argument('--gff_dir', nargs='?', default=None, help='GFF directory')
    parser.add_argument('--factory', help='GFF factory')
    parser.add_argument('--out_dir', nargs='?', help='Out directory where processed GFF file will be created')
    parser.add_argument('-I', '--ini_file', help='Full path database configuration file, default - DEFAULT.ini in the same directory.')


    parser.add_argument('--release_id', type=int)
    return parser.parse_args(args)


def index_gff(bgzipped_gff: str) -> None:
    """Create a CSI index for a bgzipped GFF file using tabix."""
    if not os.path.isfile(bgzipped_gff):
        raise FileNotFoundError(
            f"Could not run tabix index. File does not exist - {bgzipped_gff}"
        )

    process = subprocess.run(
        ["tabix", "-f", "-C", bgzipped_gff],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if process.returncode != 0:
        print(
            f"[ERROR] Cannot index - {bgzipped_gff}\n{process.stderr.decode()}\nExiting ..."
        )
        exit(1)


def sort_gff(file: str, sorted_file: str = None) -> str:
    """Sort a GFF file by seqname and start/end positions while preserving header lines."""
    if not os.path.isfile(file):
        raise FileNotFoundError(f"Could not sort. File does not exist - {file}")

    sorted_file = sorted_file or os.path.join(
        os.path.dirname(file), "sorted_" + os.path.basename(file)
    )

    with open(file) as source, open(sorted_file, "w") as output:
        for line in source:
            if line.startswith("#"):
                output.write(line)
        source.seek(0)
        with subprocess.Popen(
            ["sort", "-k1,1", "-k4,4n", "-k5,5n", "-t", "\t"],
            stdin=subprocess.PIPE, stdout=output, text=True, env={**os.environ, "LC_ALL": "C"},
        ) as sorter:
            for line in source:
                if not line.startswith("#"):
                    sorter.stdin.write(line)
            sorter.stdin.close()
            if sorter.wait():
                raise RuntimeError(f"Failed to sort {file}")

    return sorted_file


def main(args=None):
    """Main entry point for processing and indexing a GFF for a genome."""
    args = parse_args(args)

    genome_uuid = args.genome_uuid
    gff_file = args.gff_file
    gff_dir = args.gff_dir
    out_dir = args.out_dir or os.getcwd()
    factory = args.factory
    ini_file = args.ini_file or "DEFAULT.ini"

    gff_vep_config_file = genome_uuid + ".gff.txt"

    if gff_file:
        if is_bgzip(gff_file) and (os.path.isfile(gff_file + ".tbi") or os.path.isfile(gff_file + ".csi")):
            with open(gff_vep_config_file, "w") as f:
                f.write(f"gff\t{gff_file}")
        else:
            print(f"[ERROR] {gff_file} either not bgzipped or missing tabix index")
            exit(1)

    elif gff_dir:
        gff_file = os.path.join(gff_dir, GFF_FILE_NAME)
        if not os.path.isfile(gff_file):
            raise FileNotFoundError(f"[ERROR] {GFF_FILE_NAME} not found in {gff_dir}")

        if is_bgzip(gff_file) and (os.path.isfile(gff_file + ".tbi") or os.path.isfile(gff_file + ".csi")):
            with open(gff_vep_config_file, "w") as f:
                f.write(f"gff\t{gff_file}")
        else:
            print(f"[ERROR] {gff_file} either not bgzipped or missing tabix index")
            exit(1)

    else:
        raise ValueError("Provide an explicit file or resource directory")


if __name__ == "__main__":
    sys.exit(main())
