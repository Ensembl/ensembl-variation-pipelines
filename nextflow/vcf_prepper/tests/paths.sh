#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd -P "$scratch"
cat > check.nf <<'NF'
workflow {
    assert params.output_dir == params.expected
    assert params.temp_dir == params.expected_tmp
}
NF
nextflow -C "$root/nextflow.config" run check.nf --expected "$PWD" --expected_tmp "$PWD/tmp"
nextflow -C "$root/nextflow.config" run check.nf --output_dir "$PWD/out" --expected "$PWD/out" --expected_tmp "$PWD/out/tmp"
nextflow -C "$root/nextflow.config" run check.nf --output_dir "$PWD/out" --temp_dir "$PWD/work2" --expected "$PWD/out" --expected_tmp "$PWD/work2"

export PLUGIN_DATA_DIR="$PWD/plugins" ENSEMBL_ROOT_DIR="$PWD/repos"
export FASTA_DIR="$PWD/fasta" CONSERVATION_DATA_DIR="$PWD/conservation"
PYTHONPATH="$root/bin:$root/../../src/python" python3 - <<'CHECK'
import os
import generate_vep_config as config
assert config.DEFAULT_REPO_DIR == os.environ["ENSEMBL_ROOT_DIR"]
assert config.PLUGIN_DATA_DIR.startswith(os.environ["PLUGIN_DATA_DIR"] + "/")
assert config.FASTA_DIR == os.environ["FASTA_DIR"]
assert config.CONSERVATION_DATA_DIR == os.environ["CONSERVATION_DATA_DIR"]
CHECK
