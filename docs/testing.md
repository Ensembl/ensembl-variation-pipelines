# Testing and outputs

## Data flow

```text
Input list ──► stage each VCF and index ──────┐
Genome UUID ─► synonyms and chromosome sizes ─┴─► format and filter
Genome UUID ─► resource and option fragments ───► VEP INI
Formatted VCF + matching INI ─► RUN_VEP ───────► count records
Already annotated input (--skip_vep) ──────────► count records
Nonempty VCF ─┬─► optional statistics ─► API VCF and index
              └─► split by chromosome ─► sorted BED ─┬─► bigBed
                                                      └─► WIG and bigWig
```

Each genome gets a directory under `api/` and `tracks/` in the output root.
API files are named `variation.vcf.gz` or `variation_SOURCE.vcf.gz` when
there are several sources. An index uses the same name plus .tbi or .csi.
A tracks-only run leaves its input in place. A single source gets focus
links to its detail and summary tracks. Set `--structural_variant 1` and
`--bed_fields assets/structural_variant_bedfields.json` for structural tracks.
Use absolute file paths for worker jobs.

## Stage combinations

| skip_vep | skip_tracks | skip_stats | Expected result for nonempty input |
|---|---|---|---|
| 0 | 0 | 0 | Annotated API with statistics and both tracks |
| 0 | 0 | 1 | Annotated API and both tracks |
| 0 | 1 | 0 | Annotated API with statistics |
| 0 | 1 | 1 | Annotated API |
| 1 | 0 | 0 | Pre-annotated API with statistics and both tracks |
| 1 | 0 | 1 | Both tracks only |
| 1 | 1 | 0 | Pre-annotated API with statistics |
| 1 | 1 | 1 | Rejected before scheduling |

Empty inputs produce no new API or track files. Existing published files
are left in place. Use a fresh output directory when comparing runs.
Per-chromosome VCFs are paired with CSI indexes. The small pipeline fixture
uses synthetic population, CADD and SpliceAI data. Its scores only test
data flow. Use a VEP-compatible plugin checkout.

## Local checks

From the repository root, install `src/python[test]` and jsonschema. Run
`python -m pytest nextflow/vcf_prepper/tests/test_configs.py` to check JSON.
Run the Python utility tests on a separate empty disposable MySQL instance.
Set VARIATION_TEST_INI for an alternate test connection. The Python CI job
reports LCOV coverage and accepts a PYTHON_COVERAGE_THRESHOLD repository
variable for an optional minimum. The nf-test file coverage threshold defaults to 90%
and can be changed with NF_TEST_COVERAGE_THRESHOLD. Fork runs check the
threshold without posting a comment.

From the repository root, with VARIATION_TEST_INI pointing at an empty
disposable MySQL database server, run the following commands.

```bash
python -m pip install -e 'src/python[test]' -r nextflow/vcf_prepper/requirements.txt
python -m pytest nextflow/vcf_prepper/tests/test_*.py
cd src/python
python -m coverage run --source=ensembl -m pytest tests/variation_utils
python -m coverage report -m
python -m coverage lcov -o coverage.lcov
```

The HTTP tests use a loopback server and wget. The database tests load
the two fixture databases and expect an empty server for each fresh run.

For nf-test, run from `nextflow/vcf_prepper` in a scratch checkout.
Keep the four dependency checkouts **outside** this directory. CI puts them
in `repos/` at the repository root and sets `ENSEMBL_ROOT_DIR` to its absolute
path. The GitHub profile mounts that directory read-only for the VEP 116.3
test container. CI checks that the number of files reported by nf-test matches
`git ls-files -- '*.nf' | wc -l` run from the pipeline directory. Coverage is
the share of Nextflow files with tests. It does not measure executed lines.

Load the two human and metadata SQL dumps into disposable databases
named after their files, without the .dump suffix, and set the connection
in `tests/testdata/test_db.ini`. Set both FTP mirror variables to the absolute
`tests/testdata` directory and PLUGIN_DATA_DIR to the absolute
`modules/local/vep_config/plugins/tests/testdata` directory. Set ENSEMBL_ROOT_DIR
as described in the [setup guide](index.md). Substitute the absolute repository
root for the literal `${BASE_DIR}` in `tests/testdata/input_config.json` and
`subworkflows/local/run_vep/tests/testdata/test_vep_config.ini` as in CI.

```bash
nf-test test modules/local/stage_file modules/local/format_vcf --profile local
nf-test test modules/local/vep_config subworkflows/local/generate_vep_config --profile local
nf-test test tests/main.functions.nf.test tests/main.nf.test --profile local
```

The annotation test needs VEP on PATH or a VEP container with access to
the shared project directory. CI pins Nextflow 24.04.3 and nf-test 0.9.2.
For Nextflow 26 use `NXF_SYNTAX_PARSER=v1`. The GitHub test profile mounts
the project into Docker at the same absolute path. Include external data
mounts too if your resources are elsewhere. The checkVCF cleanup uses
`rm -f` because the external workflow lists optional sidecars.

In a scratch checkout run `make track-tools` to replace the bundled Linux
x86-64 converters with native release builds. Use `TRACK_BIN=/tmp/tools`
to redirect the build outputs for inspection without changing the checkout.
Track checks require jq and the UCSC programs bedToBigBed, bigBedToBed,
wigToBigWig and bigWigToBedGraph. Run `nf-test test . --coverage` for the
full suite with the remaining dependencies in the CI workflow.
