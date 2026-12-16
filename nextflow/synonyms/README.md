# ClinVar synonyms

Extracts variant and allele synonyms from ClinVar VCV XML.

## Quickstart

You need `uv`, Python 3.12 or later, and Nextflow 26.04.0. From the repository
root, try the bundled VCV fixture.

```bash
uv sync --locked --project nextflow/synonyms
nextflow run nextflow/synonyms -profile standard \
    --source_config nextflow/synonyms/tests/data/source_config.json \
    --outdir results/synonyms-smoke
```

This writes results for GRCh37 and GRCh38 under `results/synonyms-smoke`.

## Run a release

```bash
nextflow run nextflow/synonyms -profile standard
```

With the [default config](assets/source_config.json), the pipeline downloads
the latest VCV release. For a local XML or XML.GZ, copy the config, set
`sources.ClinVar.inputs.vcv`, and pass it with `--source_config`. Relative paths
resolve from the config file. Use `--outdir` to override `results/synonyms`.

## Output

Each genome context writes these files under
`<outdir>/clinvar/<species>/<assembly>/synonyms/`.

| File | Contents |
| --- | --- |
| `clinvar.variant_synonyms.parquet` | Variant, haplotype, and genotype aliases, including dbSNP rsIDs and OMIM IDs reported on a haplotype or genotype. |
| `clinvar.variant_allele_synonyms.parquet` | ClinVar Allele IDs and allele aliases, including HGVS, SPDI, and OMIM IDs reported on an allele. |
| `clinvar.summary.json` | Counts of processed archives, emitted records and aliases, and rejections. |
| `rejections.jsonl` | Records that could not be extracted, with reasons. |

`variant_identifier` holds the archive VCV accession or, when available, the
member's unversioned VCV accession. `parent_variant_identifier` links members
to their immediate haplotype or genotype. RCV accessions are aliases on the
archive's variant row. Both files can contain rows with empty synonym lists.

Alias extraction is independent of assembly placement. Source, release version,
and genome context are stored as JSON under `metadata` in the Parquet footer.

## Inspect Parquet with DuckDB

On the cluster, run this from the assembly's `synonyms/` output directory.
DuckDB queries the Parquet file directly.

```bash
module add duckdb
duckdb -c "
SELECT variant_identifier, variant_type, synonyms
FROM read_parquet('clinvar.variant_synonyms.parquet')
LIMIT 5;
"
```

To inspect allele synonyms, run

```bash
duckdb -c "
SELECT variant_identifier, allele_identifier, synonyms
FROM read_parquet('clinvar.variant_allele_synonyms.parquet')
LIMIT 5;
"
```

## Other run options

- Use `-profile slurm` with a virtual environment accessible to compute nodes,
  or `-profile conda` to provision the task environment.
- For `-profile docker`, first run
  `docker build -t ensembl-clinvar-synonyms:0.1.0 nextflow/synonyms/modules/local/clinvar/synonyms`.
  For Singularity, override the `EXTRACT_CLINVAR_SYNONYMS` container with a SIF
  or registry image built from that Dockerfile.
- `-resume` can reuse downloads. Synonym extraction runs again.
- For standalone extraction, see
  `uv run --project nextflow/synonyms python -m synonyms.clinvar.extract --help`.

## Tests

From the repository root, with `nf-test` installed, run

```bash
nextflow/synonyms/.venv/bin/python -m unittest discover -s nextflow/synonyms/tests -v
(cd nextflow/synonyms && nf-test test)
```
