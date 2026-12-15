# Variant synonyms

Extracts variant and allele synonyms from ClinVar VCV XML and dbSNP chromosome
RefSNP files.

## Setup

You need `uv`, Python 3.12 or later, and Nextflow 26.04.0. From the repository
root, install the workflow dependencies.

```bash
uv sync --locked --project nextflow/synonyms
```

## ClinVar

### Quickstart

From the repository root, try the bundled VCV fixture.

```bash
nextflow run nextflow/synonyms -profile standard \
    --source_config nextflow/synonyms/tests/data/source_config.json \
    --outdir results/synonyms-smoke
```

This writes results for GRCh37 and GRCh38 under `results/synonyms-smoke`.

### Run a release

```bash
nextflow run nextflow/synonyms -profile standard
```

With the [default config](assets/source_config.json), the pipeline downloads
the latest VCV release. For a local XML or XML.GZ, copy the config, set
`sources.ClinVar.inputs.vcv`, and pass it with `--source_config`. Relative paths
resolve from the config file. Use `--outdir` to override `results/synonyms`.

- `-resume` can reuse downloads. Synonym extraction runs again.
- For standalone ClinVar extraction, see
  `uv run --project nextflow/synonyms python -m synonyms.clinvar.extract --help`.

### Output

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

### Inspect Parquet with DuckDB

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

## dbSNP

### Configure and run

Enable dbSNP by adding a `dbSNP` entry under `sources` in `--source_config`.
Include `ClinVar` in the same configuration to run both sources. Set
`inputs.chromosome` inside each dbSNP context when GRCh37 and GRCh38 use
different files. A context can inherit `sources.dbSNP.inputs.chromosome`
when it has no `inputs` of its own. Each value accepts a literal file path or
a list of paths relative to the configuration file. Use `release` to label
the build and supply files from that release.
[Example with separate context inputs](tests/data/dbsnp/source_config.by_context.json)

```bash
nextflow run nextflow/synonyms -profile standard \
    --source_config nextflow/synonyms/assets/source_config.dbsnp.chr21.json \
    --outdir results/dbsnp-synonyms
```

### Output

Nextflow parses each distinct chromosome file in its own task. A downstream
task combines current rsIDs and history claims for each configured input set and writes
`dbsnp.variant_synonyms.parquet`, `dbsnp.variant_allele_synonyms.parquet`, `dbsnp.summary.json`,
`history_diagnostics.jsonl`, and `rejections.jsonl` under
`<outdir>/dbsnp/<species>/<assembly>/synonyms/`. 

- Historical rsIDs are variant
aliases. 
- Each allele row contains the alternate SPDI and any genomic HGVS
reported on the same allele in the selected chromosome placement. 
- Allele rows link back through `variant_identifier`.
- If a current rsID occurs more than once across a context's inputs, every
occurrence is excluded from both Parquet files and recorded in
`rejections.jsonl` with its input file, line number, and reason
`duplicate_current_rsid`.


## Runtime options

- Use `-profile slurm` with a virtual environment accessible to compute nodes,
  or `-profile conda` to provision the task environment.
- For `-profile docker`, build the shared image from the repository root with
  `docker build -t ensembl-synonyms:0.1.0 nextflow/synonyms/containers`.
  For Singularity, configure the synonym processes to use a SIF or a registry
  image built from the same Dockerfile.

## Tests

From the repository root, with `nf-test` installed, run

```bash
nextflow/synonyms/.venv/bin/python -m unittest discover -s nextflow/synonyms/tests -v
(cd nextflow/synonyms && nf-test test)
```
