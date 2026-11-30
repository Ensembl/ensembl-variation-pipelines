# ClinVar synonyms

Extracts variant and allele synonyms from ClinVar VCV XML.

## Run

From the repository root, run

```bash
uv sync --locked --project nextflow/synonyms
nextflow run nextflow/synonyms -profile standard
```

The default configuration is `assets/source_config.json`. Use `--source_config`
to select another file. Set `sources.ClinVar.inputs.vcv` to a local XML or XML.GZ
file, or leave it null to download the latest VCV release. Use `--outdir` to
override `results/synonyms`.

Use `-profile slurm` for cluster runs with a virtual environment accessible to
compute nodes. Conda, Docker, and Singularity profiles are also available.
Extraction reruns with `-resume`. Download tasks can be reused.

For standalone extraction options, run
`uv run --project nextflow/synonyms python -m synonyms.clinvar.extract --help`.

## Output

Each genome context writes these files under
`<outdir>/clinvar/<species>/<assembly>/synonyms/`.

| File | Contents |
| --- | --- |
| `clinvar.variant_synonyms.jsonl` | Variant, haplotype, and genotype aliases, including dbSNP rsIDs and OMIM IDs reported on a haplotype or genotype. |
| `clinvar.variant_allele_synonyms.jsonl` | ClinVar Allele IDs and allele aliases, including HGVS, SPDI, and OMIM IDs reported on an allele. |
| `clinvar.summary.json` | Counts of processed archives, emitted records and aliases, and rejections. |
| `rejections.jsonl` | Records that could not be extracted, with reasons. |

Members use their own unversioned VCV accession in `variant_identifier` when
ClinVar reports a Variation ID. `parent_variant_identifier` links each member to
its haplotype or genotype. The source report includes the archive's VCV
accession, Variation ID, and `rcv_accessions` list. Alias extraction is independent
of assembly placement.

## Tests

From the repository root, run

```bash
nextflow/synonyms/.venv/bin/python -m unittest discover -s nextflow/synonyms/tests -v
(cd nextflow/synonyms && nf-test test)
```
