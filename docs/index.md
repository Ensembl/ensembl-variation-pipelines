# Configure VCF prepper

Run from `nextflow/vcf_prepper`. Supplying `--vep_config` selects the
JSON-driven workflow. Omit it to keep the original configuration generator,
including its overwrite flags, conservation preprocessing, automatic plant
SIFT selection and structural-variant plugin defaults.

## Prepare a run

Use Nextflow 24.04.3 as in CI, Python 3.12 or later, a MySQL client, HTSlib,
bcftools, samtools, Perl with JSON, and the Ensembl and VEP checkouts.
Use trusted inputs and a shared filesystem visible to your job containers.
Run `make install-deps` and activate `.venv/bin/activate`. Set ENSEMBL_ROOT_DIR
to the parent of ensembl-vep, ensembl, ensembl-variation and VEP_plugins.
Set PLUGIN_DATA_DIR for plugins and FTP_NFS_DIR and OLD_FTP_NFS_DIR for
current and legacy mirrors. The INI needs core and metadata connection
sections. Use the examples under `assets/examples/` as templates and
replace sample locations with indexed files for your species. Both mirror
variables accept a local directory or HTTP(S) root. An unset variable selects
the public server when discovery is needed.

```bash
nextflow run main.nf -profile slurm \
  --repo_dir "$ENSEMBL_ROOT_DIR" --version 110 --release_id 6 \
  --ini_file "$PWD/run.ini" --input_config "$PWD/inputs.json" \
  --vep_config "$PWD/annotation.json" \
  --output_dir "$PWD/results" --temp_dir "$PWD/resources" \
  --skip_tracks 1 --skip_stats 1
```

Use a fresh resource directory when changing genome releases. The configured
path reuses existing chromosome sizes and synonyms. Use `--version` for the
core schema release. Use `--release_id` to choose the genebuild dataset for GFF discovery.
The example requests annotation only. Enable statistics when the annotation
fields required by your population data are present.

## Input JSON

Each genome key maps to a list. Each entry needs a genome UUID, species,
assembly, source name, file type and location. Keep genome metadata consistent
for a UUID and give each file a distinct source name. For one combined VCF,
use `"source_name": "MULTIPLE"` with a `sources` array of catalogue names.
Local and remote files need an adjacent .tbi or .csi index.

```json
{
  "homo_sapiens_grch38": [{
    "genome_uuid": "2b5fb047-5992-4dfb-b2fa-1fb4e18d1abb",
    "species": "homo_sapiens",
    "assembly": "GRCh38",
    "source_name": "dbSNP",
    "file_type": "local",
    "file_location": "/data/dbsnp.vcf.gz"
  }]
}
```

## Annotation JSON

Enable a GFF or a cache when running VEP. FASTA defaults to active.
Provide indexed FASTA and GFF paths with `file`, a resource directory
with `dir`, or use the mirror settings for discovery. Use `factory: old`
for legacy FASTA and cache discovery. The current layout supports GFF.
Configure plugin and custom annotation lists with `plugins.conf` and
`custom_annotations.conf`. Set `keyed` for named plugin arguments.
Frequency annotations use `--population_data_file`.

```json
{
  "annotation_source": {
    "gff": {"active": true},
    "fasta": {"active": true}
  },
  "default_options": {"force_overwrite": 1, "vcf": 1, "offline": 1},
  "plugins": {"conf": []},
  "custom_annotations": {"conf": []}
}
```

## Configured defaults

Run `python bin/validate_config.py --help` to list parameters without loading
VEP. With the repositories available, `nextflow run main.nf --help` prints
the same list. Configured launches validate parameters and both JSON files
using Python jsonschema before scheduling tasks. CI checks the examples.

| Option | Default | Effect |
|---|---|---|
| `--vep_config` | unset | Selects the original workflow unless supplied |
| `--version`, `--release_id` | 110, 6 | Core release and genebuild dataset release |
| `--repo_dir` | ENSEMBL_ROOT_DIR or launch directory | Parent of Ensembl repositories |
| `--input_config`, `--ini_file` | assets/input_sources.json, assets/DEFAULT.ini | Supply your own source list and connection file |
| `--output_dir`, `--temp_dir` | launch directory, output directory/tmp | Published API and tracks, prepared resources |
| `--skip_vep`, `--skip_tracks`, `--skip_stats` | 0, 0, 0 | Run all stages |
| `--structural_variant` | 0 | Use short-variant track conversion |
| `--bin_size` | 250000 | VEP batch size |
| `--remove_nonunique_ids`, `--remove_patch_regions`, `--rename_clinvar_ids` | 0, 1, 1 | Input filtering and identifier formatting |
| `--rank_file`, `--bed_fields` | assets/variation_consequnce_rank.json, assets/short_variant_bedfields.json | Track definitions |
| `--sources_meta_file` | assets/sources_meta.json | Source metadata for formatting |
| `--population_data_file` | context dependent | Frequency configuration uses assets/population_data.json by default. Set an empty string to disable representative frequency statistics for pre-annotated input |
| `--queue`, `--queue_size` | production, 1200 | Executor queue settings |

The legacy path uses release 108. Set output and repository roots in runtime configuration. The options
`use_old_infra`, `use_vep_cache`, `cache_dir`, `fasta_dir`, `gff_dir`,
`conservation_data_dir`, `force_create_config` and the four `overwrite_*`
switches apply to the original generator. For configured runs, set resource
locations and factories in JSON. Cache accepts only `dir` or old discovery.
GFF accepts only current discovery. FASTA supports either layout. Never
provide both a file and a directory for one resource.

See [testing and outputs](testing.md) for supported combinations.

Set `PLUGIN_DATA_DIR` to the plugin data root. REVEL reads
`REVEL/new_tabbed_revel_<assembly>.tsv.gz` (lowercase assembly). Conservation
reads `Conservation/gerp_conservation_scores.<species>.<assembly>.bw` under that root.
The image defaults to the supported Python minimum for binary wheel availability.
Override it at build time with `--build-arg PYTHON_IMAGE=...`.

For bundled population paths, set `VARIATION_DATA_DIR` for gnomAD,
`OLD_FTP_NFS_DIR` for the release mirror and `CUSTOM_DATA_DIR` for custom
annotations. You can instead pass `--population_data_file` with explicit paths.
