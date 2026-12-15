# ensembl-variation-pipelines

## Pipelines

Browse [all Nextflow pipelines](nextflow/) or start with the
[VCF prepper guide](docs/index.md). Shared [Python utilities](src/python/)
and [Rust converters](src/rust/ensembl/) have their own build instructions.

- [vep_prepper](nextflow/vep_prepper/README.md)
- [vcf_prepper](nextflow/vcf_prepper/README.md)

## Scripts

- [create_input_config.py](scripts/create_input_config.py)
Create input config JSON file as required by vcf_prepper pipeline.
- [create_metadata_payload.py](scripts/create_metadata_payload.py)
Create payloads with statistics and variation example for submission to metadata database
- [create_track_api_metadata.py](scripts/create_track_api_metadata.py)
Create JSON with metadata about tracks needed for track API
