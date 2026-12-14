import json

import pytest

from ensembl.variation_utils.vep_config.custom_annotation import (
    PopulationDataConfigBuilder,
)


def test_population_accession(tmp_path):
    config = tmp_path / "population.json"
    entry = {
        "file_location": "data/##ASSEMBLY_ACC##.vcf.gz",
        "short_name": "test",
        "include_fields": [{"fields": {"frequency": "AF"}}],
    }
    config.write_text(json.dumps({"test_.*": [{"files": [entry]}]}))
    builder = PopulationDataConfigBuilder(config, "other_species")
    assert not builder.match()
    builder.species = "test_species"
    assert builder.match() and builder.requires_accession
    with pytest.raises(ValueError, match="Assembly accession required"):
        builder.get_args()
    builder.assembly_accession = "GCA_000001405.29"
    assert builder.get_args() == [
        {
            "file": "data/GCA_000001405.29.vcf.gz",
            "short_name": "test",
            "format": "vcf",
            "fields": ["AF"],
        }
    ]
