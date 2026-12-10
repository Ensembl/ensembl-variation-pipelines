from pathlib import Path

from variation_sources.context import validate_clinvar_context, validate_genome_context
from variation_sources.source_config import load_source_config as _load_source_config


DEFAULT_SOURCE_CONFIG = Path(__file__).resolve().parents[2] / "assets/phenotypes_config.json"


def validate_g2p_context(context: dict) -> dict:
    context = validate_genome_context(context)
    if (
        context["species_taxonomy_id"] != 9606
        or context["species_production_name"] != "homo_sapiens"
    ):
        raise ValueError("G2P/HGNC inputs require human context: 9606 and homo_sapiens")
    return context


def validate_gwascatalog_context(context: dict) -> dict:
    context = validate_genome_context(context)
    if (
        context["species_taxonomy_id"] != 9606
        or context["species_production_name"] != "homo_sapiens"
        or context["assembly"] != "GRCh38"
    ):
        raise ValueError("GWAS Catalog mappings require human GRCh38: 9606 and homo_sapiens")
    return context


def validate_gencc_context(context: dict) -> dict:
    context = validate_genome_context(context)
    if (
        context["species_taxonomy_id"] != 9606
        or context["species_production_name"] != "homo_sapiens"
    ):
        raise ValueError("GenCC inputs require human context: 9606 and homo_sapiens")
    return context


def load_source_config(path: str | Path = DEFAULT_SOURCE_CONFIG) -> dict:
    config = _load_source_config(path, source_rules={
        "ClinVar": (("rcv", "vcv"), validate_clinvar_context),
        "G2P": (("data", "gene_id_mapping"), validate_g2p_context),
        "GWAS_Catalog": (("data", "study_builds"), validate_gwascatalog_context),
        "GenCC": (("data", "gene_id_mapping", "mondo"), validate_gencc_context),
    })
    if "GenCC" in config["sources"]:
        inputs = config["sources"]["GenCC"]["inputs"]
        missing = [name for name, value in inputs.items() if value is None]
        if missing:
            raise ValueError(f"GenCC requires local input files for: {', '.join(missing)}")
    return config
