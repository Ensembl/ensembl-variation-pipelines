"""Source validation for the synonyms workflow."""

from variation_sources.context import validate_genome_context
from variation_sources.source_config import load_source_config as load_config
from variation_sources.source_config import resolve_source_input

from synonyms.dbsnp.alleles import ASSEMBLY_PATCHES


def _dbsnp_inputs(config_path, settings):
    inputs = settings.get("inputs", {})
    if set(inputs) != {"chromosome"}:
        raise ValueError("dbSNP inputs must contain only 'chromosome'")
    release = settings.get("release")
    if type(release) is int and release > 0:
        release = settings["release"] = str(release)
    if release is not None and (not isinstance(release, str) or not release.strip()):
        raise ValueError("dbSNP release must be a build number, nonempty label, or null")
    chromosome = inputs["chromosome"]
    paths = [chromosome] if isinstance(chromosome, str) else chromosome
    field = "sources.dbSNP.inputs.chromosome"
    if not isinstance(paths, list) or not paths:
        raise ValueError(f"{field} requires a file path or a nonempty list of file paths")
    resolved = [resolve_source_input(config_path, path, field) for path in paths]
    if len(set(resolved)) != len(resolved):
        raise ValueError(f"{field} must list each file once")
    return {"chromosome": resolved}


def _dbsnp_context(context):
    context = validate_genome_context(context)
    if (context["species_taxonomy_id"], context["species_production_name"]) != (9606, "homo_sapiens"):
        raise ValueError("dbSNP requires a human genome context")
    if context["assembly"] not in ASSEMBLY_PATCHES:
        raise ValueError("dbSNP requires GRCh37 or GRCh38")
    return context


def load_source_config(path, *, clinvar_inputs=("vcv",)):
    return load_config(
        path, clinvar_inputs=clinvar_inputs,
        source_validators={"dbSNP": (_dbsnp_inputs, _dbsnp_context)},
    )
