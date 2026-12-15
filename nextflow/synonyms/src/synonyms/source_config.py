"""Source validation for the synonyms workflow."""

from variation_sources.context import validate_genome_context
from variation_sources.source_config import load_source_config as load_config
from variation_sources.source_config import resolve_source_input

from synonyms.dbsnp.alleles import ASSEMBLY_PATCHES


def _chromosome_inputs(config_path, inputs, field):
    if not isinstance(inputs, dict) or set(inputs) != {"chromosome"}:
        raise ValueError(f"{field} must contain only 'chromosome'")
    chromosome = inputs["chromosome"]
    paths = [chromosome] if isinstance(chromosome, str) else chromosome
    field = f"{field}.chromosome"
    if not isinstance(paths, list) or not paths:
        raise ValueError(f"{field} requires a file path or a nonempty list of file paths")
    resolved = [resolve_source_input(config_path, path, field) for path in paths]
    if len(set(resolved)) != len(resolved):
        raise ValueError(f"{field} must list each file once")
    return {"chromosome": resolved}


def _dbsnp_inputs(config_path, settings):
    release = settings.get("release")
    if type(release) is int and release > 0:
        release = settings["release"] = str(release)
    if release is not None and (not isinstance(release, str) or not release.strip()):
        raise ValueError("dbSNP release must be a build number, nonempty label, or null")
    inputs = settings.get("inputs", {})
    return _chromosome_inputs(config_path, inputs, "sources.dbSNP.inputs") if inputs else {}


def _dbsnp_context(raw_context, *, config_path, source_inputs):
    context = validate_genome_context(raw_context)
    if (context["species_taxonomy_id"], context["species_production_name"]) != (9606, "homo_sapiens"):
        raise ValueError("dbSNP requires a human genome context")
    assembly = context["assembly"]
    if assembly not in ASSEMBLY_PATCHES:
        raise ValueError("dbSNP requires GRCh37 or GRCh38")
    field = f"sources.dbSNP.contexts[{assembly}].inputs"
    if "inputs" in raw_context:
        inputs = _chromosome_inputs(config_path, raw_context["inputs"], field)
    elif source_inputs:
        inputs = source_inputs
    else:
        raise ValueError(f"{field}.chromosome is required when sources.dbSNP.inputs.chromosome is absent")
    return {**context, "inputs": inputs}


def load_source_config(path, *, clinvar_inputs=("vcv",)):
    return load_config(
        path, clinvar_inputs=clinvar_inputs,
        source_validators={"dbSNP": (_dbsnp_inputs, _dbsnp_context)},
    )
