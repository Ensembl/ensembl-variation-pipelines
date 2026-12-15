"""Read source settings and resolve literal input paths against their config."""

import json
from functools import partial
from pathlib import Path

from variation_sources.context import validate_clinvar_context

__all__ = [
    "DEFAULT_SOURCE_CONFIG", "load_source_config", "resolve_source_input", "validate_clinvar_context",
]

DEFAULT_SOURCE_CONFIG = Path(__file__).resolve().parents[2] / "assets/source_config.json"


def load_source_config(
    path: str | Path = DEFAULT_SOURCE_CONFIG, *, clinvar_inputs=("rcv", "vcv"),
    source_validators=None,
) -> dict:
    """Load source configuration with validated contexts and resolved inputs.

    Resolve nonnull paths for the selected ClinVar inputs relative to the config and
    require existing literal files. Return the loaded dictionary with source
    names, normalized contexts and both input keys populated. Null inputs
    remain available for workflow downloads.
    Consumers can provide input and context validators for additional sources.

    Raise ValueError for unsupported sources, invalid settings or duplicate
    species/assembly contexts. JSON decoding and file access errors propagate.
    """
    config_path = Path(path).resolve()
    with config_path.open(encoding="utf-8") as handle:
        config = json.load(handle)
    sources = config.get("sources") if isinstance(config, dict) else None
    if not isinstance(sources, dict) or not sources:
        raise ValueError("Source configuration must contain a non-empty sources object")
    source_validators = source_validators or {}
    for source, settings in sources.items():
        if source != "ClinVar" and source not in source_validators:
            raise ValueError(f"No workflow is implemented for source {source!r}")
        contexts = settings.get("contexts") if isinstance(settings, dict) else None
        if not isinstance(contexts, list) or not contexts:
            raise ValueError(
                f"Source {source!r} must contain a non-empty contexts list"
            )
        inputs = settings.get("inputs", {})
        if not isinstance(inputs, dict):
            raise ValueError(f"Source {source!r} inputs must be an object")
        if source == "ClinVar":
            validate_context = validate_clinvar_context
            resolved_inputs = {"rcv": None, "vcv": None}
            for name, input_path in inputs.items():
                if name not in {"rcv", "vcv"}:
                    raise ValueError(f"Unknown ClinVar input {name!r}; use 'rcv' or 'vcv'")
                if name in clinvar_inputs and input_path is not None:
                    resolved_inputs[name] = resolve_source_input(
                        config_path, input_path, f"sources.{source}.inputs.{name}",
                    )
            settings["inputs"] = resolved_inputs
        else:
            validate_inputs, validate_source_context = source_validators[source]
            settings["inputs"] = validate_inputs(config_path, settings)
            validate_context = partial(
                validate_source_context, config_path=config_path, source_inputs=settings["inputs"],
            )
        settings["source_name"] = source
        seen = set()
        validated = []
        for context in contexts:
            context = validate_context(context)
            key = (context["species_production_name"], context["assembly"])
            if key in seen:
                raise ValueError(
                    f"Duplicate context {source}/{key[0]}/{key[1]} in source configuration"
                )
            seen.add(key)
            validated.append(context)
        settings["contexts"] = validated
    return config


def resolve_source_input(config_path: Path, input_path: str, field: str) -> str:
    """Resolve one existing literal input relative to the configuration file."""
    if not isinstance(input_path, str) or not input_path.strip():
        raise ValueError(f"{field} must be a file path or null")
    if any(character in input_path for character in "*?[]{}"):
        raise ValueError(f"{field} requires one literal file path, not a wildcard")
    input_file = (config_path.parent / input_path).resolve()
    if not input_file.is_file():
        raise ValueError(f"{field} is not a file: {input_file}")
    return str(input_file)
