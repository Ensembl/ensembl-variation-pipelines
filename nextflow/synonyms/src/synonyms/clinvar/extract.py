"""Stream ClinVar VCV XML directly into reported variant synonyms."""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from collections.abc import Iterable
from contextlib import ExitStack, closing
from pathlib import Path

from synonyms import __version__
from synonyms.clinvar.parquet import open_synonym_writer
from variation_sources.clinvar.vcv_evidence import iter_vcv_evidence
from variation_sources.clinvar.variants import RejectedRecord
from variation_sources.context import validate_clinvar_context
from variation_sources.provenance import git_revision


def hgvs_reported_type(annotation_type: str | None, value: str | None) -> str | None:
    """Reduce an HGVS annotation to a category, retaining unclassified values."""
    for token in (annotation_type or "").split(","):
        category = token.strip().lower()
        if category in {"genomic", "coding", "protein"}:
            return category
    # Historical HGVS attributes may omit the category from their annotation.
    match = re.search(r":([gcmp])\.", value or "")
    if match:
        return {"g": "genomic", "m": "genomic", "c": "coding", "p": "protein"}[match[1]]
    return None


def reported_synonyms(
    variant: dict, allele: dict | None, *, rcv_accessions: Iterable[str] = (),
    cross_references: list[dict] | None = None,
) -> dict[str, list[dict]]:
    """Render aliases at the level of the source entity that reports them."""
    result = {"variant": {}, "allele": {}}

    def add(value, kind, source, level, reported_type=None) -> None:
        if not isinstance(value, str) or not value.strip():
            return
        value = value.strip()
        key = value, kind, source, reported_type
        result[level].setdefault(key, {
            "value": value, "type": kind, "source": source, "reported_type": reported_type,
        })

    for accession in rcv_accessions:
        add(accession, "ClinVar", "ClinVar", "variant")
    for xref in [*(cross_references or []), *(allele.get("cross_references", []) if allele else [])]:
        if xref["source"] == "ClinGen":
            add(xref["value"], "ClinGen", "ClinGen", "allele", xref.get("type"))
    for identifier in variant["alternative_identifiers"]:
        if re.fullmatch(r"rs[0-9]+", identifier):
            add(identifier, "dbSNP", "dbSNP", "variant")
        elif identifier.startswith("dbVar:"):
            level = "variant"
            if not variant.get("annotations") and identifier.startswith(("dbVar:nssv", "dbVar:essv")):
                level = "allele"
            add(identifier, "dbVar", "dbVar", level)
    for identifier in variant.get("omim_ids", []):
        add(identifier, "OMIM", "OMIM", "variant")
    variant_annotations = variant.get("annotations", {})
    for xref in variant_annotations.get("cross_references", []):
        add(xref["value"], "ClinGen", "ClinGen", "variant", xref.get("type"))
    for level, annotations in (("variant", variant_annotations), ("allele", allele or {})):
        for identifier in annotations.get("omim_ids", []):
            add(identifier, "OMIM", "OMIM", level)
        for name in annotations.get("names", []):
            add(name["value"], "name", "ClinVar", level, name.get("type"))
        for hgvs in annotations.get("hgvs", []):
            add(hgvs["value"], "HGVS", "ClinVar", level,
                hgvs_reported_type(hgvs.get("type"), hgvs["value"]))
        for spdi in annotations.get("spdi", []):
            add(spdi, "SPDI", "ClinVar", level, "CanonicalSPDI")
    return {level: list(items.values()) for level, items in result.items()}


def synonym_records(evidence: dict) -> dict[str, list[dict]]:
    """Render variant and allele synonyms with links to their source parents."""
    variant = evidence["reported_variant"]
    alleles = evidence["allele_evidence"]
    components = variant["components"]
    is_composite = variant.get("is_composite", bool(components))
    if len(alleles) != (len(components) if is_composite else 1):
        raise RejectedRecord("allele_component_count_mismatch")
    provenance = {
        "record_status": evidence.get("record_status"),
        "submissions": evidence.get("submissions", []),
        "warnings": evidence.get("warnings", []),
    }
    result = {"variant": [], "allele": []}

    def render(entity, allele=None, parent=None, cross_references=None, unassigned=False):
        identifier = entity["identifier"]
        allele_identifier = (
            f"ClinVar:Allele:{allele['allele_id']}" if allele and allele.get("allele_id") else None
        )
        if identifier is None and allele_identifier is None:
            raise RejectedRecord("missing_variant_identifier")
        common = {
            "variant_identifier": None if unassigned else identifier,
            "variant_type": entity["variant_type"],
            "parent_variant_identifier": parent,
            **provenance,
        }
        groups = reported_synonyms(
            entity, allele,
            rcv_accessions=evidence["rcv_accessions"] if parent is None else (),
            cross_references=cross_references,
        )
        if not unassigned and (identifier or groups["variant"]):
            result["variant"].append({**common, "synonyms": groups["variant"]})
        if groups["allele"] or allele is not None:
            record = {
                **common,
                "allele_identifier": allele_identifier,
                "synonyms": groups["allele"],
            }
            if unassigned:
                record["warnings"] = [
                    *provenance["warnings"],
                    ("unassigned_haplotype_allele_identifier", None, identifier),
                ]
            result["allele"].append(record)

    cross_references = evidence.get("variant_cross_references", [])
    if not is_composite:
        render(variant, alleles[0], cross_references=cross_references)
    else:
        # Set-level allele references cannot be assigned to a particular member.
        render(variant)
        if cross_references and len(components) > 1:
            render(variant, parent=variant["identifier"], cross_references=cross_references, unassigned=True)
        for component, allele in zip(components, alleles, strict=True):
            render(component, allele, component["parent_identifier"],
                   cross_references if len(components) == 1 else None)
    return result


def extract_synonyms(
    vcv_input: Path, genome_context: dict, variant_records_path: Path,
    allele_records_path: Path, summary_path: Path,
) -> dict:
    """Read the entire VCV input and emit synonyms"""
    vcv_input, variant_records_path, allele_records_path, summary_path = map(
        Path, (vcv_input, variant_records_path, allele_records_path, summary_path))
    rejections_path = summary_path.parent / "rejections.jsonl"
    paths = [path.resolve() for path in (vcv_input, variant_records_path, allele_records_path, summary_path, rejections_path)]
    if len(set(paths)) != len(paths):
        raise ValueError("VCV input, records, summary and rejection paths must be distinct")
    context = validate_clinvar_context(genome_context)
    counts, reasons = Counter(), Counter()
    for path in (variant_records_path, allele_records_path, summary_path):
        path.parent.mkdir(parents=True, exist_ok=True)
    with (
        ExitStack() as writers,
        closing(iter_vcv_evidence(vcv_input, context)) as events,
        rejections_path.open("w", encoding="utf-8") as rejected,
    ):
        for event, evidence in events:
            if event == "metadata":
                header = evidence
                metadata = {
                    **header,
                    "synonym_schema_version": 1,
                    "artifact_kind": "source_evidence",
                    "consumer_version": __version__,
                    "pipeline_revision": git_revision(Path(__file__).resolve().parent),
                }
                outputs = {}
                for level, path in (("variant", variant_records_path), ("allele", allele_records_path)):
                    output_metadata = {
                        **metadata,
                        "schema": "variant_synonyms" if level == "variant" else "variant_allele_synonyms",
                        "target_level": level,
                    }
                    outputs[level] = writers.enter_context(open_synonym_writer(path, level, output_metadata))
                continue
            counts["source_records_seen"] += 1
            if event == "rejection":
                reasons[evidence["reason"]] += 1
                rejected.write(json.dumps({
                    **evidence, "source": header["source"],
                    "source_version": header.get("source_version"),
                }) + "\n")
                continue
            try:
                records = synonym_records(evidence)
            except RejectedRecord as error:
                reasons[error.reason] += 1
                rejected.write(json.dumps({
                    "vcv_accession": evidence["vcv_accession"],
                    "variation_id": evidence["variation_id"],
                    "rcv_accessions": evidence["rcv_accessions"],
                    "reason": error.reason, "details": error.source_value,
                    "source": header["source"],
                    "source_version": header.get("source_version"),
                    "evidence": evidence,
                }) + "\n")
                continue
            for level, output in outputs.items():
                for record in records[level]:
                    output(record)
                    counts[f"{level}_records_emitted"] += 1
                    counts[f"{level}_synonyms_emitted"] += len(record["synonyms"])
                    counts["synonyms_emitted"] += len(record["synonyms"])
    summary = {
        **{key: counts[key] for key in (
            "source_records_seen", "variant_records_emitted", "allele_records_emitted",
            "variant_synonyms_emitted", "allele_synonyms_emitted", "synonyms_emitted",
        )},
        "source_records_rejected": sum(reasons.values()),
        "rejections_by_reason": dict(sorted(reasons.items())),
    }
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vcv-input", required=True, type=Path)
    parser.add_argument("--genome-context", required=True, type=json.loads)
    parser.add_argument("--variant-records", required=True, type=Path, help="Variant Parquet output path")
    parser.add_argument("--allele-records", required=True, type=Path, help="Allele Parquet output path")
    parser.add_argument("--summary", required=True, type=Path)
    args = parser.parse_args()
    extract_synonyms(args.vcv_input, args.genome_context, args.variant_records, args.allele_records, args.summary)


if __name__ == "__main__":
    main()
