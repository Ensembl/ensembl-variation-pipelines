#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import gzip
import json
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from time import monotonic
from urllib.parse import urlsplit

from phenotypes.g2p.g2p_parser import read_gene_mapping
from phenotypes.source_config import load_source_config, validate_gencc_context
from variation_sources.provenance import git_revision, input_file_provenance


COLUMNS = {
    "sgc_id", "version_number", "gene_curie", "gene_symbol", "disease_curie",
    "disease_title", "disease_original_curie", "disease_original_title",
    "classification_title", "moi_title", "submitter_title", "submitted_as_date",
    "submitted_as_public_report_url", "submitted_as_pmids",
}
NON_EVIDENCE_URLS = {
    ("panelapp-aus.org", ""),
    ("clinicalgenome.org", "/docs/gene-disease-validity-standard-operating-procedures-version-11"),
}
PROGRESS_INTERVAL = 100_000


class RejectedRecord(Exception):
    def __init__(self, reason: str, details: str) -> None:
        super().__init__(details)
        self.reason = reason
        self.details = details


def _check_columns(reader: csv.DictReader) -> None:
    fields = reader.fieldnames or []
    missing = COLUMNS.difference(fields)
    if missing:
        raise ValueError(f"Missing GenCC columns: {', '.join(sorted(missing))}")
    if len(fields) != len(set(fields)):
        raise ValueError("Duplicate GenCC column names")


def read_source_config(path: Path) -> tuple[str, dict, dict]:
    config = load_source_config(path)
    if "GenCC" not in config["sources"]:
        raise ValueError("Source configuration must include GenCC")
    settings = config["sources"]["GenCC"]
    if len(settings["contexts"]) != 1:
        raise ValueError("Standalone GenCC parsing requires exactly one context")
    inputs = {name: Path(value) for name, value in settings["inputs"].items() if value is not None}
    return settings["source_name"], inputs, settings["contexts"][0]


def read_mondo(path: Path) -> dict:
    terms = {}
    term = None
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.rstrip("\n")
            if line.startswith("["):
                term = {"obsolete": False, "replaced_by": []} if line == "[Term]" else None
            elif term is not None and ": " in line:
                field, value = line.split(": ", 1)
                if field == "id" and value.startswith("MONDO:"):
                    terms[value] = term
                elif field == "is_obsolete":
                    term["obsolete"] = value == "true"
                elif field == "replaced_by":
                    term["replaced_by"].append(value.split(" ! ", 1)[0])
    if not terms:
        raise ValueError(f"No MONDO terms found in {path}; supply the MONDO OBO file")
    return terms


def current_mondo(identifier: str, terms: dict) -> str | None:
    seen = set()
    while identifier not in seen:
        seen.add(identifier)
        term = terms.get(identifier)
        if term is None:
            return None
        if not term["obsolete"]:
            return identifier
        if len(term["replaced_by"]) != 1:
            return None
        identifier = term["replaced_by"][0]
    return None


def parse_submission(row: dict, gene_mapping: dict) -> tuple[dict, list]:
    for field in (
        "sgc_id", "version_number", "gene_curie", "gene_symbol", "disease_curie",
        "disease_title", "classification_title", "moi_title", "submitter_title",
    ):
        if not row[field]:
            raise RejectedRecord("missing_required_value", field)
    for field, pattern in (
        ("sgc_id", r"SGC-[0-9]+"), ("version_number", r"[1-9][0-9]*"),
        ("gene_curie", r"HGNC:[0-9]+"), ("disease_curie", r"MONDO:[0-9]{7}"),
    ):
        if not re.fullmatch(pattern, row[field]):
            raise RejectedRecord("invalid_identifier", f"{field}: {row[field]}")
    accession = f"{row['sgc_id']}.{row['version_number']}"
    warnings = []
    hgnc_id = row["gene_curie"]
    candidates = gene_mapping.get(hgnc_id, set())
    entity_id = hgnc_id
    if len(candidates) == 1 and re.fullmatch(r"ENSG[0-9]+", next(iter(candidates))):
        entity_id = next(iter(candidates))
    else:
        reason = "missing_gene_mapping" if not candidates else "ambiguous_or_invalid_gene_mapping"
        warnings.append((reason, f"{hgnc_id}: {', '.join(sorted(candidates)) or 'no Ensembl ID'}"))

    terms = [{"accession": row["disease_curie"], "label": row["disease_title"], "source": "MONDO"}]
    original = row["disease_original_curie"]
    if original and original != row["disease_curie"]:
        if re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*:[^\s:]+", original):
            terms.append({
                "accession": original, "label": row["disease_original_title"] or None,
                "source": original.split(":", 1)[0],
            })
        else:
            warnings.append(("invalid_original_disease_id", original))

    last_evaluated_date = None
    value = row["submitted_as_date"]
    if value:
        try:
            evaluated = datetime.fromisoformat(value).date()
            last_evaluated_date = evaluated.isoformat()
            if evaluated.year < 1950:
                warnings.append(("old_assessment_date", value))
        except ValueError:
            warnings.append(("invalid_assessment_date", value))

    publications = []
    seen = set()
    for value in row["submitted_as_pmids"].split(","):
        value = value.strip()
        if not value:
            continue
        if not re.fullmatch(r"[0-9]+", value):
            warnings.append(("invalid_pubmed_id", value))
        elif value not in seen:
            publications.append({"identifier": f"PMID:{value}", "source": "PubMed", "url": None})
            seen.add(value)
    url = row["submitted_as_public_report_url"]
    if url:
        try:
            parsed = urlsplit(url)
            valid = parsed.scheme in ("http", "https") and parsed.hostname and not re.search(r"\s", url)
            parsed.port
        except ValueError:
            valid = False
        if not valid:
            warnings.append(("invalid_public_report_url", url))
        elif (parsed.hostname, parsed.path.rstrip("/")) not in NON_EVIDENCE_URLS or parsed.query or parsed.fragment:
            publications.append({"identifier": url, "source": "URL", "url": url})
    evidence = {"publications": publications, "ega_accessions": [], "statistics": []} if publications else None
    report = {
        "source_accession": accession,
        "reported_phenotypes": [{
            "name": row["disease_title"],
            "reported_phenotype_ontology_terms": terms,
        }],
        "reported_relationship_type": None,
        "reported_analysis_context": None,
        "reported_entity": {
            "identifier": hgnc_id, "alternative_identifiers": [], "entity_type": "Gene",
            "label": row["gene_symbol"],
            "reported_type": None, "focal_allele": None,
            "locations": [], "structural_attributes": {}, "components": [],
        },
        "reported_comparison_allele": None,
        "reported_allele_role": None,
        "reported_genes": [],
        "reported_external_references": [],
        "reported_biological_context": None,
        "evidence": evidence,
        "assessments": [{
            "assessment_type": "association_confidence",
            "assessment_value": row["classification_title"],
            "assessment_level": "submission", "review_status": None,
            "last_evaluated_date": last_evaluated_date,
            "source_accession": accession, "submitters": [row["submitter_title"]],
            "evidence": None, "annotation": None,
        }],
        "annotation": {
            "inheritance_types": [row["moi_title"]], "disease_mechanism": None,
            "allelic_requirement": None, "variation_consequence": None,
        },
    }
    return {
        "phenotype": {
            "phenotype_name": row["disease_title"], "mapped_terms": [],
            "ontology_accessions": [], "measurement": None,
        },
        "entity": {"identifier": entity_id, "type": "Gene", "label": row["gene_symbol"]},
        "somatic_status": "unspecified", "source_reports": [report],
    }, warnings


def combine_submissions(records: list[dict]) -> dict:
    return {
        **records[0],
        "source_reports": [report for record in records for report in record["source_reports"]],
    }


def group_submissions(records: list[dict], terms: dict):
    parent = {}

    def find(key):
        parent.setdefault(key, key)
        while parent[key] != key:
            parent[key] = parent[parent[key]]
            key = parent[key]
        return key

    def union(left, right):
        parent[find(right)] = find(left)

    by_name = defaultdict(list)
    keyed = []
    for record in records:
        report = record["source_reports"][0]
        gene = report["reported_entity"]["identifier"]
        identifier = report["reported_phenotypes"][0]["reported_phenotype_ontology_terms"][0]["accession"]
        key = gene, identifier
        find(key)
        target = current_mondo(identifier, terms)
        if target:
            union(key, (gene, target))
        by_name[gene, record["phenotype"]["phenotype_name"]].append(identifier)
        keyed.append((key, record))

    for (gene, name), identifiers in by_name.items():
        identifiers = set(identifiers)
        active = {identifier for identifier in identifiers if identifier in terms and not terms[identifier]["obsolete"]}
        obsolete = {identifier for identifier in identifiers if terms.get(identifier, {}).get("obsolete")}
        if len(identifiers) > 1 and len(active) == 1 and len(obsolete) == len(identifiers) - 1:
            for identifier in identifiers:
                union((gene, identifier), (gene, next(iter(active))))

    groups = defaultdict(list)
    for key, record in keyed:
        groups[find(key)].append((key[1], record))
    for members in groups.values():
        active = {identifier for identifier, record in members if identifier in terms and not terms[identifier]["obsolete"]}
        names = {
            record["phenotype"]["phenotype_name"] for identifier, record in members
            if not active or identifier in active
        }
        warnings = []
        if len(active) > 1 or len(names) != 1:
            details = "; ".join(sorted({f"{identifier}: {record['phenotype']['phenotype_name']}" for identifier, record in members}))
            original_groups = defaultdict(list)
            for identifier, record in members:
                original_groups[identifier, record["phenotype"]["phenotype_name"]].append(record)
                accession = record["source_reports"][0]["source_accession"]
                warnings.append((accession, "ambiguous_association_group", details))
            for subgroup in original_groups.values():
                yield combine_submissions(subgroup), warnings
                warnings = []
        else:
            record = combine_submissions([record for identifier, record in members])
            record["phenotype"] = {**record["phenotype"], "phenotype_name": next(iter(names))}
            yield record, warnings


def source_version(last_modified: str | None) -> str | None:
    if not last_modified:
        return None
    try:
        timestamp = parsedate_to_datetime(last_modified)
        if timestamp.tzinfo is not None:
            return timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    except (ValueError, OverflowError):
        pass
    return None


def parse_gencc(
    data_path: Path, gene_id_mapping: Path, mondo_path: Path, records_path: Path, *,
    source_name: str, genome_context: dict, pipeline_directory: Path | None = None,
    last_modified: str | None = None,
) -> dict:
    started = monotonic()
    context = validate_gencc_context(genome_context)
    if not isinstance(source_name, str) or not source_name.strip():
        raise ValueError("Source name must be a non-empty string")
    inputs = (data_path, gene_id_mapping, mondo_path)
    outputs = (records_path, records_path.parent / "warnings.txt", records_path.parent / "rejections.txt")
    if {path.resolve() for path in outputs} & {Path(__file__).resolve(), *(path.resolve() for path in inputs)}:
        raise ValueError("Output paths must not overwrite an input or the parser")
    if len({path.resolve() for path in outputs}) != len(outputs):
        raise ValueError("Records, warnings and rejections must have different paths")
    if any(path.exists() for path in outputs):
        raise ValueError("Output files already exist; choose a fresh --outdir")
    print(f"[Parsing {source_name}] Starting: {data_path}", file=sys.stderr, flush=True)
    print(f"[Parsing {source_name}] Reading HGNC mapping", file=sys.stderr, flush=True)
    gene_mapping = read_gene_mapping(gene_id_mapping)
    print(f"[Parsing {source_name}] Reading MONDO ontology", file=sys.stderr, flush=True)
    terms = read_mondo(mondo_path)
    release_version = source_version(last_modified)
    run = {
        "source_name": source_name, "source_version": release_version,
        **input_file_provenance(inputs), "pipeline_run_date": date.today().isoformat(),
        "pipeline_revision": git_revision(pipeline_directory or Path(__file__).resolve().parent),
    }
    version_warning = f"Source version unavailable for {data_path.name}; recording source_version=null. Input checksum retained."
    if release_version is None:
        print(f"[Parsing {source_name}] WARNING: {version_warning}", file=sys.stderr, flush=True)
    records_path.parent.mkdir(parents=True, exist_ok=True)
    counts = Counter()
    records = []
    opener = gzip.open if data_path.suffix == ".gz" else open
    with opener(data_path, "rt", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, delimiter="\t", strict=True)
        _check_columns(reader)
        with outputs[1].open("x", newline="") as warnings_handle, outputs[2].open("x", newline="") as rejections_handle:
            warnings_writer = csv.writer(warnings_handle, delimiter="\t")
            rejections_writer = csv.writer(rejections_handle, delimiter="\t")
            warnings_writer.writerow(["SGC", "warning", "details"])
            rejections_writer.writerow(["SGC", "rejection_reason", "details"])
            if release_version is None:
                warnings_writer.writerow(["", "unknown_source_version", version_warning])
                counts["n_warnings"] += 1
            seen = set()
            print(f"[Parsing {source_name}] Reading submissions", file=sys.stderr, flush=True)
            for row in reader:
                counts["n_records_seen"] += 1
                accession = (row.get("sgc_id") or "").strip()
                version = (row.get("version_number") or "").strip()
                if accession and version:
                    accession = f"{accession}.{version}"
                try:
                    if None in row or any(value is None for value in row.values()):
                        raise RejectedRecord("invalid_tsv_row", f"TSV line {reader.line_num}: incorrect number of fields")
                    row = {field: row[field].strip() for field in COLUMNS}
                    record, warnings = parse_submission(row, gene_mapping)
                    accession = record["source_reports"][0]["source_accession"]
                    if accession in seen:
                        warnings.append(("duplicate_sgc_accession", accession))
                    seen.add(accession)
                    if row["disease_curie"] not in terms:
                        warnings.append(("unknown_mondo_id", row["disease_curie"]))
                    records.append(record)
                    counts["n_accepted"] += 1
                    for reason, details in warnings:
                        warnings_writer.writerow([accession, reason, details])
                        counts["n_warnings"] += 1
                except RejectedRecord as error:
                    rejections_writer.writerow([accession, error.reason, error.details])
                    counts["n_rejected"] += 1
                if counts["n_records_seen"] % PROGRESS_INTERVAL == 0:
                    print(f"[Parsing {source_name}] {counts['n_records_seen']:,} submissions processed; elapsed {monotonic() - started:.0f}s", file=sys.stderr, flush=True)
            print(f"[Parsing {source_name}] Grouping associations", file=sys.stderr, flush=True)
            with records_path.open("x", encoding="utf-8") as records_handle:
                records_handle.write(json.dumps({"metadata": {"source": source_name, "genome_context": context, "import_run": run}}) + "\n")
                for record, warnings in group_submissions(records, terms):
                    records_handle.write(json.dumps(record, ensure_ascii=False) + "\n")
                    counts["n_records_emitted"] += 1
                    for accession, reason, details in warnings:
                        warnings_writer.writerow([accession, reason, details])
                        counts["n_warnings"] += 1
    print(
        f"[Parsing {source_name}] Complete: {counts['n_records_seen']:,} submissions processed; "
        f"{counts['n_accepted']:,} accepted; {counts['n_rejected']:,} rejected; "
        f"{counts['n_records_emitted']:,} associations emitted; {counts['n_warnings']:,} warnings; "
        f"elapsed {monotonic() - started:.0f}s",
        file=sys.stderr, flush=True,
    )
    return dict(counts)


def main() -> int:
    parser = argparse.ArgumentParser(description="Parse local GenCC TSV, HGNC and MONDO files into phenotype JSONL.")
    context = parser.add_mutually_exclusive_group(required=True)
    context.add_argument("--source-config", type=Path)
    context.add_argument("--genome-context", type=json.loads)
    parser.add_argument("--input", type=Path)
    parser.add_argument("--gene-id-mapping", type=Path)
    parser.add_argument("--mondo", type=Path)
    parser.add_argument("--source-name")
    parser.add_argument("--source-last-modified", help="GenCC release header captured by the downloader")
    parser.add_argument("--pipeline-directory", type=Path)
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--outdir", type=Path)
    output.add_argument("--records", type=Path)
    args = parser.parse_args()
    try:
        if args.source_config:
            if args.source_name is not None:
                raise ValueError("Use the source name from --source-config, or supply --genome-context")
            source, inputs, context = read_source_config(args.source_config)
        else:
            source, inputs, context = args.source_name, {}, args.genome_context
        data = args.input or inputs.get("data")
        mapping = args.gene_id_mapping or inputs.get("gene_id_mapping")
        mondo = args.mondo or inputs.get("mondo")
        if any(path is None for path in (data, mapping, mondo)):
            raise ValueError("Supply local GenCC, HGNC and MONDO files; this standalone parser does not download inputs")
        records = args.records or args.outdir / "gencc_output.jsonl"
        if args.source_config and args.source_config.resolve() in {
            path.resolve() for path in (records, records.parent / "warnings.txt", records.parent / "rejections.txt")
        }:
            raise ValueError("Output paths must not overwrite the source config")
        parse_gencc(
            data, mapping, mondo, records, source_name=source, genome_context=context,
            pipeline_directory=args.pipeline_directory, last_modified=args.source_last_modified,
        )
    except (OSError, ValueError, csv.Error) as error:
        print(f"[Parsing GenCC] Failed: {error}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
