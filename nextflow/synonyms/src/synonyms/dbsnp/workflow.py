"""Build chromosome evidence and publish dbSNP variant and allele synonyms."""

import argparse
import json
import shutil
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from synonyms import __version__
from synonyms.clinvar.parquet import open_synonym_writer
from synonyms.dbsnp.alleles import ASSEMBLY_PATCHES, PLACEMENT_SCHEMA, allele_synonyms, iter_allele_evidence
from synonyms.dbsnp.merges import (
    HISTORY_SCHEMA,
    index_chromosome,
    iter_duplicate_rejections,
    iter_history_evidence,
)
from variation_sources.provenance import input_file_provenance


def extract_chromosome(path: Path, output: Path, assemblies) -> None:
    """Write one reusable chromosome evidence directory."""
    output.mkdir()
    counts = Counter(records_seen=0, unsupported_snapshots=0, indexed_records=0, rejections=0)
    with (
        closing(sqlite3.connect(output / "history.sqlite")) as db,
        (output / "rejections.jsonl").open("w", encoding="utf-8") as rejections,
    ):
        db.executescript(HISTORY_SCHEMA + PLACEMENT_SCHEMA)
        for rejection in index_chromosome(db, path, counts, assemblies=assemblies):
            counts["rejections"] += 1
            rejections.write(json.dumps(rejection) + "\n")
    metadata = {**input_file_provenance([path]), **counts}
    (output / "input.json").write_text(json.dumps(metadata) + "\n", encoding="utf-8")


def _combine_evidence(db, chromosome_evidence):
    db.executescript(HISTORY_SCHEMA + PLACEMENT_SCHEMA)
    for input_index, evidence in enumerate(chromosome_evidence, 1):
        source = (evidence / "history.sqlite").resolve().as_uri()
        db.execute("ATTACH DATABASE ? AS chromosome", (f"{source}?mode=ro",))
        with db:
            db.execute(
                "INSERT INTO duplicate_current_record SELECT rsid, ?, line "
                "FROM chromosome.duplicate_current_record",
                (input_index,),
            )
            db.execute(
                "INSERT INTO duplicate_current_record SELECT incoming.rsid, ?, incoming.line "
                "FROM chromosome.current_rsid AS incoming JOIN current_rsid USING (rsid)",
                (input_index,),
            )
            db.execute(
                "INSERT OR IGNORE INTO current_rsid SELECT rsid, variant_type, ?, line "
                "FROM chromosome.current_rsid",
                (input_index,),
            )
            db.execute("INSERT OR IGNORE INTO history SELECT * FROM chromosome.history")
            db.execute("INSERT OR IGNORE INTO placement SELECT * FROM chromosome.placement")
        db.execute("DETACH DATABASE chromosome")


def _resolve_history(db, diagnostics):
    db.execute(
        "CREATE TABLE alias (current TEXT, old TEXT, PRIMARY KEY (current, old)) WITHOUT ROWID",
    )
    counts = Counter(aliases=0, unresolved=0)
    reasons = Counter()
    with diagnostics.open("w", encoding="utf-8") as stream, db:
        for kind, record in iter_history_evidence(db):
            if kind == "alias":
                db.execute(
                    "INSERT INTO alias VALUES (?, ?)",
                    (record["variant_identifier"][2:], record["synonym"]["value"][2:]),
                )
                counts["aliases"] += 1
            else:
                stream.write(json.dumps(record) + "\n")
                counts["unresolved"] += 1
                reasons.update(record["reasons"])
    return {"history": dict(counts), "diagnostics": dict(reasons)}


def _variant_rows(db):
    rows = db.execute(
        "SELECT rsid, variant_type, alias.old FROM loadable_current_rsid "
        "LEFT JOIN alias ON alias.current = loadable_current_rsid.rsid ORDER BY rsid, alias.old",
    )
    for (rsid, variant_type), records in groupby(rows, key=lambda row: row[:2]):
        yield {
            "variant_identifier": f"rs{rsid}",
            "variant_type": variant_type,
            "parent_variant_identifier": None,
            "record_status": "current",
            "submissions": [],
            "warnings": [],
            "synonyms": [
                {"value": f"rs{old}", "source": "dbSNP", "type": "dbSNP", "reported_type": "merged"}
                for _, _, old in records if old is not None
            ],
        }


def _write_context(db, directory, context, metadata):
    assembly = context["assembly"]
    counts = Counter(variant_records_emitted=0, allele_records_emitted=0, allele_synonyms_emitted=0)
    placement_issues = Counter()
    metadata = {**metadata, "genome_context": context}
    with (
        open_synonym_writer(directory / "dbsnp.variant_synonyms.parquet", "variant", {
            **metadata, "schema": "variant_synonyms", "target_level": "variant",
        }) as write_variant,
        open_synonym_writer(directory / "dbsnp.variant_allele_synonyms.parquet", "allele", {
            **metadata, "schema": "variant_allele_synonyms", "target_level": "allele",
        }) as write_allele,
    ):
        for variant, (rsid, issue, alleles) in zip(
            _variant_rows(db), iter_allele_evidence(db, assembly), strict=True,
        ):
            if variant["variant_identifier"] != f"rs{rsid}":
                raise ValueError(f"Allele evidence is out of order for rs{rsid}")
            if issue:
                placement_issues[issue] += 1
                variant["warnings"] = [(issue, None, assembly)]
            write_variant(variant)
            counts["variant_records_emitted"] += 1
            for spdi, hgvs in sorted(alleles.items()):
                synonyms = allele_synonyms(spdi, hgvs)
                write_allele({**variant, "allele_identifier": None, "synonyms": synonyms})
                counts["allele_records_emitted"] += 1
                counts["allele_synonyms_emitted"] += len(synonyms)
    return {**counts, "placement_issues": dict(placement_issues)}


def _publish_contexts(chromosome_evidence, contexts, release, output):
    inputs = [
        json.loads((directory / "input.json").read_text(encoding="utf-8"))
        for directory in chromosome_evidence
    ]
    metadata = {
        "source": "dbSNP",
        "source_version": release,
        "file_names": [source["file_names"][0] for source in inputs],
        "file_checksums": [source["file_checksums"][0] for source in inputs],
        "synonym_schema_version": 1,
        "artifact_kind": "source_evidence",
        "consumer_version": __version__,
    }
    with (
        TemporaryDirectory(prefix="dbsnp-history-", dir=Path.cwd()) as scratch,
        closing(sqlite3.connect(Path(scratch) / "history.sqlite", uri=True)) as db,
    ):
        diagnostics = Path(scratch) / "history_diagnostics.jsonl"
        _combine_evidence(db, chromosome_evidence)
        rejections = Path(scratch) / "rejections.jsonl"
        duplicate_records = 0
        with rejections.open("wb") as stream:
            for evidence in chromosome_evidence:
                with (evidence / "rejections.jsonl").open("rb") as source:
                    shutil.copyfileobj(source, stream)
            for rejection in iter_duplicate_rejections(db, metadata["file_names"]):
                duplicate_records += 1
                stream.write((json.dumps(rejection) + "\n").encode())
        history = _resolve_history(db, diagnostics)
        for context in contexts:
            directory = output / context["species_production_name"] / context["assembly"] / "synonyms"
            directory.mkdir(parents=True)
            counts = _write_context(db, directory, context, metadata)
            summary = {
                "inputs": inputs,
                "source_version": release,
                "variant_synonyms_emitted": history["history"]["aliases"],
                "duplicate_current_records_rejected": duplicate_records,
                **counts,
                **history,
            }
            (directory / "dbsnp.summary.json").write_text(
                json.dumps(summary, indent=2) + "\n", encoding="utf-8",
            )
            shutil.copyfile(diagnostics, directory / diagnostics.name)
            shutil.copyfile(rejections, directory / rejections.name)


def publish_synonyms(chromosome_evidence, settings, output: Path) -> None:
    """Resolve history separately for each distinct set of context inputs."""
    evidence_by_name = {directory.name: directory for directory in chromosome_evidence}
    groups = defaultdict(list)
    for context in settings["contexts"]:
        metadata_context = dict(context)
        names = tuple(metadata_context.pop("chromosome_evidence", evidence_by_name))
        groups[names].append(metadata_context)

    output.mkdir()
    for names, contexts in groups.items():
        inputs = [evidence_by_name[name] for name in names]
        _publish_contexts(inputs, contexts, settings.get("release"), output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    extract = commands.add_parser("extract")
    extract.add_argument("--chromosome", type=Path, required=True)
    extract.add_argument("--output", type=Path, required=True)
    extract.add_argument("--assemblies", nargs="+", choices=ASSEMBLY_PATCHES, default=tuple(ASSEMBLY_PATCHES))
    publish = commands.add_parser("publish")
    publish.add_argument("--evidence", type=Path, nargs="+", required=True)
    publish.add_argument("--settings", type=json.loads, required=True)
    publish.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "extract":
        extract_chromosome(args.chromosome, args.output, args.assemblies)
    else:
        publish_synonyms(args.evidence, args.settings, args.output)


if __name__ == "__main__":
    main()
