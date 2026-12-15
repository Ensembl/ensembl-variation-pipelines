"""Read source-reported genomic allele descriptions from RefSNP placements."""

import json
from collections import defaultdict
from itertools import groupby


ASSEMBLY_PATCHES = {"GRCh37": "GRCh37.p13", "GRCh38": "GRCh38.p14"}

PLACEMENT_SCHEMA = """
CREATE TABLE placement (
    assembly TEXT NOT NULL, rsid TEXT NOT NULL, locus TEXT NOT NULL, alleles TEXT NOT NULL,
    PRIMARY KEY (assembly, rsid, locus, alleles)
) WITHOUT ROWID;
"""


def _object(value):
    return value if isinstance(value, dict) else {}


def _items(value):
    return value if isinstance(value, list) else []


def _eligible_placements(primary):
    by_assembly = defaultdict(list)
    for placement in _items(primary.get("placements_with_allele")):
        annotation = _object(_object(placement).get("placement_annot"))
        if annotation.get("mol_type") != "genomic":
            continue
        labels = {
            traits.get("assembly_name")
            for traits in _items(annotation.get("seq_id_traits_by_assembly"))
            if isinstance(traits, dict)
            and isinstance(traits.get("assembly_name"), str)
            and traits.get("is_top_level") is True
            and traits.get("is_chromosome") is True
            and traits.get("is_alt") is False
            and traits.get("is_patch") is False
        }
        for label in labels:
            by_assembly[label].append(placement)
    return by_assembly


def _valid_spdi(seq_id, position, deleted, inserted, placement_seq_id):
    return (
        isinstance(seq_id, str) and bool(seq_id) and ":" not in seq_id
        and (placement_seq_id is None or seq_id == placement_seq_id)
        and type(position) is int and position >= 0
        and isinstance(deleted, str) and ":" not in deleted
        and isinstance(inserted, str) and ":" not in inserted
    )


def _placement_alleles(placement):
    """Return the reported locus, alternate allele pairs, and malformed observations."""
    placement_seq_id = placement.get("seq_id")
    references, alternates, diagnostics = [], [], []
    alleles = defaultdict(set)
    observations = placement.get("alleles")
    if not isinstance(observations, list) or not observations:
        diagnostics.append({"reason": "invalid_placement_alleles"})
    for index, observation in enumerate(_items(observations)):
        observation = _object(observation)
        spdi = _object(_object(observation.get("allele")).get("spdi"))
        seq_id, position, deleted, inserted = (
            spdi.get(key) for key in ("seq_id", "position", "deleted_sequence", "inserted_sequence")
        )
        if not _valid_spdi(seq_id, position, deleted, inserted, placement_seq_id):
            diagnostics.append({"reason": "invalid_spdi", "allele_index": index})
            continue
        location = (seq_id, position, deleted)
        if deleted == inserted:
            references.append(location)
            continue
        alternates.append(location)
        value = f"{seq_id}:{position}:{deleted}:{inserted}"
        aliases = alleles[value]
        hgvs = observation.get("hgvs")
        if hgvs is None or hgvs == "":
            continue
        if isinstance(hgvs, str) and hgvs.startswith((f"{seq_id}:g.", f"{seq_id}:m.")):
            aliases.add(hgvs)
        else:
            diagnostics.append({"reason": "invalid_genomic_hgvs", "allele_index": index})
    loci = references or alternates
    locus = min(loci) if loci else None
    return locus, {spdi: sorted(hgvs) for spdi, hgvs in alleles.items()}, diagnostics


def index_placements(db, rsid, primary, assemblies, location):
    placements = _eligible_placements(primary)
    for assembly in assemblies:
        candidates = placements[ASSEMBLY_PATCHES[assembly]]
        if not candidates:
            continue
        if len(candidates) > 1:
            db.execute("INSERT OR IGNORE INTO placement VALUES (?, ?, '', '{}')", (assembly, rsid))
            continue
        locus, alleles, diagnostics = _placement_alleles(candidates[0])
        if locus is not None:
            db.execute(
                "INSERT OR IGNORE INTO placement VALUES (?, ?, ?, ?)",
                (assembly, rsid, json.dumps(locus), json.dumps(alleles, sort_keys=True)),
            )
        for diagnostic in diagnostics:
            yield {**location, "variant_identifier": f"rs{rsid}", "assembly": assembly, **diagnostic}


def iter_allele_evidence(db, assembly):
    """Yield one placement result per current rsID in identifier order."""
    rows = db.execute(
        "SELECT current.rsid, placement.locus, placement.alleles FROM loadable_current_rsid AS current "
        "LEFT JOIN placement ON placement.assembly = ? AND placement.rsid = current.rsid "
        "ORDER BY current.rsid, placement.locus, placement.alleles",
        (assembly,),
    )
    for rsid, records in groupby(rows, key=lambda row: row[0]):
        placements = list(records)
        loci = {locus for _, locus, _ in placements}
        if loci == {None}:
            yield rsid, "missing_placement", {}
        elif "" in loci or len(loci) > 1:
            yield rsid, "ambiguous_placement", {}
        else:
            alleles = defaultdict(set)
            for _, _, encoded in placements:
                for spdi, hgvs in json.loads(encoded).items():
                    alleles[spdi].update(hgvs)
            yield rsid, None, alleles


def allele_synonyms(spdi, hgvs):
    return [
        {"value": spdi, "type": "SPDI", "source": "dbSNP", "reported_type": None},
        *(
            {"value": value, "type": "HGVS", "source": "dbSNP", "reported_type": "genomic"}
            for value in sorted(hgvs)
        ),
    ]
