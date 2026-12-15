"""Extract historical rsID aliases from chromosome RefSNP records."""

import argparse
import bz2
import json
import sqlite3
from collections import Counter
from collections.abc import Iterator, Sequence
from contextlib import closing
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from synonyms.dbsnp.alleles import index_placements

HISTORY_SCHEMA = """
CREATE TABLE current_rsid (
    rsid TEXT PRIMARY KEY, variant_type TEXT, input_index INTEGER NOT NULL, line INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE duplicate_current_record (
    rsid TEXT NOT NULL, input_index INTEGER NOT NULL, line INTEGER NOT NULL,
    PRIMARY KEY (rsid, input_index, line)
) WITHOUT ROWID;
CREATE VIEW loadable_current_rsid AS
    SELECT rsid, variant_type FROM current_rsid
    WHERE NOT EXISTS (
        SELECT 1 FROM duplicate_current_record AS duplicate WHERE duplicate.rsid = current_rsid.rsid
    );
CREATE TABLE history (
    old TEXT NOT NULL, current TEXT NOT NULL, PRIMARY KEY (old, current)
) WITHOUT ROWID;
"""

def _rsid(value: object) -> str | None:
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return value.lstrip("0") or None
    return None


def index_chromosome(
    db: sqlite3.Connection, path: Path, counts: Counter, *, assemblies=(), input_index=1,
) -> Iterator[dict]:
    """Index one line at a time and yield source-record rejections."""
    with bz2.open(path, "rb") as stream:
        for line_number, line in enumerate(stream, 1):
            counts["records_seen"] += 1
            if line_number % 16_384 == 0:
                db.commit()
            location = {"input": path.name, "line": line_number}
            try:
                record = json.loads(line)
            except (ValueError, RecursionError):
                yield {**location, "reason": "malformed_json"}
                continue
            if not isinstance(record, dict):
                yield {**location, "reason": "invalid_record"}
                continue
            if "primary_snapshot_data" not in record:
                counts["unsupported_snapshots"] += 1
                continue
            identifier = _rsid(record.get("refsnp_id"))
            if identifier is None:
                yield {**location, "reason": "invalid_refsnp_id"}
                continue
            primary = record["primary_snapshot_data"]
            if not isinstance(primary, dict):
                yield {**location, "reason": "invalid_primary_snapshot"}
                continue
            variant_type = primary.get("variant_type")
            inserted = db.execute(
                "INSERT OR IGNORE INTO current_rsid VALUES (?, ?, ?, ?)",
                (identifier, variant_type if isinstance(variant_type, str) else None,
                 input_index, line_number),
            )
            if not inserted.rowcount:
                db.execute(
                    "INSERT INTO duplicate_current_record VALUES (?, ?, ?)",
                    (identifier, input_index, line_number),
                )
                continue
            counts["indexed_records"] += 1
            if assemblies:
                yield from index_placements(db, identifier, primary, assemblies, location)
            history = record.get("dbsnp1_merges", [])
            if not isinstance(history, list):
                yield {**location, "reason": "invalid_reverse_history"}
                continue
            history_ids = [
                _rsid(item.get("merged_rsid")) if isinstance(item, dict) else None
                for item in history
            ]
            if None in history_ids:
                yield {**location, "reason": "invalid_reverse_history"}
            db.executemany(
                "INSERT OR IGNORE INTO history VALUES (?, ?)",
                ((old, identifier) for old in history_ids if old and old != identifier),
            )
    db.commit()


def iter_duplicate_rejections(db, input_names):
    """Report every occurrence of a repeated current rsID, including its first record."""
    rows = db.execute(
        "SELECT rsid, input_index, line FROM current_rsid "
        "WHERE rsid IN (SELECT rsid FROM duplicate_current_record) "
        "UNION ALL SELECT rsid, input_index, line FROM duplicate_current_record "
        "ORDER BY rsid, input_index, line",
    )
    for rsid, input_index, line in rows:
        yield {
            "input": input_names[input_index - 1],
            "input_index": input_index,
            "line": line,
            "variant_identifier": f"rs{rsid}",
            "reason": "duplicate_current_rsid",
        }


def iter_history_evidence(db: sqlite3.Connection) -> Iterator[tuple[str, dict]]:
    rows = db.execute(
        "SELECT history.old, history.current, current_rsid.rsid IS NOT NULL "
        "FROM history JOIN loadable_current_rsid AS owner ON owner.rsid = history.current "
        "LEFT JOIN current_rsid ON current_rsid.rsid = history.old "
        "ORDER BY history.old, history.current",
    )
    for (old, is_current), claims in groupby(rows, key=lambda row: (row[0], row[2])):
        targets = [current for _, current, _ in claims]
        reasons = []
        if is_current:
            reasons.append("historical_rsid_is_current")
        if len(targets) > 1:
            reasons.append("reverse_history_conflict")
        if reasons:
            yield "diagnostic", {
                "historical_rsid": f"rs{old}",
                "status": "unresolved",
                "reasons": reasons,
                "reverse_history_targets": [f"rs{target}" for target in targets],
            }
        else:
            yield "alias", {
                "variant_identifier": f"rs{targets[0]}",
                "synonym": {
                    "value": f"rs{old}",
                    "type": "dbSNP",
                    "source": "dbSNP",
                    "reported_type": "merged",
                },
            }


def iter_merge_evidence(
    chromosome: Path | str | Sequence[Path | str], *, scratch_dir: Path | None = None,
) -> Iterator[tuple[str, dict]]:
    """Yield aliases and diagnostics from the combined chromosome history."""
    chromosomes = (
        [Path(chromosome)] if isinstance(chromosome, (Path, str))
        else [Path(path) for path in chromosome]
    )
    if not chromosomes:
        raise ValueError("Supply at least one chromosome file")
    if len({path.resolve() for path in chromosomes}) != len(chromosomes):
        raise ValueError("Supply each chromosome file once")
    for path in chromosomes:
        if not path.is_file():
            raise FileNotFoundError(path)

    counts = Counter(aliases=0, unresolved=0)
    reasons = Counter()
    input_stats = []
    with TemporaryDirectory(prefix="dbsnp-merges-", dir=scratch_dir) as scratch:
        with closing(sqlite3.connect(Path(scratch) / "merges.sqlite")) as db:
            db.executescript(HISTORY_SCHEMA)
            for input_index, path in enumerate(chromosomes, 1):
                stats = Counter(
                    records_seen=0, unsupported_snapshots=0, indexed_records=0, rejections=0,
                )
                for rejection in index_chromosome(db, path, stats, input_index=input_index):
                    stats["rejections"] += 1
                    yield "rejection", rejection
                input_stats.append({"name": path.name, **stats})

            duplicate_records = 0
            for rejection in iter_duplicate_rejections(db, [source["name"] for source in input_stats]):
                duplicate_records += 1
                yield "rejection", rejection
            for kind, record in iter_history_evidence(db):
                if kind == "alias":
                    counts["aliases"] += 1
                else:
                    counts["unresolved"] += 1
                    reasons.update(record["reasons"])
                yield kind, record
            yield "summary", {
                "inputs": {
                    "chromosome": input_stats[0] if len(chromosomes) == 1 else input_stats,
                },
                "history": dict(counts),
                "diagnostics": dict(reasons),
                "duplicate_current_records_rejected": duplicate_records,
            }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--chromosome", type=Path, action="extend", nargs="+", required=True,
        help="One or more chromosome files from the same release. May be repeated.",
    )
    parser.add_argument("--scratch-dir", type=Path)
    args = parser.parse_args()
    for kind, record in iter_merge_evidence(args.chromosome, scratch_dir=args.scratch_dir):
        print(json.dumps({"event": kind, **record}))


if __name__ == "__main__":
    main()
