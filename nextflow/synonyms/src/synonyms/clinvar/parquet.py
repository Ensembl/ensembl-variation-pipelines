"""Write synonym evidence as typed Parquet in bounded batches."""

import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

_BATCH_SIZE = 8192
_STRING = pa.string()
_FIELDS = [
    pa.field("variant_identifier", _STRING),
    pa.field("variant_type", _STRING),
    pa.field("parent_variant_identifier", _STRING),
    pa.field("record_status", _STRING),
    pa.field("submissions", pa.list_(pa.struct([
        pa.field("scv_accession", _STRING),
        pa.field("record_status", _STRING),
    ])), nullable=False),
    pa.field("warnings", pa.list_(pa.list_(_STRING)), nullable=False),
]
_SYNONYMS = pa.field("synonyms", pa.list_(pa.struct([
    pa.field("value", _STRING, nullable=False),
    pa.field("type", _STRING, nullable=False),
    pa.field("source", _STRING, nullable=False),
    pa.field("reported_type", _STRING),
])), nullable=False)


@contextmanager
def open_synonym_writer(
    path: Path, level: str, metadata: dict,
) -> Iterator[Callable[[dict], None]]:
    """Yield a row writer and store release metadata once in the footer."""
    fields = [*_FIELDS]
    if level == "allele":
        fields.append(pa.field("allele_identifier", _STRING))
    fields.append(_SYNONYMS)
    schema = pa.schema(fields, metadata={b"metadata": json.dumps(metadata).encode("utf-8")})

    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        rows = []

        def flush() -> None:
            writer.write_table(pa.Table.from_pylist(rows, schema=schema))
            rows.clear()

        def write(row: dict) -> None:
            rows.append(row)
            if len(rows) == _BATCH_SIZE:
                flush()

        yield write
        if rows:
            flush()
