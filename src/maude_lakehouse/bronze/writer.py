"""Write bronze records to Parquet: one data file and one quarantine file per source version (ADR 0003).

Rows are buffered and written in batches, so memory stays flat. A batch is flushed when it reaches BATCH_ROWS
rows or BATCH_BYTES bytes of record text, whichever comes first; the byte limit matters for narrative files,
where a single value can be about 10 MB. Each flush becomes one Parquet row group.

Both files are written to a temporary folder next to the final one. commit() then swaps the folder into place.
Readers never see a partial file. Because Windows can't rename a folder over an existing one, the swap is in two
renames: the old folder moves aside, then the new one moves in. Between them the folder briefly doesn't exist; if
the second rename fails, the old folder is moved back. If the writer is closed without commit(), the temporary
folder is removed and any earlier output is left as it was.
"""

import json
import shutil
import tempfile
from pathlib import Path
from types import TracebackType
from typing import Self

import pyarrow as pa
import pyarrow.parquet as pq

from maude_lakehouse.bronze.reader import FormatError, Record

BATCH_ROWS = 100_000
BATCH_BYTES = 64 * 1024 * 1024
COMPRESSION = "zstd"
HEADER_METADATA_KEY = b"maude_lakehouse.header"

LINEAGE_FIELDS = [
    pa.field("_source_version_id", pa.int64(), nullable=False),
    pa.field("_source_sha256", pa.string(), nullable=False),
    pa.field("_source_member", pa.string(), nullable=False),
    pa.field("_source_line_number", pa.int64(), nullable=False),
    pa.field("_source_line_count", pa.int32(), nullable=False),
    pa.field("_source_encoding", pa.string()),  # null for decode errors
    pa.field("_parser_version", pa.string(), nullable=False),
]
LINEAGE_NAMES = {field.name for field in LINEAGE_FIELDS}

QUARANTINE_FIELDS = [
    pa.field("reason", pa.string(), nullable=False),
    pa.field("field_count", pa.int32()),  # null for decode errors
    pa.field("expected_field_count", pa.int32(), nullable=False),
    pa.field("raw_bytes", pa.binary(), nullable=False),
    pa.field("raw_text", pa.string()),  # null for decode errors
]


class BronzeWriter:
    """Collects the records of one source member and writes data.parquet and quarantine.parquet."""

    def __init__(
        self,
        out_dir: Path,
        header: list[str],
        *,
        version_id: int,
        sha256: str,
        member: str,
        parser_version: str,
    ) -> None:
        clashes = sorted(LINEAGE_NAMES.intersection(header))
        if clashes:
            raise FormatError(f"Header uses names reserved for lineage columns: {clashes}")

        self.out_dir = out_dir
        self.header = header
        self._constants = {"version_id": version_id, "sha256": sha256, "member": member, "parser": parser_version}
        self.data_schema = pa.schema(
            [pa.field(name, pa.string(), nullable=False) for name in header] + LINEAGE_FIELDS,
            metadata={HEADER_METADATA_KEY: json.dumps(header).encode()},
        )
        self.quarantine_schema = pa.schema(LINEAGE_FIELDS + QUARANTINE_FIELDS)

        out_dir.parent.mkdir(parents=True, exist_ok=True)
        self._temp_dir = Path(tempfile.mkdtemp(prefix=f".{out_dir.name}.", suffix=".tmp", dir=out_dir.parent))
        self._data = pq.ParquetWriter(self._temp_dir / "data.parquet", self.data_schema, compression=COMPRESSION)
        self._quarantine = pq.ParquetWriter(
            self._temp_dir / "quarantine.parquet", self.quarantine_schema, compression=COMPRESSION
        )

        self.bronze_rows = 0
        self.quarantine_rows = 0
        self._good: list[Record] = []
        self._bad: list[Record] = []
        self._buffered_bytes = 0
        self._closed = False

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.close()

    def add(self, record: Record) -> None:
        if record.ok:
            self._good.append(record)
        else:
            self._bad.append(record)
        self._buffered_bytes += len(record.raw)
        if len(self._good) + len(self._bad) >= BATCH_ROWS or self._buffered_bytes >= BATCH_BYTES:
            self.flush()

    def commit(self) -> None:
        """Finish both files and move them into out_dir, replacing any earlier output."""
        self.flush()
        self._data.close()
        self._quarantine.close()

        old = None
        if self.out_dir.exists():
            old = self._temp_dir.with_name(self._temp_dir.name.removesuffix(".tmp") + ".old")
            self.out_dir.rename(old)  # Windows can't rename a folder over an existing one
        try:
            self._temp_dir.rename(self.out_dir)
        except OSError:
            if old is not None:
                old.rename(self.out_dir)  # put the earlier output back
            raise
        if old is not None:
            shutil.rmtree(old)
        self._closed = True

    def close(self) -> None:
        """Discard everything written so far, unless commit() already ran."""
        if self._closed:
            return
        self._data.close()
        self._quarantine.close()
        shutil.rmtree(self._temp_dir, ignore_errors=True)
        self._closed = True

    def flush(self) -> None:
        """Write buffered rows to the temporary files as one row group each. bronze_rows and quarantine_rows are
        up to date afterwards."""
        if self._good:
            columns = zip(*(record.fields for record in self._good), strict=True)
            arrays = [pa.array(values, type=pa.string()) for values in columns]
            self._data.write_batch(
                pa.RecordBatch.from_arrays(arrays + self._lineage(self._good), schema=self.data_schema)
            )
            self.bronze_rows += len(self._good)
            self._good = []

        if self._bad:
            expected = len(self.header)
            arrays = [
                *self._lineage(self._bad),
                pa.array([r.reason for r in self._bad], type=pa.string()),
                pa.array([r.field_count for r in self._bad], type=pa.int32()),
                pa.array([expected] * len(self._bad), type=pa.int32()),
                pa.array([r.raw for r in self._bad], type=pa.binary()),
                pa.array([_text(r) for r in self._bad], type=pa.string()),
            ]
            self._quarantine.write_batch(pa.RecordBatch.from_arrays(arrays, schema=self.quarantine_schema))
            self.quarantine_rows += len(self._bad)
            self._bad = []

        self._buffered_bytes = 0

    def _lineage(self, records: list[Record]) -> list[pa.Array]:
        n = len(records)
        c = self._constants
        return [
            pa.array([c["version_id"]] * n, type=pa.int64()),
            pa.array([c["sha256"]] * n, type=pa.string()),
            pa.array([c["member"]] * n, type=pa.string()),
            pa.array([r.line_number for r in records], type=pa.int64()),
            pa.array([r.line_count for r in records], type=pa.int32()),
            pa.array([r.encoding for r in records], type=pa.string()),
            pa.array([c["parser"]] * n, type=pa.string()),
        ]


def _text(record: Record) -> str | None:
    return record.raw.decode(record.encoding) if record.encoding else None
