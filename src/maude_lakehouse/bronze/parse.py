"""Parse a landed source version into bronze Parquet and record the outcome in the manifest (ADR 0003).

For each version: open the landed zip, read its one data member with the bronze reader, write every record to
data.parquet or quarantine.parquet, and check that nothing was lost:

    records read = bronze rows + quarantine rows
    lines read   = 1 (header) + lines spanned by all records

If either check fails, the file can't be parsed, or anything else goes wrong, the version is marked failed with
the error, no new output is written, and any output from an earlier successful parse is left in place. A failed
version stays eligible for `parse --pending`.

PARSER_VERSION goes into every bronze row (`_parser_version`) and every  bronze_parses row. Bump it whenever a
change could alter bronze output fro the same source files, so lineage shows which rules produced a row.
"""

import datetime
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import IO
from zipfile import BadZipFile, ZipFile

from tqdm import tqdm

from maude_lakehouse.bronze.reader import FormatError, read_records
from maude_lakehouse.bronze.writer import BronzeWriter
from maude_lakehouse.ingestion import manifest

PARSER_VERSION = "1"
PROGRESS_EVERY = 10_000  # lines between progress bar updates


class ParseError(ValueError):
    """The parse ran but its counts don't reconcile."""


@dataclass
class _LineCounter:
    lines: int = 0
    unreported_bytes: int = 0


def parse_version(project_root: Path, version_id: int, *, progress: bool = False) -> dict:
    """Parse one source version. Returns a summary; status is 'parsed' or 'failed'."""
    project_root = project_root.resolve()
    db_path = _db_path(project_root)
    versions = manifest.find_versions(db_path, version_ids=[version_id])
    if not versions:
        raise ValueError(f"No source version with id {version_id}")
    source = versions[0]

    parser_version = PARSER_VERSION
    started_at = _now()
    member = header = None
    counts: dict = {}
    error = None

    try:
        with ZipFile(project_root / source["object_path"]) as archive:
            members = [info for info in archive.infolist() if not info.is_dir()]
            if len(members) != 1:
                raise FormatError(f"Expected one file in the zip, found {len(members)}")
            info = members[0]
            member = info.filename

            with archive.open(info) as stream, _progress_bar(member, info.file_size, progress) as bar:
                counter = _LineCounter()
                header, records = read_records(_count_lines(stream, counter, bar))
                out_dir = project_root / "data" / "bronze" / source["dataset_name"] / f"version_id={version_id}"

                with BronzeWriter(
                    out_dir,
                    header,
                    version_id=version_id,
                    sha256=source["sha256"],
                    member=member,
                    parser_version=parser_version,
                ) as writer:
                    records_read = lines_spanned = 0
                    for record in records:
                        records_read += 1
                        lines_spanned += record.line_count
                        writer.add(record)
                    writer.flush()  # make the row counts final before checking them

                    counts = {
                        "lines_read": counter.lines,
                        "records_read": records_read,
                        "bronze_rows": writer.bronze_rows,
                        "quarantine_rows": writer.quarantine_rows,
                    }
                    _reconcile(counts, lines_spanned)
                    writer.commit()
                bar.update(counter.unreported_bytes)

    except (FormatError, ParseError, BadZipFile, OSError) as exc:
        error = str(exc)
    except Exception as exc:  # noqa: BLE001 - anything unexpected still fails only this version, not the batch
        error = f"{type(exc).__name__}: {exc}"

    status = "failed" if error else "parsed"
    recorded = manifest.record_parse(
        db_path,
        version_id=version_id,
        member=member,
        header=header,
        parser_version=parser_version,
        started_at=started_at,
        finished_at=_now(),
        status=status,
        error=error,
        **counts,
    )

    result = {
        "version_id": version_id,
        "dataset": source["dataset_name"],
        "source_filename": source["source_filename"],
        "member": member,
        "status": status,
        **counts,
        "new_header": recorded["new_header"],
    }
    if status == "parsed":
        result["output"] = out_dir.relative_to(project_root).as_posix()
    else:
        result["error"] = error
    return result


def parse_versions(
    project_root: Path,
    *,
    version_ids: list[int] | None = None,
    dataset_name: str | None = None,
    pending_only: bool = False,
    progress: bool = False,
) -> list[dict]:
    """Parse the matching versions in turn. A failed version doesn't stop the rest."""
    db_path = _db_path(project_root.resolve())
    if version_ids:
        known = {v["version_id"] for v in manifest.find_versions(db_path, version_ids=version_ids)}
        missing = sorted(set(version_ids) - known)
        if missing:
            raise ValueError(f"No source versions with ids {missing}")

    versions = manifest.find_versions(
        db_path, version_ids=version_ids or None, dataset_name=dataset_name, pending_only=pending_only
    )
    return [parse_version(project_root, v["version_id"], progress=progress) for v in versions]


def _reconcile(counts: dict, lines_spanned: int) -> None:
    written = counts["bronze_rows"] + counts["quarantine_rows"]
    if counts["records_read"] != written:
        raise ParseError(
            f"Record count mismatch: read {counts['records_read']:,}, wrote {written:,} "
            f"({counts['bronze_rows']:,} bronze + {counts['quarantine_rows']:,} quarantine)"
        )
    if counts["lines_read"] != 1 + lines_spanned:
        raise ParseError(
            f"Line count mismatch: read {counts['lines_read']:,} lines, records account for {1 + lines_spanned:,}"
        )


def _count_lines(stream: IO[bytes], counter: _LineCounter, bar: tqdm) -> Iterator[bytes]:
    for line in stream:
        counter.lines += 1
        counter.unreported_bytes += len(line)
        if counter.lines % PROGRESS_EVERY == 0:
            bar.update(counter.unreported_bytes)
            counter.unreported_bytes = 0
        yield line


def _progress_bar(description: str, total_bytes: int, enabled: bool) -> tqdm:
    """A byte-based progress bar on stderr. disable=None turns it off when stderr isn't a terminal."""
    return tqdm(
        total=total_bytes,
        desc=description,
        unit="B",
        unit_scale=True,
        unit_divisor=1024,
        leave=False,
        disable=None if enabled else True,
    )


def _db_path(project_root: Path) -> Path:
    return project_root / "metadata" / "ingestion.db"


def _now() -> str:
    return datetime.datetime.now(datetime.UTC).isoformat()
